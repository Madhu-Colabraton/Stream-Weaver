"""Helpers for configuring and interacting with a Schema Registry."""

from __future__ import annotations

import atexit
import importlib
import importlib.util
import json
import secrets
import threading
from collections import OrderedDict
from contextlib import suppress
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)
from urllib.parse import quote

import requests
from requests import Response
from requests import Session as RequestsSession
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

__all__ = [
    "SchemaRegistryError",
    "SchemaRegistryAuthError",
    "SchemaRegistryNotFound",
    "SchemaRegistryConnectionError",
    "SchemaRegistryConfigError",
    "RegistrySettings",
    "RegistryIdentifier",
    "parse_properties",
    "build_registry_settings",
    "SchemaRegistrySession",
    "SchemaRegistrySessionProtocol",
    "SchemaRegistryClientSession",
    "InMemorySchemaRegistrySession",
    "SchemaRegistrySessionStore",
    "SESSION_STORE",
    "create_schema_registry_session",
    "extract_schema_display_name",
]


if TYPE_CHECKING:  # pragma: no cover - import for typing only
    from confluent_kafka.schema_registry import (
        SchemaRegistryClient as _SchemaRegistryClient,
    )
else:  # pragma: no cover - runtime fallback when dependency is missing
    _SchemaRegistryClient = Any


def _load_schema_registry_client_class() -> type[_SchemaRegistryClient] | None:
    """Return the SchemaRegistryClient class if the dependency is installed."""

    spec = importlib.util.find_spec("confluent_kafka.schema_registry")
    if spec is None:
        return None

    with suppress(ImportError, AttributeError):
        module = importlib.import_module("confluent_kafka.schema_registry")
        client_cls = getattr(module, "SchemaRegistryClient")
        if isinstance(client_cls, type):
            return client_cls

    return None


_SCHEMA_REGISTRY_CLIENT_CLS = _load_schema_registry_client_class()


def _load_confluent_error_class() -> type[Exception] | None:
    """Return Confluent's SchemaRegistryError class when available."""

    spec = importlib.util.find_spec("confluent_kafka.schema_registry.error")
    if spec is None:
        return None

    with suppress(ImportError, AttributeError):
        module = importlib.import_module("confluent_kafka.schema_registry.error")
        error_cls = getattr(module, "SchemaRegistryError")
        if isinstance(error_cls, type):
            return error_cls

    return None


_CONFLUENT_SCHEMA_REGISTRY_ERROR_CLS = _load_confluent_error_class()


class SchemaRegistryError(RuntimeError):
    """Base error raised when interacting with the Schema Registry."""


class SchemaRegistryAuthError(SchemaRegistryError):
    """Raised when the Schema Registry rejects the provided credentials."""


class SchemaRegistryNotFound(SchemaRegistryError):
    """Raised when the requested subject or version is missing."""


class SchemaRegistryConnectionError(SchemaRegistryError):
    """Raised when the Schema Registry cannot be reached."""


class SchemaRegistryConfigError(ValueError):
    """Raised when the uploaded client properties cannot be parsed."""


@dataclass(frozen=True)
class RegistrySettings:
    """Minimal connection settings extracted from a properties file."""

    url: str
    auth: Optional[Tuple[str, str]]
    credentials_source: str
    client_id: Optional[str] = None

    def describe(self) -> Dict[str, Any]:
        """Return a serialisable description of the configuration."""

        description = {
            "url": self.url,
            "credentials_source": self.credentials_source,
            "has_auth": bool(self.auth),
        }
        description["client_id"] = self.client_id
        return description


@dataclass(frozen=True)
class RegistryIdentifier:
    """Canonical identifier for a Schema Registry configuration."""

    url: str
    username: Optional[str] = None

    @classmethod
    def from_settings(cls, settings: RegistrySettings) -> "RegistryIdentifier":
        username = settings.auth[0] if settings.auth else None
        return cls(url=settings.url.rstrip("/"), username=username)

    @property
    def canonical(self) -> str:
        username = self.username or ""
        return f"{self.url}|{username}"

    def __str__(self) -> str:
        return self.canonical


def parse_properties(raw_text: str) -> Dict[str, str]:
    """Parse a Java properties file into a dictionary."""

    properties: Dict[str, str] = {}
    for idx, line in enumerate(raw_text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue

        if "=" not in stripped:
            raise SchemaRegistryConfigError(
                f"Invalid properties line {idx}: '{line}'. Expected 'key=value'."
            )

        key, value = stripped.split("=", 1)
        properties[key.strip()] = value.strip()

    if not properties:
        raise SchemaRegistryConfigError("Client properties file was empty.")

    return properties


def build_registry_settings(properties: Mapping[str, str]) -> RegistrySettings:
    """Extract Schema Registry connection settings from parsed properties."""

    url = properties.get("schema.registry.url")
    if not url:
        raise SchemaRegistryConfigError(
            "Client properties must define 'schema.registry.url'."
        )

    url = url.strip().rstrip("/")
    if not url.lower().startswith(("http://", "https://")):
        raise SchemaRegistryConfigError(
            "Schema Registry URL must start with 'http://' or 'https://'."
        )

    credentials_source = (
        properties.get("schema.registry.basic.auth.credentials.source")
        or properties.get("basic.auth.credentials.source")
        or "USER_INFO"
    ).strip()

    credentials_source_upper = credentials_source.upper()

    user_info = (
        properties.get("schema.registry.basic.auth.user.info")
        or properties.get("basic.auth.user.info")
        or ""
    ).strip()

    if credentials_source_upper != "USER_INFO":
        raise SchemaRegistryConfigError(
            "Unsupported 'basic.auth.credentials.source'. Stream-Weaver currently "
            "supports USER_INFO credentials."
        )

    if not user_info:
        raise SchemaRegistryConfigError(
            "Client properties must define 'basic.auth.user.info'."
        )

    if ":" not in user_info:
        raise SchemaRegistryConfigError(
            "The 'basic.auth.user.info' value must be in the form '<key>:<secret>'."
        )

    username, password = user_info.split(":", 1)
    username = username.strip()
    password = password.strip()
    if not username or not password:
        raise SchemaRegistryConfigError(
            "Schema Registry credentials must not be empty."
        )

    client_id = properties.get("client.id")
    if client_id is not None:
        client_id = client_id.strip() or None

    auth = (username, password)

    return RegistrySettings(
        url=url,
        auth=auth,
        credentials_source=credentials_source_upper,
        client_id=client_id,
    )


def extract_schema_display_name(
    schema_text: Any, schema_type: Optional[str] = None
) -> Optional[str]:
    """Attempt to derive a human-friendly name from a registry schema payload."""

    if not schema_text:
        return None

    if isinstance(schema_text, bytes):
        try:
            text = schema_text.decode("utf-8")
        except UnicodeDecodeError:
            return None
    else:
        text = str(schema_text)

    try:
        document = json.loads(text)
    except (TypeError, ValueError):
        return None

    if not isinstance(document, Mapping):
        return None

    schema_type_label = (schema_type or "").strip().lower()

    name = _extract_avro_schema_name(document) if schema_type_label == "avro" else None
    if not name:
        name = _extract_avro_schema_name(document)
    if not name:
        name = _extract_json_schema_name(document)
    return name


def _extract_avro_schema_name(document: Mapping[str, Any]) -> Optional[str]:
    type_value = document.get("type")
    name_value = document.get("name")

    if isinstance(type_value, str):
        lowered = type_value.lower()
        if lowered in {"record", "enum", "fixed"}:
            if isinstance(name_value, str) and name_value.strip():
                namespace = document.get("namespace")
                if isinstance(namespace, str) and namespace.strip():
                    simple = name_value.strip()
                    ns = namespace.strip()
                    if simple.startswith(f"{ns}."):
                        return simple
                    if "." in simple:
                        return simple
                    return f"{ns}.{simple}"
                return name_value.strip()
        if lowered in {"array", "map"}:
            branch_key = "items" if lowered == "array" else "values"
            branch = document.get(branch_key)
            if isinstance(branch, Mapping):
                nested = _extract_avro_schema_name(branch)
                if nested:
                    return nested

    if isinstance(name_value, str) and name_value.strip():
        namespace = document.get("namespace")
        simple = name_value.strip()
        if isinstance(namespace, str) and namespace.strip():
            ns = namespace.strip()
            if simple.startswith(f"{ns}."):
                return simple
            if "." in simple:
                return simple
            return f"{ns}.{simple}"
        return simple

    return None


def _extract_json_schema_name(document: Mapping[str, Any]) -> Optional[str]:
    for key in ("title", "name", "$id", "id"):
        value = document.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


class SchemaRegistrySessionProtocol:
    """Structural protocol implemented by registry session implementations."""

    base_url: str
    client_id: Optional[str]
    client_properties: Optional[Mapping[str, str]]
    registry_identifier: Optional[RegistryIdentifier]
    registry_client: Any

    def close(self) -> None:  # pragma: no cover - structural typing
        raise NotImplementedError

    def list_subjects(self) -> Sequence[str]:  # pragma: no cover - structural typing
        raise NotImplementedError

    def list_versions(
        self, subject: str
    ) -> Sequence[int]:  # pragma: no cover - structural typing
        raise NotImplementedError

    def get_schema(
        self, subject: str, version: Optional[str | int] = None
    ) -> Mapping[str, Any]:  # pragma: no cover - structural typing
        raise NotImplementedError

    def get_schema_text(
        self, subject: str, version: Optional[str | int] = None
    ) -> Tuple[str, Mapping[str, Any]]:  # pragma: no cover - structural typing
        raise NotImplementedError

    def get_schema_by_id(
        self, schema_id: int
    ) -> Mapping[str, Any]:  # pragma: no cover - structural typing
        raise NotImplementedError


class SchemaRegistrySession(SchemaRegistrySessionProtocol):
    """Session that talks to a remote Schema Registry over HTTP."""

    def __init__(
        self,
        settings: RegistrySettings,
        *,
        timeout: int = 15,
        client_properties: Optional[Mapping[str, str]] = None,
    ) -> None:
        self._settings = settings
        self.base_url = settings.url.rstrip("/")
        self.client_id = settings.client_id
        self.client_properties = dict(client_properties or {})
        self.registry_identifier: Optional[RegistryIdentifier] = None
        self.registry_client: Any = None
        self._timeout = self._resolve_timeout(timeout)
        self._max_retries = self._resolve_max_retries()
        self._retry_backoff = self._resolve_retry_backoff()
        self._cache_capacity = self._resolve_cache_capacity()
        self._schema_cache: "OrderedDict[str, Mapping[str, Any]]" = OrderedDict()
        self._session = self._build_http_session()
        self._closed = False
        self.kafka_resume_offsets: Dict[str, Dict[int, int]] = {}

    # ----------------- HTTP helpers -----------------
    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._session.close()

    def _assert_open(self) -> None:
        if self._closed:
            raise SchemaRegistryConnectionError(
                "Schema Registry session has been closed."
            )

    def _build_http_session(self) -> RequestsSession:
        session = RequestsSession()
        if self._settings.auth:
            session.auth = self._settings.auth
        session.headers.update({"Accept": "application/json"})

        retry = Retry(
            total=self._max_retries,
            connect=self._max_retries,
            read=self._max_retries,
            backoff_factor=self._retry_backoff,
            status_forcelist={500, 502, 503, 504},
            allowed_methods=frozenset(
                {
                    "GET",
                    "POST",
                    "PUT",
                    "DELETE",
                    "PATCH",
                    "OPTIONS",
                    "HEAD",
                }
            ),
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        return session

    def _resolve_timeout(self, default_timeout: int) -> float:
        timeout_value = self.client_properties.get("schema.registry.request.timeout.ms")
        if timeout_value is None:
            return float(default_timeout)
        try:
            timeout_ms = float(timeout_value)
        except (TypeError, ValueError):
            return float(default_timeout)
        if timeout_ms <= 0:
            return float(default_timeout)
        return timeout_ms / 1000.0

    def _resolve_max_retries(self) -> int:
        value = self.client_properties.get("schema.registry.max.retries")
        if value is None:
            return 0
        try:
            retries = int(value)
        except (TypeError, ValueError):
            return 0
        return max(retries, 0)

    def _resolve_retry_backoff(self) -> float:
        value = self.client_properties.get("schema.registry.retry.backoff.ms")
        if value is None:
            return 0.1
        try:
            backoff_ms = float(value)
        except (TypeError, ValueError):
            return 0.1
        if backoff_ms < 0:
            return 0.1
        return backoff_ms / 1000.0

    def _resolve_cache_capacity(self) -> Optional[int]:
        for key in (
            "schema.registry.cache.capacity",
            "schema.registry.max.cached.schemas",
        ):
            value = self.client_properties.get(key)
            if value is None:
                continue
            try:
                capacity = int(value)
            except (TypeError, ValueError):
                continue
            if capacity > 0:
                return capacity
            if capacity > 0:
                return capacity
        return None

    def _cache_lookup(self, key: str) -> Optional[Mapping[str, Any]]:
        if not self._cache_capacity:
            return None
        try:
            cached = self._schema_cache[key]
        except KeyError:
            return None
        self._schema_cache.move_to_end(key)
        return cached

    def _cache_store(self, key: str, payload: Mapping[str, Any]) -> None:
        if not self._cache_capacity:
            return
        self._schema_cache[key] = dict(payload)
        self._schema_cache.move_to_end(key)
        while len(self._schema_cache) > self._cache_capacity:
            self._schema_cache.popitem(last=False)

    def _request(self, method: str, path: str) -> Response:
        self._assert_open()
        url = self._build_url(path)
        try:
            response = self._session.request(
                method,
                url,
                timeout=self._timeout,
            )
        except (
            requests.RequestException
        ) as exc:  # pragma: no cover - network failure guard
            raise SchemaRegistryConnectionError(
                f"Failed to reach Schema Registry: {exc}"
            ) from exc

        if response.status_code in {401, 403}:
            message = self._extract_error_message(response)
            detail = message or "Schema Registry rejected the provided credentials."
            raise SchemaRegistryAuthError(detail)

        if response.status_code == 404:
            message = self._extract_error_message(response)
            detail = (
                message or "Requested resource was not found in the Schema Registry."
            )
            raise SchemaRegistryNotFound(detail)

        if response.status_code >= 400:
            message = self._extract_error_message(response)
            detail = (
                message
                or f"Schema Registry request failed with HTTP {response.status_code}."
            )
            raise SchemaRegistryError(detail)

        return response

    @staticmethod
    def _extract_error_message(response: Response) -> Optional[str]:
        try:
            payload = response.json()
        except ValueError:
            return response.text.strip() or None

        if isinstance(payload, Mapping):
            for key in ("message", "error", "error_message"):
                value = payload.get(key)
                if isinstance(value, str) and value.strip():
                    return value.strip()
        return None

    def _build_url(self, path: str) -> str:
        if not path.startswith("/"):
            path = "/" + path
        return f"{self.base_url}{path}"

    # ----------------- Registry operations -----------------
    def list_subjects(self) -> Sequence[str]:  # TSM_OLD
        response = self._request("GET", "/subjects")
        try:
            payload = response.json()
        except ValueError as exc:  # pragma: no cover - defensive
            raise SchemaRegistryError(
                "Schema Registry returned an invalid JSON payload while listing subjects."
            ) from exc

        if not isinstance(payload, list):
            raise SchemaRegistryError(
                "Schema Registry returned an unexpected response while listing subjects."
            )

        return [str(item) for item in payload]

    def list_versions(self, subject: str) -> Sequence[int]:  # TSM_OLD
        encoded_subject = quote(subject, safe="")
        response = self._request("GET", f"/subjects/{encoded_subject}/versions")
        try:
            payload = response.json()
        except ValueError as exc:  # pragma: no cover - defensive
            raise SchemaRegistryError(
                "Schema Registry returned an invalid JSON payload while listing versions."
            ) from exc

        if not isinstance(payload, list):
            raise SchemaRegistryError(
                "Schema Registry returned an unexpected response while listing versions."
            )

        versions: list[int] = []
        for item in payload:
            try:
                versions.append(int(item))
            except (TypeError, ValueError) as exc:
                raise SchemaRegistryError(
                    f"Schema Registry returned an invalid version entry: {item!r}."
                ) from exc

        return versions

    def get_schema(
        self, subject: str, version: Optional[str | int] = None
    ) -> Mapping[str, Any]:  # TSM_OLD
        version_segment = "latest" if version in (None, "latest") else str(version)
        encoded_subject = quote(subject, safe="")
        cache_key = f"schema:{encoded_subject}:{version_segment}"
        cached_payload = self._cache_lookup(cache_key)
        if cached_payload is not None:
            return dict(cached_payload)

        response = self._request(
            "GET", f"/subjects/{encoded_subject}/versions/{version_segment}"
        )
        try:
            payload = response.json()
        except ValueError as exc:  # pragma: no cover - defensive
            raise SchemaRegistryError(
                "Schema Registry returned an invalid JSON payload while fetching schema."
            ) from exc

        if not isinstance(payload, Mapping):
            raise SchemaRegistryError(
                "Schema Registry returned an unexpected response while fetching schema."
            )
        payload_dict = dict(payload)
        self._cache_store(cache_key, payload_dict)
        return payload_dict

    def get_schema_text(
        self, subject: str, version: Optional[str | int] = None
    ) -> Tuple[str, Mapping[str, Any]]:  # TSM_OLD
        payload = self.get_schema(subject, version=version)
        schema = payload.get("schema")
        if not isinstance(schema, str):
            raise SchemaRegistryError(
                "Schema Registry response did not include a schema definition."
            )
        return schema, payload

    def get_schema_by_id(self, schema_id: int) -> Mapping[str, Any]:  # TSM_OLD
        try:
            schema_key = int(schema_id)
        except (TypeError, ValueError) as exc:
            raise SchemaRegistryError(f"Invalid schema id '{schema_id}'.") from exc

        cache_key = f"schema_id:{schema_key}"
        cached_payload = self._cache_lookup(cache_key)
        if cached_payload is not None:
            return dict(cached_payload)

        response = self._request("GET", f"/schemas/ids/{schema_key}")
        try:
            payload = response.json()
        except ValueError as exc:  # pragma: no cover - defensive
            raise SchemaRegistryError(
                "Schema Registry returned an invalid JSON payload while "
                "fetching schema by id."
            ) from exc

        if not isinstance(payload, Mapping):
            raise SchemaRegistryError(
                "Schema Registry returned an unexpected response while "
                "fetching schema by id."
            )

        payload_dict = dict(payload)
        payload_dict.setdefault("id", schema_key)
        self._cache_store(cache_key, payload_dict)
        return payload_dict


class SchemaRegistryClientSession(SchemaRegistrySessionProtocol):
    """Adapter around ``confluent_kafka.SchemaRegistryClient``."""

    def __init__(
        self,
        settings: RegistrySettings,
        *,
        client_properties: Optional[Mapping[str, str]] = None,
        session_store: "SchemaRegistrySessionStore",
    ) -> None:
        if _SCHEMA_REGISTRY_CLIENT_CLS is None:
            raise SchemaRegistryError(
                "confluent-kafka is not installed. Install 'confluent-kafka>=2.3.0' "
                "to enable the Schema Registry client backend."
            )

        self._settings = settings
        self.registry_identifier = RegistryIdentifier.from_settings(settings)
        self.base_url = self.registry_identifier.url
        self.client_id = settings.client_id
        self.client_properties = dict(client_properties or {})
        self.kafka_resume_offsets: Dict[str, Dict[int, int]] = {}
        self._store = session_store
        self._closed = False
        self._client_config = self._build_client_config(
            settings, self.client_properties
        )
        self.registry_client = self._store.acquire_registry_client(
            self.registry_identifier, self._build_client
        )

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._store.release_registry_client(
            self.registry_identifier, self.registry_client
        )

    # ----------------- Registry operations -----------------
    def list_subjects(self) -> Sequence[str]:
        try:
            subjects = self.registry_client.get_subjects()
        except Exception as exc:  # pragma: no cover - dependency surface area
            raise self._translate_error(exc) from exc
        return [str(subject) for subject in subjects]

    def list_versions(self, subject: str) -> Sequence[int]:
        try:
            return list(self.registry_client.get_versions(subject))
        except Exception as exc:  # pragma: no cover - dependency surface area
            raise self._translate_error(exc) from exc

    def get_schema(
        self, subject: str, version: Optional[str | int] = None
    ) -> Mapping[str, Any]:
        if version in (None, "latest"):
            try:
                registered = self.registry_client.get_latest_version(subject)
            except Exception as exc:  # pragma: no cover - dependency surface area
                raise self._translate_error(exc) from exc
        else:
            try:
                resolved_version = int(version)
            except (TypeError, ValueError) as exc:
                raise SchemaRegistryError(
                    f"Invalid schema version '{version}' for subject '{subject}'."
                ) from exc
            try:
                registered = self.registry_client.get_version(subject, resolved_version)
            except Exception as exc:  # pragma: no cover - dependency surface area
                raise self._translate_error(exc) from exc

        return self._registered_schema_to_payload(registered)

    def get_schema_text(
        self, subject: str, version: Optional[str | int] = None
    ) -> Tuple[str, Mapping[str, Any]]:
        payload = self.get_schema(subject, version=version)
        return payload["schema"], payload

    def get_schema_by_id(self, schema_id: int) -> Mapping[str, Any]:
        try:
            resolved_id = int(schema_id)
        except (TypeError, ValueError) as exc:
            raise SchemaRegistryError(f"Invalid schema id '{schema_id}'.") from exc

        try:
            schema = self.registry_client.get_schema(resolved_id)
        except Exception as exc:  # pragma: no cover - dependency surface area
            raise self._translate_error(exc) from exc

        return self._schema_to_payload(resolved_id, schema)

    # ----------------- Internal helpers -----------------
    def _build_client(self) -> _SchemaRegistryClient:
        client_cls = _SCHEMA_REGISTRY_CLIENT_CLS
        if client_cls is None:  # pragma: no cover - defensive guard
            raise SchemaRegistryError(
                "confluent-kafka SchemaRegistryClient is unavailable."
            )
        return client_cls(self._client_config)

    def _build_client_config(
        self,
        settings: RegistrySettings,
        client_properties: Mapping[str, str],
    ) -> Dict[str, str]:
        config = dict(client_properties)
        config["url"] = settings.url.rstrip("/")
        if settings.auth:
            username, password = settings.auth
            config.setdefault("basic.auth.user.info", f"{username}:{password}")
            config.setdefault(
                "basic.auth.credentials.source", settings.credentials_source
            )
        if settings.client_id:
            config.setdefault("client.id", settings.client_id)
        return config

    def _registered_schema_to_payload(self, registered: Any) -> Mapping[str, Any]:
        schema = registered.schema
        payload: Dict[str, Any] = {
            "subject": registered.subject,
            "version": registered.version,
            "id": registered.schema_id,
            "schema": schema.schema_str,
        }
        schema_type = getattr(schema, "schema_type", None)
        if schema_type:
            payload["schemaType"] = schema_type
        references = getattr(schema, "references", None) or []
        if references:
            payload["references"] = [
                {"name": ref.name, "subject": ref.subject, "version": ref.version}
                for ref in references
            ]
        return payload

    def _schema_to_payload(self, schema_id: int, schema: Any) -> Mapping[str, Any]:
        payload: Dict[str, Any] = {
            "id": schema_id,
            "schema": schema.schema_str,
        }
        schema_type = getattr(schema, "schema_type", None)
        if schema_type:
            payload["schemaType"] = schema_type
        references = getattr(schema, "references", None) or []
        if references:
            payload["references"] = [
                {"name": ref.name, "subject": ref.subject, "version": ref.version}
                for ref in references
            ]
        return payload

    def _translate_error(self, exc: Exception) -> SchemaRegistryError:
        error_cls = _CONFLUENT_SCHEMA_REGISTRY_ERROR_CLS
        if error_cls is not None and isinstance(exc, error_cls):
            message = getattr(exc, "error_message", str(exc))
            status_code = getattr(exc, "http_status_code", None)
            if status_code in {401, 403}:
                return SchemaRegistryAuthError(message)
            if status_code == 404:
                return SchemaRegistryNotFound(message)
            return SchemaRegistryError(message)
        if isinstance(exc, SchemaRegistryError):
            return exc
        return SchemaRegistryError(str(exc))


class InMemorySchemaRegistrySession(SchemaRegistrySessionProtocol):
    """Test helper that mimics a Schema Registry in memory."""

    def __init__(
        self,
        subjects: Mapping[str, Sequence[str]],
        *,
        client_properties: Optional[Mapping[str, str]] = None,
    ):
        self.base_url = "inmemory://schema-registry"
        self.client_id: Optional[str] = None
        self.client_properties = dict(client_properties or {})
        self.registry_identifier: Optional[RegistryIdentifier] = None
        self.registry_client: Any = None
        self._subjects: Dict[str, list[str]] = {
            subject: list(versions) for subject, versions in subjects.items()
        }
        self.kafka_resume_offsets: Dict[str, Dict[int, int]] = {}
        self._schemas_by_id: Dict[int, Mapping[str, Any]] = {}

    def close(self) -> None:
        return None

    def list_subjects(self) -> Sequence[str]:
        return sorted(self._subjects.keys())

    def list_versions(self, subject: str) -> Sequence[int]:
        try:
            schemas = self._subjects[subject]
        except KeyError as exc:
            raise SchemaRegistryNotFound(
                f"Subject '{subject}' was not found in the Schema Registry."
            ) from exc
        return list(range(1, len(schemas) + 1))

    def _resolve_schema(
        self, subject: str, version: Optional[str | int]
    ) -> Tuple[int, str]:
        try:
            schemas = self._subjects[subject]
        except KeyError as exc:
            raise SchemaRegistryNotFound(
                f"Subject '{subject}' was not found in the Schema Registry."
            ) from exc

        if version in (None, "latest"):
            if not schemas:
                raise SchemaRegistryNotFound(
                    f"Subject '{subject}' does not contain any schema versions."
                )
            version_index = len(schemas) - 1
            version_number = len(schemas)
        else:
            try:
                version_number = int(version)
            except (TypeError, ValueError) as exc:
                raise SchemaRegistryError(
                    f"Invalid schema version '{version}' for subject '{subject}'."
                ) from exc

            if version_number < 1 or version_number > len(schemas):
                raise SchemaRegistryNotFound(
                    f"Subject '{subject}' does not have version {version_number}."
                )

            version_index = version_number - 1

        return version_number, schemas[version_index]

    def get_schema(
        self, subject: str, version: Optional[str | int] = None
    ) -> Mapping[str, Any]:
        version_number, schema_text = self._resolve_schema(subject, version)
        return {
            "subject": subject,
            "version": version_number,
            "id": version_number,
            "schema": schema_text,
        }

    def get_schema_text(
        self, subject: str, version: Optional[str | int] = None
    ) -> Tuple[str, Mapping[str, Any]]:
        payload = self.get_schema(subject, version=version)
        return payload["schema"], payload

    def register_schema_id(
        self,
        schema_id: int,
        schema: Mapping[str, Any] | str,
        *,
        schema_type: str | None = "AVRO",
        references: Optional[Sequence[Mapping[str, Any]]] = None,
    ) -> None:
        try:
            key = int(schema_id)
        except (TypeError, ValueError) as exc:
            raise SchemaRegistryError(f"Invalid schema id '{schema_id}'.") from exc

        if isinstance(schema, Mapping):
            schema_text = json.dumps(schema)
        else:
            schema_text = str(schema)

        payload: Dict[str, Any] = {
            "id": key,
            "schema": schema_text,
        }
        if schema_type is not None:
            payload["schemaType"] = schema_type
        if references is not None:
            payload["references"] = list(references)

        self._schemas_by_id[key] = payload

    def get_schema_by_id(self, schema_id: int) -> Mapping[str, Any]:
        try:
            key = int(schema_id)
        except (TypeError, ValueError) as exc:
            raise SchemaRegistryError(f"Invalid schema id '{schema_id}'.") from exc

        try:
            payload = self._schemas_by_id[key]
        except KeyError as exc:
            raise SchemaRegistryNotFound(
                f"Schema id '{schema_id}' was not found in the Schema Registry."
            ) from exc

        return dict(payload)


@dataclass
class _StoredSession:
    session: SchemaRegistrySessionProtocol
    registry_identifier: Optional[RegistryIdentifier]


@dataclass
class _RegistryClientHandle:
    client: Any
    refcount: int = 0


class SchemaRegistrySessionStore:
    """Thread-safe store for active Schema Registry sessions."""

    def __init__(self) -> None:
        self._sessions: Dict[str, _StoredSession] = {}
        self._registry_clients: Dict[RegistryIdentifier, _RegistryClientHandle] = {}
        self._registry_locks: Dict[RegistryIdentifier, threading.RLock] = {}
        self._lock = threading.RLock()

    def create(
        self,
        session: SchemaRegistrySessionProtocol,
        *,
        session_id: Optional[str] = None,
    ) -> str:
        key = session_id or secrets.token_urlsafe(16)
        record = _StoredSession(
            session=session,
            registry_identifier=getattr(session, "registry_identifier", None),
        )
        with self._lock:
            previous = self._sessions.get(key)
            self._sessions[key] = record
        if previous is not None:
            try:
                previous.session.close()
            except Exception:  # pragma: no cover - defensive cleanup
                pass
        return key

    def get(self, session_id: str) -> SchemaRegistrySessionProtocol:
        with self._lock:
            try:
                record = self._sessions[session_id]
            except KeyError as exc:
                raise KeyError(
                    f"Unknown Schema Registry session '{session_id}'."
                ) from exc
        return record.session

    def remove(self, session_id: str) -> None:
        with self._lock:
            record = self._sessions.pop(session_id, None)
        if record is not None:
            try:
                record.session.close()
            except Exception:  # pragma: no cover - defensive cleanup
                pass

    def clear(self) -> None:
        with self._lock:
            sessions = list(self._sessions.values())
            self._sessions.clear()
        for record in sessions:
            try:
                record.session.close()
            except Exception:  # pragma: no cover - defensive cleanup
                pass

    def items(self) -> Iterable[Tuple[str, SchemaRegistrySessionProtocol]]:
        with self._lock:
            return [(key, record.session) for key, record in self._sessions.items()]

    def __contains__(self, session_id: object) -> bool:
        if not isinstance(session_id, str):
            return False
        with self._lock:
            return session_id in self._sessions

    # -------- Registry client management --------
    def acquire_registry_client(
        self,
        identifier: RegistryIdentifier,
        factory: Callable[[], Any],
    ) -> Any:
        with self._lock:
            handle = self._registry_clients.get(identifier)
            if handle is not None:
                handle.refcount += 1
                self._registry_locks.setdefault(identifier, threading.RLock())
                return handle.client

        client = factory()

        with self._lock:
            handle = self._registry_clients.get(identifier)
            if handle is None:
                self._registry_clients[identifier] = _RegistryClientHandle(
                    client=client, refcount=1
                )
                self._registry_locks.setdefault(identifier, threading.RLock())
                return client
            handle.refcount += 1
            existing = handle.client

        self._close_registry_client(client)
        return existing

    def release_registry_client(
        self, identifier: RegistryIdentifier, client: Any
    ) -> None:
        handle: Optional[_RegistryClientHandle]
        with self._lock:
            handle = self._registry_clients.get(identifier)
            if handle is None:
                return
            handle.refcount -= 1
            if handle.refcount > 0:
                return
            self._registry_clients.pop(identifier, None)
            self._registry_locks.pop(identifier, None)
        self._close_registry_client(handle.client)

    def acquire_registry_lock(
        self,
        identifier: RegistryIdentifier,
        *,
        blocking: bool = True,
        timeout: float = -1,
    ) -> bool:
        lock = self._get_or_create_registry_lock(identifier)
        return lock.acquire(blocking, timeout)

    def release_registry_lock(self, identifier: RegistryIdentifier) -> None:
        with self._lock:
            lock = self._registry_locks.get(identifier)
        if lock is None:
            raise KeyError(f"No registry lock registered for '{identifier}'.")
        lock.release()

    def active_registry_clients(self) -> Iterable[Tuple[RegistryIdentifier, Any]]:
        with self._lock:
            return [
                (identifier, handle.client)
                for identifier, handle in self._registry_clients.items()
            ]

    def shutdown(self) -> None:
        with self._lock:
            sessions = list(self._sessions.values())
            clients = list(self._registry_clients.values())
            self._sessions.clear()
            self._registry_clients.clear()
            self._registry_locks.clear()
        for record in sessions:
            try:
                record.session.close()
            except Exception:  # pragma: no cover - defensive cleanup
                pass
        for handle in clients:
            self._close_registry_client(handle.client)

    def _get_or_create_registry_lock(
        self, identifier: RegistryIdentifier
    ) -> threading.RLock:
        with self._lock:
            lock = self._registry_locks.get(identifier)
            if lock is None:
                lock = threading.RLock()
                self._registry_locks[identifier] = lock
        return lock

    @staticmethod
    def _close_registry_client(client: Any) -> None:
        close = getattr(client, "close", None)
        if callable(close):
            try:
                close()
            except Exception:  # pragma: no cover - defensive cleanup
                pass
        rest_client = getattr(client, "_rest_client", None)
        session = getattr(rest_client, "session", None)
        if callable(getattr(session, "close", None)):
            try:
                session.close()
            except Exception:  # pragma: no cover - defensive cleanup
                pass


def create_schema_registry_session(
    settings: RegistrySettings,
    *,
    client_properties: Optional[Mapping[str, str]] = None,
    session_store: Optional[SchemaRegistrySessionStore] = None,
    legacy_factory: Optional[Callable[..., SchemaRegistrySessionProtocol]] = None,
) -> SchemaRegistrySessionProtocol:
    """Create a registry session using the preferred backend."""

    store = session_store or SESSION_STORE
    if _SCHEMA_REGISTRY_CLIENT_CLS is not None:
        try:
            return SchemaRegistryClientSession(
                settings,
                client_properties=client_properties,
                session_store=store,
            )
        except Exception:
            # Fall back to the legacy HTTP session when the native client cannot
            # be initialised (e.g. dependency mismatch or invalid configuration).
            pass
    fallback_factory = legacy_factory or SchemaRegistrySession
    return fallback_factory(settings, client_properties=client_properties)


# Global session store shared across blueprints.
SESSION_STORE = SchemaRegistrySessionStore()
atexit.register(SESSION_STORE.shutdown)
