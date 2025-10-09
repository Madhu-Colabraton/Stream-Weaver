"""Helpers for configuring and interacting with a Schema Registry."""

from __future__ import annotations

import json
import secrets
import threading
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Dict, Iterable, Mapping, Optional, Sequence, Tuple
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
    "parse_properties",
    "build_registry_settings",
    "SchemaRegistrySession",
    "SchemaRegistrySessionProtocol",
    "InMemorySchemaRegistrySession",
    "SchemaRegistrySessionStore",
    "SESSION_STORE",
    "extract_schema_display_name",
]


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
    def list_subjects(self) -> Sequence[str]:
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

    def list_versions(self, subject: str) -> Sequence[int]:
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
    ) -> Mapping[str, Any]:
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
    ) -> Tuple[str, Mapping[str, Any]]:
        payload = self.get_schema(subject, version=version)
        schema = payload.get("schema")
        if not isinstance(schema, str):
            raise SchemaRegistryError(
                "Schema Registry response did not include a schema definition."
            )
        return schema, payload

    def get_schema_by_id(self, schema_id: int) -> Mapping[str, Any]:
        try:
            schema_key = int(schema_id)
        except (TypeError, ValueError) as exc:
            raise SchemaRegistryError(
                f"Invalid schema id '{schema_id}'."
            ) from exc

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
            raise SchemaRegistryError(
                f"Invalid schema id '{schema_id}'."
            ) from exc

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
            raise SchemaRegistryError(
                f"Invalid schema id '{schema_id}'."
            ) from exc

        try:
            payload = self._schemas_by_id[key]
        except KeyError as exc:
            raise SchemaRegistryNotFound(
                f"Schema id '{schema_id}' was not found in the Schema Registry."
            ) from exc

        return dict(payload)


class SchemaRegistrySessionStore:
    """Thread-safe store for active Schema Registry sessions."""

    def __init__(self) -> None:
        self._sessions: Dict[str, SchemaRegistrySessionProtocol] = {}
        self._lock = threading.RLock()

    def create(
        self,
        session: SchemaRegistrySessionProtocol,
        *,
        session_id: Optional[str] = None,
    ) -> str:
        key = session_id or secrets.token_urlsafe(16)
        with self._lock:
            previous = self._sessions.get(key)
            self._sessions[key] = session
        if previous is not None:
            try:
                previous.close()
            except Exception:  # pragma: no cover - defensive cleanup
                pass
        return key

    def get(self, session_id: str) -> SchemaRegistrySessionProtocol:
        with self._lock:
            try:
                return self._sessions[session_id]
            except KeyError as exc:
                raise KeyError(
                    f"Unknown Schema Registry session '{session_id}'."
                ) from exc

    def remove(self, session_id: str) -> None:
        with self._lock:
            session = self._sessions.pop(session_id, None)
        if session is not None:
            try:
                session.close()
            except Exception:  # pragma: no cover - defensive cleanup
                pass

    def clear(self) -> None:
        with self._lock:
            sessions = list(self._sessions.values())
            self._sessions.clear()
        for session in sessions:
            try:
                session.close()
            except Exception:  # pragma: no cover - defensive cleanup
                pass

    def __contains__(self, session_id: object) -> bool:
        if not isinstance(session_id, str):
            return False
        with self._lock:
            return session_id in self._sessions

    def items(self) -> Iterable[Tuple[str, SchemaRegistrySessionProtocol]]:
        with self._lock:
            return list(self._sessions.items())


# Global session store shared across blueprints.
SESSION_STORE = SchemaRegistrySessionStore()
