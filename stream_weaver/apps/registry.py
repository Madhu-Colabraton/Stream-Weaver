"""Helpers for configuring and interacting with a Schema Registry."""

from __future__ import annotations

import importlib
import importlib.util
import json
from contextlib import suppress
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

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
    "SchemaRegistrySessionProtocol",
    "SchemaRegistryClientSession",
    "InMemorySchemaRegistrySession",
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

_CONFLUENT_MISSING_MESSAGE = (
    "Schema Registry support requires the 'confluent-kafka' package with "
    "Schema Registry extras installed. Install 'confluent-kafka[schema-registry]' "
    "to continue."
)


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


_DEFAULT_SCHEMA_REGISTRY_CLIENT_CONFIG: Dict[str, int] = {
    "max.retries": 10,
    "retries.wait.ms": 2000,
    "retries.max.wait.ms": 30000,
}

_NUMERIC_SCHEMA_REGISTRY_PROPERTY_KEYS: Tuple[str, ...] = tuple(
    _DEFAULT_SCHEMA_REGISTRY_CLIENT_CONFIG.keys()
)

_BOOLEAN_CLIENT_PROPERTY_KEYS: Tuple[str, ...] = ("schema.registry.url.randomize",)

_SCHEMA_REGISTRY_CLIENT_ALLOWED_KEYS: Tuple[str, ...] = (
    "url",
    "basic.auth.user.info",
    "max.retries",
    "retries.wait.ms",
    "retries.max.wait.ms",
    "schema.registry.url.randomize",
)

_KAFKA_ONLY_CLIENT_PROPERTIES: Tuple[str, ...] = (
    "bootstrap.servers",
    "security.protocol",
    "sasl.mechanisms",
    "sasl.username",
    "sasl.password",
    "session.timeout.ms",
    "group.id",
    "group_id",
    "auto_offset_reset",
    "enable_auto_commit",
    "heartbeat_interval_ms",
    "session_timeout_ms",
    "max_poll_interval_ms",
    "max_poll_records",
    "confluent.schema.registry.data.contract.enable",
)

_REDUNDANT_CLIENT_PROPERTIES: Tuple[str, ...] = (
    "schema.registry.url",
    "schema.registry.basic.auth.user.info",
    "basic.auth.credentials.source",
)


def _parse_numeric_client_properties(properties: Mapping[str, Any]) -> Dict[str, int]:
    """Return parsed integer overrides for recognised numeric client keys."""

    parsed: Dict[str, int] = {}
    for key in _NUMERIC_SCHEMA_REGISTRY_PROPERTY_KEYS:
        if key not in properties:
            continue

        raw_value = properties[key]
        if isinstance(raw_value, str):
            candidate: Any = raw_value.strip()
        else:
            candidate = raw_value

        try:
            parsed[key] = int(candidate)
        except (TypeError, ValueError) as exc:
            raise SchemaRegistryConfigError(
                f"Schema Registry property '{key}' must be an integer value."
            ) from exc

    return parsed


def _parse_boolean_client_properties(properties: Mapping[str, Any]) -> Dict[str, bool]:
    """Return parsed boolean overrides for recognised client keys."""

    parsed: Dict[str, bool] = {}
    for key in _BOOLEAN_CLIENT_PROPERTY_KEYS:
        if key not in properties:
            continue

        raw_value = properties[key]
        if isinstance(raw_value, bool):
            parsed[key] = raw_value
            continue

        if isinstance(raw_value, str):
            lowered = raw_value.strip().lower()
            if lowered in {"true", "1", "yes", "on"}:
                parsed[key] = True
                continue
            if lowered in {"false", "0", "no", "off"}:
                parsed[key] = False
                continue

        raise SchemaRegistryConfigError(
            f"Schema Registry property '{key}' must be a boolean value."
        )

    return parsed


def _filter_confluent_client_config(config: Mapping[str, Any]) -> Dict[str, Any]:
    """Return a mapping containing only keys accepted by the client library."""

    return {
        key: value
        for key, value in config.items()
        if key in _SCHEMA_REGISTRY_CLIENT_ALLOWED_KEYS
        and key not in _KAFKA_ONLY_CLIENT_PROPERTIES
        and key not in _REDUNDANT_CLIENT_PROPERTIES
        and value is not None
    }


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


class SchemaRegistryClientSession(SchemaRegistrySessionProtocol):
    """Adapter around ``confluent_kafka.SchemaRegistryClient``."""

    def __init__(
        self,
        settings: RegistrySettings,
        *,
        client_properties: Optional[Mapping[str, str]] = None,
    ) -> None:
        if _SCHEMA_REGISTRY_CLIENT_CLS is None:
            raise SchemaRegistryError(_CONFLUENT_MISSING_MESSAGE)

        self._settings = settings
        self.registry_identifier = RegistryIdentifier.from_settings(settings)
        self.base_url = self.registry_identifier.url
        self.client_id = settings.client_id
        self.client_properties = dict(client_properties or {})
        self.kafka_resume_offsets: Dict[str, Dict[int, int]] = {}
        self._client_config = self._build_client_config(
            settings, self.client_properties
        )
        self.registry_client = self._build_client()
        self._closed = False

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        close = getattr(self.registry_client, "close", None)
        if callable(close):  # pragma: no cover - defensive cleanup
            try:
                close()
            except Exception:
                pass
        rest_client = getattr(self.registry_client, "_rest_client", None)
        session = getattr(rest_client, "session", None)
        if callable(getattr(session, "close", None)):
            try:
                session.close()
            except Exception:  # pragma: no cover - defensive cleanup
                pass

    # ----------------- Registry operations -----------------
    def list_subjects(self) -> Sequence[str]:
        try:
            subjects = self.registry_client.get_subjects()
        except Exception as exc:  # pragma: no cover - dependency surface area
            raise self._translate_error(exc) from exc
        return [str(subject) for subject in subjects]

    def list_versions(self, subject: str) -> Sequence[int]:
        try:
            subject_versions = self.registry_client.get_subject_versions(subject)
        except Exception as exc:  # pragma: no cover - dependency surface area
            raise self._translate_error(exc) from exc
        normalized, _ = self._normalise_subject_versions(subject_versions)
        return normalized

    @staticmethod
    def _normalise_subject_versions(
        payload: Optional[Iterable[Any]],
    ) -> Tuple[list[int], Dict[int, list[int]]]:
        versions: list[int] = []
        seen_versions: set[int] = set()
        schema_versions: Dict[int, set[int]] = {}

        if payload is None:
            return versions, {}

        for item in payload:
            version_candidate: Any = None
            schema_id_candidate: Any = None

            if isinstance(item, Mapping):
                version_candidate = (
                    item.get("version")
                    or item.get("schema_version")
                    or item.get("schemaVersion")
                )
                schema_id_candidate = (
                    item.get("id") or item.get("schema_id") or item.get("schemaId")
                )
            else:
                version_candidate = getattr(item, "version", None)
                if version_candidate is None:
                    version_candidate = getattr(item, "schema_version", None)
                if version_candidate is None:
                    version_candidate = getattr(item, "schemaVersion", None)

                schema_id_candidate = getattr(item, "id", None)
                if schema_id_candidate is None:
                    schema_id_candidate = getattr(item, "schema_id", None)
                if schema_id_candidate is None:
                    schema_id_candidate = getattr(item, "schemaId", None)

            try:
                version_number = int(version_candidate)
            except (TypeError, ValueError):
                continue

            if version_number not in seen_versions:
                seen_versions.add(version_number)
                versions.append(version_number)

            try:
                schema_identifier = (
                    int(schema_id_candidate)
                    if schema_id_candidate is not None
                    else None
                )
            except (TypeError, ValueError):
                schema_identifier = None

            if schema_identifier is not None:
                schema_versions.setdefault(schema_identifier, set()).add(version_number)

        versions.sort()
        normalized_schema_versions = {
            schema_id: sorted(version_set)
            for schema_id, version_set in schema_versions.items()
        }
        return versions, normalized_schema_versions

    def get_schema(
        self, subject: str, version: Optional[str | int] = None
    ) -> Mapping[str, Any]:
        if version in (None, "latest"):
            try:
                registered = self.registry_client.get_latest_version(subject)
            except Exception as exc:  # pragma: no cover - dependency surface area
                raise self._translate_error(exc) from exc
            return self._registered_schema_to_payload(registered)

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
        filtered_config = _filter_confluent_client_config(self._client_config)
        return client_cls(filtered_config)

    def _build_client_config(
        self,
        settings: RegistrySettings,
        client_properties: Mapping[str, str],
    ) -> Dict[str, Any]:
        config: Dict[str, Any] = {"url": settings.url.rstrip("/")}
        config.update(_DEFAULT_SCHEMA_REGISTRY_CLIENT_CONFIG)

        numeric_overrides = _parse_numeric_client_properties(client_properties)
        if numeric_overrides:
            config.update(numeric_overrides)

        boolean_overrides = _parse_boolean_client_properties(client_properties)
        if boolean_overrides:
            config.update(boolean_overrides)

        if settings.auth:
            username, password = settings.auth
            config["basic.auth.user.info"] = f"{username}:{password}"
        return _filter_confluent_client_config(config)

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
        self.registry_identifier: Optional[RegistryIdentifier] = RegistryIdentifier(
            url=self.base_url
        )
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
        if version in (None, "latest"):
            version_number, schema_text = self._resolve_schema(subject, version)
        else:
            try:
                resolved_version = int(version)
            except (TypeError, ValueError) as exc:
                raise SchemaRegistryError(
                    f"Invalid schema version '{version}' for subject '{subject}'."
                ) from exc
            version_number, schema_text = self._resolve_schema(
                subject, resolved_version
            )

        payload = {
            "subject": subject,
            "version": version_number,
            "id": version_number,
            "schema": schema_text,
        }
        self._schemas_by_id[version_number] = dict(payload)
        return payload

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


def create_schema_registry_session(
    settings: RegistrySettings,
    *,
    client_properties: Optional[Mapping[str, str]] = None,
) -> SchemaRegistrySessionProtocol:
    """Create a registry session using the preferred backend."""

    if _SCHEMA_REGISTRY_CLIENT_CLS is None:
        raise SchemaRegistryError(_CONFLUENT_MISSING_MESSAGE)
    return SchemaRegistryClientSession(
        settings,
        client_properties=client_properties,
    )
