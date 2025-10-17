"""Helpers for configuring and interacting with a Schema Registry."""

from __future__ import annotations

import atexit
import importlib
import importlib.util
import json
import secrets
import shutil
import threading
from contextlib import suppress
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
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
    "CachedSchemaVersion",
    "RegistrySchemaCache",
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


@dataclass
class CachedSchemaMetadata:
    """Metadata describing a cached schema payload."""

    subject: Optional[str]
    version: Optional[int]
    schema_id: Optional[int]
    schema_type: Optional[str]
    schema_name: Optional[str]
    filename: Optional[str]
    payload: Dict[str, Any] = field(default_factory=dict)

    def as_payload(self, schema_text: str) -> Dict[str, Any]:
        payload = deepcopy(self.payload)
        payload["schema"] = schema_text
        return payload


class RegistryMetadataCache:
    """Cache that stores schema registry metadata for a given identifier."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._subjects: Optional[list[str]] = None
        self._subject_versions: Dict[str, list[int]] = {}
        self._schemas_by_id: Dict[int, CachedSchemaMetadata] = {}
        self._schemas_by_subject_version: Dict[
            tuple[str, int], CachedSchemaMetadata
        ] = {}
        self._schema_versions_by_id: Dict[int, list[int]] = {}

    def get_subjects(self) -> Optional[list[str]]:
        with self._lock:
            if self._subjects is None:
                return None
            return list(self._subjects)

    def set_subjects(self, subjects: Sequence[str]) -> None:
        normalized = sorted({str(subject) for subject in subjects})
        with self._lock:
            self._subjects = normalized

    def add_subject(self, subject: str) -> None:
        key = str(subject)
        with self._lock:
            if self._subjects is None:
                self._subjects = [key]
            elif key not in self._subjects:
                self._subjects.append(key)
                self._subjects.sort()

    def get_versions(self, subject: str) -> Optional[list[int]]:
        normalized = str(subject)
        with self._lock:
            versions = self._subject_versions.get(normalized)
            if versions is None:
                return None
            return list(versions)

    def set_versions(self, subject: str, versions: Sequence[int]) -> None:
        normalized_subject = str(subject)
        normalized_versions = sorted({int(version) for version in versions})
        with self._lock:
            self._subject_versions[normalized_subject] = normalized_versions
            if self._subjects is None:
                self._subjects = [normalized_subject]
            elif normalized_subject not in self._subjects:
                self._subjects.append(normalized_subject)
                self._subjects.sort()

    def get_schema_versions(self, schema_id: int) -> Optional[list[int]]:
        key = int(schema_id)
        with self._lock:
            versions = self._schema_versions_by_id.get(key)
            if versions is None:
                return None
            return list(versions)

    def set_schema_versions(self, schema_id: int, versions: Sequence[int]) -> None:
        key = int(schema_id)
        normalized_versions = sorted({int(version) for version in versions})
        with self._lock:
            if normalized_versions:
                self._schema_versions_by_id[key] = normalized_versions
            else:
                self._schema_versions_by_id.pop(key, None)

    def get_latest_version(self, subject: str) -> Optional[int]:
        normalized = str(subject)
        with self._lock:
            versions = self._subject_versions.get(normalized)
            if versions:
                return max(versions)
            candidates = [
                version
                for (cached_subject, version) in self._schemas_by_subject_version
                if cached_subject == normalized
            ]
        if candidates:
            return max(candidates)
        return None

    def get_schema(self, subject: str, version: int) -> Optional[CachedSchemaMetadata]:
        key = (str(subject), int(version))
        with self._lock:
            return self._schemas_by_subject_version.get(key)

    def get_schema_by_id(self, schema_id: int) -> Optional[CachedSchemaMetadata]:
        key = int(schema_id)
        with self._lock:
            return self._schemas_by_id.get(key)

    def store_schema(self, metadata: CachedSchemaMetadata) -> None:
        subject = metadata.subject
        version = metadata.version
        schema_id = metadata.schema_id
        with self._lock:
            if subject is not None and version is not None:
                key = (subject, version)
                self._schemas_by_subject_version[key] = metadata
                versions = self._subject_versions.setdefault(subject, [])
                if version not in versions:
                    versions.append(version)
                    versions.sort()
                if self._subjects is None:
                    self._subjects = [subject]
                elif subject not in self._subjects:
                    self._subjects.append(subject)
                    self._subjects.sort()
            if schema_id is not None:
                self._schemas_by_id[schema_id] = metadata
                if version is not None:
                    schema_versions = self._schema_versions_by_id.setdefault(
                        schema_id, []
                    )
                    if version not in schema_versions:
                        schema_versions.append(version)
                        schema_versions.sort()

    def invalidate(self, metadata: CachedSchemaMetadata) -> None:
        subject = metadata.subject
        version = metadata.version
        schema_id = metadata.schema_id
        with self._lock:
            if schema_id is not None:
                existing = self._schemas_by_id.get(schema_id)
                if existing is metadata:
                    self._schemas_by_id.pop(schema_id, None)
            if subject is not None and version is not None:
                key = (subject, version)
                existing = self._schemas_by_subject_version.get(key)
                if existing is metadata:
                    self._schemas_by_subject_version.pop(key, None)
            if schema_id is not None and version is not None:
                versions = self._schema_versions_by_id.get(schema_id)
                if versions and version in versions:
                    versions.remove(version)
                    if not versions:
                        self._schema_versions_by_id.pop(schema_id, None)


def _schema_type_to_extension(schema_type: Optional[str]) -> str:
    if not schema_type:
        return "txt"
    normalized = schema_type.strip().lower()
    mapping = {
        "avro": "avsc",
        "json": "json",
        "jsonschema": "json",
        "json_schema": "json",
        "json-schema": "json",
        "protobuf": "proto",
        "proto": "proto",
    }
    return mapping.get(normalized, "txt")


def _ensure_schema_text(schema_text: Any) -> str:
    if isinstance(schema_text, bytes):
        return schema_text.decode("utf-8")
    return str(schema_text)


def _persist_schema_text(schema_text: Any, schema_type: Optional[str]) -> str:
    directory = Path.cwd() / "tmpSchemas"
    directory.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.utcnow().strftime("%Y%m%d%H%M%S%f")
    extension = _schema_type_to_extension(schema_type)
    candidate = directory / f"{timestamp}.{extension}"
    counter = 1
    while candidate.exists():
        candidate = directory / f"{timestamp}_{counter}.{extension}"
        counter += 1
    text = _ensure_schema_text(schema_text)
    candidate.write_text(text, encoding="utf-8")
    return str(candidate)


def _load_cached_schema_payload(
    cache: "RegistryMetadataCache",
    *,
    subject: Optional[str] = None,
    version: Optional[int] = None,
    schema_id: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    metadata: Optional[CachedSchemaMetadata] = None
    if subject is not None and version is not None:
        metadata = cache.get_schema(subject, version)
    elif schema_id is not None:
        metadata = cache.get_schema_by_id(schema_id)
    if metadata is None:
        return None
    filename = metadata.filename
    if not filename:
        return None
    try:
        schema_text = Path(filename).read_text(encoding="utf-8")
    except OSError:
        cache.invalidate(metadata)
        return None
    return metadata.as_payload(schema_text)


def _cache_schema_payload(
    cache: "RegistryMetadataCache", payload: Mapping[str, Any]
) -> Dict[str, Any]:
    if "schema" not in payload:
        return dict(payload)
    schema_text = payload["schema"]
    schema_type = payload.get("schemaType")
    filename = _persist_schema_text(schema_text, schema_type)
    schema_id_value = payload.get("id")
    try:
        schema_id = int(schema_id_value) if schema_id_value is not None else None
    except (TypeError, ValueError):
        schema_id = None
    version_value = payload.get("version")
    try:
        version = int(version_value) if version_value is not None else None
    except (TypeError, ValueError):
        version = None
    subject_value = payload.get("subject")
    subject = str(subject_value) if subject_value is not None else None
    schema_name = extract_schema_display_name(schema_text, schema_type)
    cached_payload = deepcopy(dict(payload))
    cached_payload.pop("schema", None)
    metadata = CachedSchemaMetadata(
        subject=subject,
        version=version,
        schema_id=schema_id,
        schema_type=schema_type,
        schema_name=schema_name,
        filename=filename,
        payload=cached_payload,
    )
    cache.store_schema(metadata)
    return metadata.as_payload(_ensure_schema_text(schema_text))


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

    def list_versions_via_schema(
        self, subject: str
    ) -> Sequence[int]:  # pragma: no cover - structural typing
        """Return version numbers discovered via schema metadata."""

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
        session_store: "SchemaRegistrySessionStore",
    ) -> None:
        if _SCHEMA_REGISTRY_CLIENT_CLS is None:
            raise SchemaRegistryError(_CONFLUENT_MISSING_MESSAGE)

        self._settings = settings
        self.registry_identifier = RegistryIdentifier.from_settings(settings)
        self.base_url = self.registry_identifier.url
        self.client_id = settings.client_id
        self.client_properties = dict(client_properties or {})
        self.kafka_resume_offsets: Dict[str, Dict[int, int]] = {}
        self._store = session_store
        self._metadata_cache = self._store.get_metadata_cache(self.registry_identifier)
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
        cached_subjects = self._metadata_cache.get_subjects()
        if cached_subjects is not None:
            return list(cached_subjects)
        try:
            subjects = self.registry_client.get_subjects()
        except Exception as exc:  # pragma: no cover - dependency surface area
            raise self._translate_error(exc) from exc
        normalized = [str(subject) for subject in subjects]
        self._metadata_cache.set_subjects(normalized)
        return normalized

    def list_versions(self, subject: str) -> Sequence[int]:
        cached_versions = self._metadata_cache.get_versions(subject)
        if cached_versions is not None:
            return list(cached_versions)
        normalized: list[int] = []
        schema_version_map: Dict[int, list[int]] = {}
        subject_versions_error: Optional[SchemaRegistryError] = None

        try:
            subject_versions = self.registry_client.get_subject_versions(subject)
        except AttributeError:
            subject_versions = None
        except Exception as exc:  # pragma: no cover - dependency surface area
            translated = self._translate_error(exc)
            if isinstance(translated, SchemaRegistryNotFound):
                raise translated
            subject_versions_error = translated
            subject_versions = None
        else:
            normalized, schema_version_map = self._normalise_subject_versions(
                subject_versions
            )

        if not normalized:
            try:
                fallback_versions = list(self.registry_client.get_versions(subject))
            except Exception as exc:  # pragma: no cover - dependency surface area
                translated = self._translate_error(exc)
                if subject_versions_error is not None:
                    raise subject_versions_error from exc
                raise translated from exc
            normalized = [int(version) for version in fallback_versions]

        self._metadata_cache.set_versions(subject, normalized)
        for schema_id, versions in schema_version_map.items():
            self._metadata_cache.set_schema_versions(schema_id, versions)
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

    def list_versions_via_schema(self, subject: str) -> Sequence[int]:
        try:
            latest = self.get_schema(subject, version="latest")
        except SchemaRegistryNotFound:
            return []
        except SchemaRegistryError:
            return []

        schema_id_value = latest.get("id")
        try:
            schema_id = int(schema_id_value) if schema_id_value is not None else None
        except (TypeError, ValueError):
            schema_id = None
        if schema_id is None:
            return []

        try:
            schema_versions = self.registry_client.get_schema_versions(
                schema_id, subject_name=subject
            )
        except Exception:  # pragma: no cover - dependency surface area
            return []

        discovered: list[int] = []
        seen: set[int] = set()
        for item in schema_versions or []:
            version_candidate = getattr(item, "version", None)
            if version_candidate is None and isinstance(item, Mapping):
                version_candidate = item.get("version")
            if version_candidate is None:
                continue
            try:
                number = int(version_candidate)
            except (TypeError, ValueError):
                continue
            if number not in seen:
                seen.add(number)
                discovered.append(number)

        discovered.sort()
        if schema_id is not None and discovered:
            self._metadata_cache.set_schema_versions(schema_id, discovered)
        return discovered

    def get_schema(
        self, subject: str, version: Optional[str | int] = None
    ) -> Mapping[str, Any]:
        resolved_version: Optional[int]
        cached_payload: Optional[Dict[str, Any]] = None
        if version in (None, "latest"):
            resolved_version = self._metadata_cache.get_latest_version(subject)
            if resolved_version is not None:
                cached_payload = _load_cached_schema_payload(
                    self._metadata_cache, subject=subject, version=resolved_version
                )
                if cached_payload is not None:
                    return cached_payload
            try:
                registered = self.registry_client.get_latest_version(subject)
            except Exception as exc:  # pragma: no cover - dependency surface area
                raise self._translate_error(exc) from exc
            payload = self._registered_schema_to_payload(registered)
        else:
            try:
                resolved_version = int(version)
            except (TypeError, ValueError) as exc:
                raise SchemaRegistryError(
                    f"Invalid schema version '{version}' for subject '{subject}'."
                ) from exc
            cached_payload = _load_cached_schema_payload(
                self._metadata_cache, subject=subject, version=resolved_version
            )
            if cached_payload is not None:
                return cached_payload
            try:
                registered = self.registry_client.get_version(subject, resolved_version)
            except Exception as exc:  # pragma: no cover - dependency surface area
                raise self._translate_error(exc) from exc
            payload = self._registered_schema_to_payload(registered)

        if cached_payload is not None:
            return cached_payload

        cached = _cache_schema_payload(self._metadata_cache, payload)
        return cached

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

        cached = _load_cached_schema_payload(
            self._metadata_cache, schema_id=resolved_id
        )
        if cached is not None:
            return cached

        try:
            schema = self.registry_client.get_schema(resolved_id)
        except Exception as exc:  # pragma: no cover - dependency surface area
            raise self._translate_error(exc) from exc

        payload = self._schema_to_payload(resolved_id, schema)
        return _cache_schema_payload(self._metadata_cache, payload)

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
        metadata_cache: Optional[RegistryMetadataCache] = None,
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
        self._metadata_cache = metadata_cache or RegistryMetadataCache()

    def close(self) -> None:
        return None

    def list_subjects(self) -> Sequence[str]:
        cached_subjects = self._metadata_cache.get_subjects()
        if cached_subjects is not None:
            return list(cached_subjects)
        subjects = sorted(self._subjects.keys())
        self._metadata_cache.set_subjects(subjects)
        return subjects

    def list_versions(self, subject: str) -> Sequence[int]:
        cached_versions = self._metadata_cache.get_versions(subject)
        if cached_versions is not None:
            return list(cached_versions)
        try:
            schemas = self._subjects[subject]
        except KeyError as exc:
            raise SchemaRegistryNotFound(
                f"Subject '{subject}' was not found in the Schema Registry."
            ) from exc
        versions = list(range(1, len(schemas) + 1))
        self._metadata_cache.set_versions(subject, versions)
        return versions

    def list_versions_via_schema(self, subject: str) -> Sequence[int]:
        return self.list_versions(subject)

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
        resolved_version: Optional[int]
        cached_payload: Optional[Dict[str, Any]] = None
        if version in (None, "latest"):
            resolved_version = self._metadata_cache.get_latest_version(subject)
            if resolved_version is not None:
                cached_payload = _load_cached_schema_payload(
                    self._metadata_cache, subject=subject, version=resolved_version
                )
                if cached_payload is not None:
                    return cached_payload
            version_number, schema_text = self._resolve_schema(subject, version)
        else:
            try:
                resolved_version = int(version)
            except (TypeError, ValueError) as exc:
                raise SchemaRegistryError(
                    f"Invalid schema version '{version}' for subject '{subject}'."
                ) from exc
            cached_payload = _load_cached_schema_payload(
                self._metadata_cache, subject=subject, version=resolved_version
            )
            if cached_payload is not None:
                return cached_payload
            version_number, schema_text = self._resolve_schema(
                subject, resolved_version
            )

        payload = {
            "subject": subject,
            "version": version_number,
            "id": version_number,
            "schema": schema_text,
        }
        return _cache_schema_payload(self._metadata_cache, payload)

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

        cached = _load_cached_schema_payload(self._metadata_cache, schema_id=key)
        if cached is not None:
            return cached

        try:
            payload = self._schemas_by_id[key]
        except KeyError as exc:
            raise SchemaRegistryNotFound(
                f"Schema id '{schema_id}' was not found in the Schema Registry."
            ) from exc

        return _cache_schema_payload(self._metadata_cache, payload)


@dataclass
class _StoredSession:
    session: SchemaRegistrySessionProtocol
    registry_identifier: Optional[RegistryIdentifier]


@dataclass
class _RegistryClientHandle:
    client: Any
    refcount: int = 0


@dataclass
class CachedSchemaVersion:
    """Metadata describing a cached schema version."""

    schema_id: int
    schema_type: Optional[str] = None
    display_name: Optional[str] = None
    filename: Optional[Path] = None


@dataclass
class RegistrySchemaCache:
    """Container for cached registry responses for a specific identifier."""

    subjects: Optional[Sequence[str]] = None
    versions: Dict[str, Dict[int, CachedSchemaVersion]] = field(default_factory=dict)
    schema_files: Dict[int, Path] = field(default_factory=dict)


class SchemaRegistrySessionStore:
    """Thread-safe store for active Schema Registry sessions."""

    def __init__(self, *, schema_cache_dir: Path | None = None) -> None:
        self._sessions: Dict[str, _StoredSession] = {}
        self._registry_clients: Dict[RegistryIdentifier, _RegistryClientHandle] = {}
        self._registry_locks: Dict[RegistryIdentifier, threading.RLock] = {}
        self._metadata_caches: Dict[str, RegistryMetadataCache] = {}
        self._schema_caches: Dict[RegistryIdentifier, RegistrySchemaCache] = {}
        self._lock = threading.RLock()
        default_cache_dir = Path.cwd() / "tmpSchemas"
        self._schema_cache_dir = (schema_cache_dir or default_cache_dir).resolve()

    @property
    def schema_cache_dir(self) -> Path:
        """Return the directory shared by registry-aware runtime helpers."""

        return self._schema_cache_dir

    def prepare_runtime(self) -> None:
        """Initialise the cache directory used by registry-aware helpers."""

        shutil.rmtree(self._schema_cache_dir, ignore_errors=True)
        self._schema_cache_dir.mkdir(parents=True, exist_ok=True)

    # -------- Schema cache management --------
    def get_schema_cache(self, identifier: RegistryIdentifier) -> RegistrySchemaCache:
        """Return (and lazily create) the cache for ``identifier``."""

        with self._lock:
            cache = self._schema_caches.get(identifier)
            if cache is None:
                cache = RegistrySchemaCache()
                self._schema_caches[identifier] = cache
            return cache

    def update_schema_cache(
        self,
        identifier: RegistryIdentifier,
        updater: Callable[[RegistrySchemaCache], None],
    ) -> RegistrySchemaCache:
        """Apply ``updater`` to the cache for ``identifier`` under lock."""

        with self._lock:
            cache = self._schema_caches.get(identifier)
            if cache is None:
                cache = RegistrySchemaCache()
                self._schema_caches[identifier] = cache
            updater(cache)
            return cache

    def clear_schema_cache(self, identifier: RegistryIdentifier) -> None:
        """Remove cached data (and any files) for ``identifier``."""

        with self._lock:
            cache = self._schema_caches.pop(identifier, None)
        if cache is not None:
            self._cleanup_cache_files(cache)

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
            handle.refcount = max(0, handle.refcount - 1)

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
            caches = list(self._schema_caches.values())
            self._sessions.clear()
            self._registry_clients.clear()
            self._registry_locks.clear()
            # Metadata caches are retained so they can be reused when the
            # application spins up new sessions after shutdown.
        for record in sessions:
            try:
                record.session.close()
            except Exception:  # pragma: no cover - defensive cleanup
                pass
        for handle in clients:
            self._close_registry_client(handle.client)
        shutil.rmtree(self._schema_cache_dir, ignore_errors=True)

    def _get_or_create_registry_lock(
        self, identifier: RegistryIdentifier
    ) -> threading.RLock:
        with self._lock:
            lock = self._registry_locks.get(identifier)
            if lock is None:
                lock = threading.RLock()
                self._registry_locks[identifier] = lock
        return lock

    def get_metadata_cache(
        self, identifier: Optional[RegistryIdentifier]
    ) -> RegistryMetadataCache:
        key = identifier.canonical if identifier is not None else "__default__"
        with self._lock:
            cache = self._metadata_caches.get(key)
            if cache is None:
                cache = RegistryMetadataCache()
                self._metadata_caches[key] = cache
        return cache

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

    def _cleanup_cache_files(self, cache: RegistrySchemaCache) -> None:
        for filename in list(cache.schema_files.values()):
            path = Path(filename)
            with suppress(FileNotFoundError, OSError):
                path.unlink()


def create_schema_registry_session(
    settings: RegistrySettings,
    *,
    client_properties: Optional[Mapping[str, str]] = None,
    session_store: Optional[SchemaRegistrySessionStore] = None,
) -> SchemaRegistrySessionProtocol:
    """Create a registry session using the preferred backend."""

    store = session_store or SESSION_STORE
    if _SCHEMA_REGISTRY_CLIENT_CLS is None:
        raise SchemaRegistryError(_CONFLUENT_MISSING_MESSAGE)
    return SchemaRegistryClientSession(
        settings,
        client_properties=client_properties,
        session_store=store,
    )


# Global session store shared across blueprints.
SESSION_STORE = SchemaRegistrySessionStore()
atexit.register(SESSION_STORE.shutdown)
