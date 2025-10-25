"""Helpers for configuring and interacting with a Schema Registry."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple

from stream_weaver.core.sw_server_core import (
    SchemasDictionary,
    SubjectsDictionary,
    SubjectsSchemasMap,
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
    "SchemaRegistrySession",
    "create_schema_registry_session",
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
    """Session backed entirely by the cached data in ``sw_server_core``."""

    def __init__(self) -> None:
        self.registry_client = None
        self.client_properties: Optional[Mapping[str, str]] = None
        self.base_url = "registry://core-cache"
        self.client_id = None
        self.registry_identifier = RegistryIdentifier(url=self.base_url)

    def close(self) -> None:
        # Lifecycle is managed by ``sw_server_core``.
        return None

    def list_subjects(self) -> Sequence[str]:
        return SubjectsDictionary.get_subject_names()

    def list_versions(self, subject: str) -> Sequence[int]:
        subject_id = self._resolve_subject_id(subject)
        schemas = SubjectsSchemasMap.get_schemas_metadata_for_subject(subject_id)
        return sorted(schema.version for schema in schemas)

    def get_schema(
        self, subject: str, version: Optional[str | int] = None
    ) -> Mapping[str, Any]:
        subject_id = self._resolve_subject_id(subject)

        if version in (None, "latest"):
            metadata = SubjectsSchemasMap.get_latest_schema_metadata_for_subject(
                subject_id
            )
        else:
            metadata = SubjectsSchemasMap.get_schema_metadata_for_subject_version(
                subject_id,
                int(version),  # type: ignore[arg-type]
            )

        schema_text = SchemasDictionary.get_schema(metadata.schema_id)
        payload: Dict[str, Any] = {
            "id": metadata.schema_id,
            "schema": schema_text,
            "subject": subject,
            "version": metadata.version,
        }
        schema_type = getattr(metadata, "schema_type", None)
        if schema_type:
            payload["schemaType"] = schema_type
        return payload

    def get_schema_text(
        self, subject: str, version: Optional[str | int] = None
    ) -> Tuple[str, Mapping[str, Any]]:
        payload = self.get_schema(subject, version=version)
        return payload["schema"], payload

    def get_schema_by_id(self, schema_id: int) -> Mapping[str, Any]:
        try:
            metadata = SchemasDictionary.get_schema_metadata(schema_id)
        except KeyError as exc:
            raise SchemaRegistryNotFound(
                f"Schema id '{schema_id}' was not found in the Schema Registry."
            ) from exc
        schema_text = SchemasDictionary.get_schema(metadata.schema_id)
        payload: Dict[str, Any] = {
            "id": metadata.schema_id,
            "schema": schema_text,
            "version": metadata.version,
        }
        schema_type = getattr(metadata, "schema_type", None)
        if schema_type:
            payload["schemaType"] = schema_type
        return payload

    def _resolve_subject_id(self, subject: str) -> int:
        try:
            return SubjectsDictionary.get_subject_id(subject)
        except KeyError as exc:
            raise SchemaRegistryNotFound(
                f"Subject '{subject}' was not found in the Schema Registry."
            ) from exc


def create_schema_registry_session(
    settings: RegistrySettings | None = None,
    *,
    client_properties: Optional[Mapping[str, str]] = None,
) -> SchemaRegistrySessionProtocol:
    """Create a session that surfaces cached Schema Registry data."""

    _ = settings, client_properties
    return SchemaRegistrySession()
