"""Helpers for configuring and interacting with a Schema Registry."""

from __future__ import annotations

import secrets
import json
import threading
from dataclasses import dataclass
from typing import Any, Dict, Iterable, Mapping, Optional, Sequence, Tuple

import requests
from requests import Response
from urllib.parse import quote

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
        self._timeout = timeout
        self.client_properties = dict(client_properties or {})
        self.kafka_resume_offsets: Dict[str, Dict[int, int]] = {}

    # ----------------- HTTP helpers -----------------
    def _request(self, method: str, path: str) -> Response:
        url = self._build_url(path)
        headers = {"Accept": "application/json"}
        try:
            response = requests.request(
                method,
                url,
                auth=self._settings.auth,
                timeout=self._timeout,
                headers=headers,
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

        return dict(payload)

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
            self._sessions[key] = session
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
            self._sessions.pop(session_id, None)

    def clear(self) -> None:
        with self._lock:
            self._sessions.clear()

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
