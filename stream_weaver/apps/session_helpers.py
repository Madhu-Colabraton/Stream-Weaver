"""Shared helpers for session-aware apps."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from flask import request


def extract_session_id(payload: Mapping[str, Any] | None) -> str:
    """Return the session identifier from payload or the active request."""

    payload = payload or {}
    session_id = (payload.get("session") or request.args.get("session") or "").strip()
    if not session_id:
        raise ValueError(
            "Provide a Schema Registry session identifier using 'session'."
        )
    return session_id


def resolve_session_from_query(session_store: Any) -> tuple[str, Any]:
    """Resolve a session using the current request query parameters."""

    session_id = (request.args.get("session") or "").strip()
    if not session_id:
        raise ValueError(
            "Provide a Schema Registry session identifier using 'session'."
        )
    try:
        session = session_store.get(session_id)
    except KeyError as exc:  # pragma: no cover - defensive
        raise ValueError("Unknown Schema Registry session identifier.") from exc
    return session_id, session
