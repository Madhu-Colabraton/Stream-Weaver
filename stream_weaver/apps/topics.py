"""Legacy topic helper module retained for import-time compatibility.

The deterministic Topic Subject Mapping (TSM) pipeline now lives in
``stream_weaver.apps.topic_mapping``. Accessing any of the old helper names
raises a ``RuntimeError`` to make the deprecation explicit for downstream
callers that still import this module.
"""

from __future__ import annotations

from typing import Any

__all__: list[str] = []

TSM_OLD = True


def __getattr__(attr: str) -> Any:  # pragma: no cover - defensive guard
    raise RuntimeError(
        "stream_weaver.apps.topics has been removed; use "
        "stream_weaver.apps.topic_mapping instead."
    )
