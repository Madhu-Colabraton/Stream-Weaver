"""Legacy topic helper module retained for import-time compatibility.

Topic Subject Mapping support has been removed from the application. Any
downstream code importing ``stream_weaver.apps.topics`` should rely on the
cached dictionaries in ``stream_weaver.core.sw_server_core`` instead of
requesting the old helpers.
"""

from __future__ import annotations

from typing import Any

__all__: list[str] = []


def __getattr__(attr: str) -> Any:  # pragma: no cover - defensive guard
    raise RuntimeError(
        "stream_weaver.apps.topic_mapping has been removed; use the cached "
        "topic and schema dictionaries instead."
    )
