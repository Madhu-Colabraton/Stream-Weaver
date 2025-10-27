"""Tests for the registry serializers helpers."""

from __future__ import annotations

import importlib

import pytest


def test_removed_schema_metadata_lookup_helper() -> None:
    """The legacy lookup helper should no longer be importable."""

    module = importlib.reload(
        importlib.import_module("stream_weaver.apps.registry_serializers")
    )

    with pytest.raises(AttributeError):
        getattr(module, "serialise_schema_metadata_lookup")

    with pytest.raises(ImportError):
        exec(
            "from stream_weaver.apps.registry_serializers "
            "import serialise_schema_metadata_lookup",
            {},
            {},
        )
