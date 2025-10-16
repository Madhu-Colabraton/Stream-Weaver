import json
import sys
import types
from pathlib import Path

import importlib.machinery

import pytest

if "confluent_kafka" not in sys.modules:
    confluent_stub = types.ModuleType("confluent_kafka")
    confluent_stub.__spec__ = importlib.machinery.ModuleSpec(
        "confluent_kafka", loader=None, is_package=True
    )
    confluent_stub.__path__ = []
    schema_registry_stub = types.ModuleType("confluent_kafka.schema_registry")
    schema_registry_stub.__spec__ = importlib.machinery.ModuleSpec(
        "confluent_kafka.schema_registry", loader=None, is_package=True
    )
    schema_registry_stub.__path__ = []
    schema_registry_stub.SchemaRegistryClient = type(
        "SchemaRegistryClient",
        (),
        {},
    )
    error_stub = types.ModuleType("confluent_kafka.schema_registry.error")
    error_stub.__spec__ = importlib.machinery.ModuleSpec(
        "confluent_kafka.schema_registry.error", loader=None
    )
    error_stub.SchemaRegistryError = type("SchemaRegistryError", (Exception,), {})
    confluent_stub.schema_registry = schema_registry_stub
    sys.modules["confluent_kafka"] = confluent_stub
    sys.modules["confluent_kafka.schema_registry"] = schema_registry_stub
    sys.modules["confluent_kafka.schema_registry.error"] = error_stub

from stream_weaver.apps.registry import (
    CachedSchemaVersion,
    RegistryIdentifier,
    SchemaRegistrySessionStore,
)


class DummyClient:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def store(tmp_path: Path) -> SchemaRegistrySessionStore:
    return SchemaRegistrySessionStore(tmp_schemas_dir=tmp_path / "tmpSchemas")


def test_schema_cache_creation_and_update(store: SchemaRegistrySessionStore) -> None:
    identifier = RegistryIdentifier(url="https://registry", username="alice")
    cache = store.get_schema_cache(identifier)
    assert cache.subjects is None

    schema_file = store.tmp_schemas_dir / "subject-1.json"
    schema_file.write_text(json.dumps({"type": "string"}))

    def updater(registry_cache):
        registry_cache.subjects = ("subject",)
        registry_cache.versions.setdefault("subject", {})[1] = CachedSchemaVersion(
            schema_id=10,
            schema_type="AVRO",
            display_name="subject",
            filename=schema_file,
        )
        registry_cache.schema_files[10] = schema_file

    store.update_schema_cache(identifier, updater)

    refreshed = store.get_schema_cache(identifier)
    assert refreshed.subjects == ("subject",)
    assert 1 in refreshed.versions["subject"]
    metadata = refreshed.versions["subject"][1]
    assert metadata.schema_id == 10
    assert metadata.schema_type == "AVRO"
    assert metadata.display_name == "subject"
    assert metadata.filename == schema_file
    assert refreshed.schema_files[10] == schema_file


def test_registry_client_reused_across_sessions(store: SchemaRegistrySessionStore) -> None:
    identifier = RegistryIdentifier(url="https://registry", username="alice")
    client = DummyClient()

    acquired_one = store.acquire_registry_client(identifier, lambda: client)
    assert acquired_one is client

    acquired_two = store.acquire_registry_client(identifier, lambda: DummyClient())
    assert acquired_two is client

    store.release_registry_client(identifier, acquired_one)
    store.release_registry_client(identifier, acquired_two)

    assert not client.closed

    acquired_three = store.acquire_registry_client(identifier, lambda: DummyClient())
    assert acquired_three is client


def test_shutdown_closes_clients_and_clears_cache(store: SchemaRegistrySessionStore) -> None:
    identifier = RegistryIdentifier(url="https://registry", username="alice")
    client = DummyClient()

    store.acquire_registry_client(identifier, lambda: client)

    schema_file = store.tmp_schemas_dir / "subject-1.json"
    schema_file.write_text("{}")

    def updater(registry_cache):
        registry_cache.schema_files[99] = schema_file

    store.update_schema_cache(identifier, updater)

    store.release_registry_client(identifier, client)
    store.shutdown()

    assert client.closed
    assert not store.tmp_schemas_dir.exists()
    assert not schema_file.exists()
