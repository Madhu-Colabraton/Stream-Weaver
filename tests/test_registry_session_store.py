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

import stream_weaver.apps.registry as registry_module
from stream_weaver.apps.registry import (
    CachedSchemaVersion,
    RegistryIdentifier,
    RegistrySettings,
    SchemaRegistryClientSession,
    SchemaRegistryConfigError,
    SchemaRegistrySessionStore,
)


class DummyClient:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def store(tmp_path: Path) -> SchemaRegistrySessionStore:
    store = SchemaRegistrySessionStore(schema_cache_dir=tmp_path / "tmpSchemas")
    store.schema_cache_dir.mkdir(parents=True, exist_ok=True)
    return store


def test_default_schema_cache_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    store = SchemaRegistrySessionStore()
    expected = (tmp_path / "tmpSchemas").resolve()
    assert store.schema_cache_dir == expected

    store.prepare_runtime()
    assert store.schema_cache_dir.is_dir()

    store.shutdown()


def test_schema_cache_creation_and_update(store: SchemaRegistrySessionStore) -> None:
    identifier = RegistryIdentifier(url="https://registry", username="alice")
    cache = store.get_schema_cache(identifier)
    assert cache.subjects is None

    schema_file = store.schema_cache_dir / "subject-1.json"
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


def test_create_app_honors_schema_cache_dir(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from stream_weaver import create_app

    initial_store = SchemaRegistrySessionStore(schema_cache_dir=tmp_path / "initial")
    monkeypatch.setattr(registry_module, "SESSION_STORE", initial_store)

    target_dir = tmp_path / "custom-cache"
    app = create_app(config={"SCHEMA_CACHE_DIR": str(target_dir)})
    try:
        assert registry_module.SESSION_STORE.schema_cache_dir == target_dir.resolve()
        assert registry_module.SESSION_STORE.schema_cache_dir.is_dir()
        assert app.config["SCHEMA_CACHE_DIR"] == str(target_dir)
    finally:
        registry_module.SESSION_STORE.shutdown()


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

    schema_file = store.schema_cache_dir / "subject-1.json"
    schema_file.write_text("{}")

    def updater(registry_cache):
        registry_cache.schema_files[99] = schema_file

    store.update_schema_cache(identifier, updater)

    store.release_registry_client(identifier, client)
    store.shutdown()

    assert client.closed
    assert not store.schema_cache_dir.exists()
    assert not schema_file.exists()


def test_session_numeric_client_properties_are_integers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = RegistrySettings(
        url="https://registry",
        auth=("alice", "secret"),
        credentials_source="USER_INFO",
    )

    class RecordingClient:
        def __init__(self, config):
            self.config = dict(config)

    class DummyStore:
        def __init__(self) -> None:
            self.metadata_cache = registry_module.RegistryMetadataCache()
            self.client = None

        def get_metadata_cache(self, identifier):
            return self.metadata_cache

        def acquire_registry_client(self, identifier, factory):
            self.client = factory()
            return self.client

        def release_registry_client(self, identifier, client) -> None:
            pass

    monkeypatch.setattr(
        registry_module,
        "_SCHEMA_REGISTRY_CLIENT_CLS",
        RecordingClient,
        raising=False,
    )

    session = SchemaRegistryClientSession(
        settings,
        client_properties={
            "max.retries": "4",
            "retries.wait.ms": "2000",
            "retries.max.wait.ms": "3000",
            "schema.registry.url.randomize": "true",
            "bootstrap.servers": "ignore-me",
            "client.id": "ignored",
        },
        session_store=DummyStore(),
    )
    try:
        client_config = session.registry_client.config
        effective_config = session._client_config
    finally:
        session.close()

    for key in (
        "max.retries",
        "retries.wait.ms",
        "retries.max.wait.ms",
    ):
        assert isinstance(effective_config[key], int)

    assert effective_config["max.retries"] == 4
    assert effective_config["retries.wait.ms"] == 2000
    assert effective_config["retries.max.wait.ms"] == 3000
    assert effective_config["schema.registry.url.randomize"] is True
    assert "http.connect.timeout.ms" not in effective_config
    assert "http.read.timeout.ms" not in effective_config

    assert client_config["max.retries"] == 4
    assert client_config["retries.wait.ms"] == 2000
    assert client_config["retries.max.wait.ms"] == 3000
    assert client_config["schema.registry.url.randomize"] is True
    assert "http.connect.timeout.ms" not in client_config
    assert "http.read.timeout.ms" not in client_config

    expected_keys = {
        "url",
        "basic.auth.user.info",
        "max.retries",
        "retries.wait.ms",
        "retries.max.wait.ms",
        "schema.registry.url.randomize",
    }
    assert set(effective_config.keys()) == expected_keys
    assert set(client_config.keys()) == expected_keys


def test_session_numeric_client_property_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = RegistrySettings(
        url="https://registry",
        auth=("alice", "secret"),
        credentials_source="USER_INFO",
    )

    class DummyStore:
        def __init__(self) -> None:
            self.metadata_cache = registry_module.RegistryMetadataCache()

        def get_metadata_cache(self, identifier):
            return self.metadata_cache

        def acquire_registry_client(self, identifier, factory):
            return factory()

        def release_registry_client(self, identifier, client) -> None:
            pass

    monkeypatch.setattr(
        registry_module,
        "_SCHEMA_REGISTRY_CLIENT_CLS",
        object,
        raising=False,
    )

    with pytest.raises(SchemaRegistryConfigError):
        SchemaRegistryClientSession(
            settings,
            client_properties={"max.retries": "not-a-number"},
            session_store=DummyStore(),
        )


def test_session_filters_unrecognized_client_properties(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = RegistrySettings(
        url="https://registry",
        auth=("alice", "secret"),
        credentials_source="USER_INFO",
    )

    class RecordingClient:
        def __init__(self, config):
            self.config = dict(config)

    class DummyStore:
        def __init__(self) -> None:
            self.metadata_cache = registry_module.RegistryMetadataCache()

        def get_metadata_cache(self, identifier):
            return self.metadata_cache

        def acquire_registry_client(self, identifier, factory):
            return factory()

        def release_registry_client(self, identifier, client) -> None:
            pass

    monkeypatch.setattr(
        registry_module,
        "_SCHEMA_REGISTRY_CLIENT_CLS",
        RecordingClient,
        raising=False,
    )

    session = SchemaRegistryClientSession(
        settings,
        client_properties={
            "schema.registry.url": "https://other-registry",
            "bootstrap.servers": "kafka:9092",
            "basic.auth.credentials.source": "USER_INFO",
            "client.id": "example-client",
            "http.connect.timeout.ms": "1800",
            "max.retries": "7",
        },
        session_store=DummyStore(),
    )
    try:
        confluent_config = session.registry_client.config
    finally:
        session.close()

    assert "schema.registry.url" not in confluent_config
    assert "bootstrap.servers" not in confluent_config
    assert "basic.auth.credentials.source" not in confluent_config
    assert "client.id" not in confluent_config
    assert "http.connect.timeout.ms" not in confluent_config
    assert "http.read.timeout.ms" not in confluent_config
    assert confluent_config["url"] == "https://registry"
    assert confluent_config["basic.auth.user.info"] == "alice:secret"
    assert confluent_config["max.retries"] == 7


def test_session_prefers_subject_versions(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = RegistrySettings(
        url="https://registry",
        auth=("alice", "secret"),
        credentials_source="USER_INFO",
    )

    calls: list[tuple[str, str]] = []

    class RecordingClient:
        def __init__(self, config):
            self.config = dict(config)

        def get_subject_versions(self, subject):
            calls.append(("get_subject_versions", subject))
            return [
                {"version": 1, "id": 101},
                {"version": "2", "schema_id": "101"},
                {"version": 3, "schemaId": 202},
            ]

        def get_versions(self, subject):
            calls.append(("get_versions", subject))
            return [1, 2, 3]

    class DummyStore:
        def __init__(self) -> None:
            self.metadata_cache = registry_module.RegistryMetadataCache()

        def get_metadata_cache(self, identifier):
            return self.metadata_cache

        def acquire_registry_client(self, identifier, factory):
            return factory()

        def release_registry_client(self, identifier, client) -> None:
            pass

    monkeypatch.setattr(
        registry_module,
        "_SCHEMA_REGISTRY_CLIENT_CLS",
        RecordingClient,
        raising=False,
    )

    session = SchemaRegistryClientSession(settings, session_store=DummyStore())
    try:
        versions = session.list_versions("demo.subject")
    finally:
        session.close()

    assert versions == [1, 2, 3]
    assert calls == [("get_subject_versions", "demo.subject")]

    cache = session._metadata_cache
    assert cache.get_versions("demo.subject") == [1, 2, 3]
    assert cache.get_schema_versions(101) == [1, 2]
    assert cache.get_schema_versions(202) == [3]
