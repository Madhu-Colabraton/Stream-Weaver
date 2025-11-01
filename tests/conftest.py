from __future__ import annotations

import importlib.machinery
import os
import subprocess
import sys
import types
from pathlib import Path


def _prime_kafka_defaults() -> None:
    os.environ.setdefault("STREAM_WEAVER_KAFKA_BOOTSTRAP_SERVERS", "stub:9092")

    try:
        from stream_weaver.core import sw_server_core
    except ImportError:  # pragma: no cover - defensive import guard
        return

    bootstrap = sw_server_core.kafka_conf.get("bootstrap.servers")
    if not bootstrap:
        sw_server_core.kafka_conf["bootstrap.servers"] = "stub:9092"


def _ensure_confluent_stub() -> None:
    if "confluent_kafka" in sys.modules:
        return

    confluent_stub = types.ModuleType("confluent_kafka")
    confluent_stub.__spec__ = importlib.machinery.ModuleSpec(
        "confluent_kafka", loader=None, is_package=True
    )
    confluent_stub.__path__ = []

    class DummyKafkaException(Exception):
        pass

    class DummyKafkaError(Exception):
        pass

    class DummyTopicPartition:
        def __init__(self, topic: str, partition: int, offset: int | None = None) -> None:
            self.topic = topic
            self.partition = partition
            self.offset = offset if offset is not None else -1

    class DummyMessage:
        def __init__(self, data: dict[str, object]) -> None:
            self._data = data

        def error(self):  # pragma: no cover - compatibility shim
            return None

        def topic(self):
            return self._data.get("topic")

        def partition(self):
            return self._data.get("partition")

        def offset(self):
            return self._data.get("offset", 0)

        def timestamp(self):
            return (0, int(self._data.get("timestamp", 0)))

        def value(self):
            return self._data.get("value")

        def key(self):
            return self._data.get("key")

        def headers(self):
            return self._data.get("headers", [])

    class DummyProducer:
        def __init__(self, config):
            self.config = dict(config)

        def produce(self, **kwargs):
            callback = kwargs.get("on_delivery") or kwargs.get("callback")
            if callable(callback):
                message = DummyMessage(
                    {
                        "topic": kwargs.get("topic"),
                        "partition": kwargs.get("partition"),
                        "offset": kwargs.get("offset", 0),
                        "timestamp": kwargs.get("timestamp", 0),
                        "value": kwargs.get("value"),
                        "key": kwargs.get("key"),
                        "headers": kwargs.get("headers", []),
                    }
                )
                callback(None, message)

        def poll(self, *_args, **_kwargs):  # pragma: no cover - shim
            return None

        def flush(self, *_args, **_kwargs):  # pragma: no cover - shim
            return None

    class DummyConsumer:
        def __init__(self, config):
            self.config = dict(config)
            self._assignment: list[DummyTopicPartition] = []

        def subscribe(self, topics, on_assign=None, on_revoke=None):
            if topics:
                self._assignment = [DummyTopicPartition(topics[0], 0)]
                if callable(on_assign):
                    on_assign(self, list(self._assignment))

        def assign(self, partitions):
            self._assignment = list(partitions or [])

        def poll(self, *_args, **_kwargs):
            return None

        def assignment(self):
            return list(self._assignment)

        def close(self):
            return None

        def commit(self, *_args, **_kwargs):  # pragma: no cover - shim
            return None

        def seek(self, *_args, **_kwargs):  # pragma: no cover - shim
            return None

        def offsets_for_times(self, *_args, **_kwargs):  # pragma: no cover - shim
            return []

        def position(self, *_args, **_kwargs):  # pragma: no cover - shim
            return []

    confluent_stub.KafkaException = DummyKafkaException
    confluent_stub.KafkaError = DummyKafkaError
    confluent_stub.TopicPartition = DummyTopicPartition
    confluent_stub.OFFSET_BEGINNING = -2
    confluent_stub.OFFSET_END = -1
    confluent_stub.Producer = DummyProducer
    confluent_stub.Consumer = DummyConsumer

    admin_stub = types.ModuleType("confluent_kafka.admin")
    admin_stub.__spec__ = importlib.machinery.ModuleSpec(
        "confluent_kafka.admin", loader=None, is_package=True
    )
    admin_stub.__path__ = []

    class DummyAdminClient:
        def __init__(self, *_args, **_kwargs):
            pass

        def list_topics(self, timeout=None):  # pragma: no cover - stub
            return None

    class DummyClusterMetadata:
        pass

    admin_stub.AdminClient = DummyAdminClient
    admin_stub.ClusterMetadata = DummyClusterMetadata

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

    confluent_stub.admin = admin_stub
    confluent_stub.schema_registry = schema_registry_stub

    sys.modules["confluent_kafka"] = confluent_stub
    sys.modules["confluent_kafka.admin"] = admin_stub
    sys.modules["confluent_kafka.schema_registry"] = schema_registry_stub
    sys.modules["confluent_kafka.schema_registry.error"] = error_stub


def _bundle_static_assets() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    bundler = repo_root / "build" / "js_bundle.py"
    if not bundler.exists():
        return

    subprocess.run([sys.executable, str(bundler)], check=True)


def pytest_configure(config):  # type: ignore[override]
    _prime_kafka_defaults()
    _ensure_confluent_stub()
    _bundle_static_assets()
