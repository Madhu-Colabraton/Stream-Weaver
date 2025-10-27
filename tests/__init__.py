"""Test package initialisation for Stream-Weaver."""

from __future__ import annotations

import sys
import types
from typing import Any, Dict, Iterable, List


def _create_confluent_stub() -> None:
    module = types.ModuleType("confluent_kafka")

    class KafkaError(Exception):
        _TIMED_OUT = object()

        def __init__(self, code: Any | None = None) -> None:
            super().__init__(code)
            self._code = code

        def code(self) -> Any | None:
            return self._code

    class KafkaException(Exception):
        pass

    class TopicPartition:
        def __init__(self, topic: str, partition: int, offset: int | None = 0) -> None:
            self.topic = topic
            self.partition = partition
            self.offset = 0 if offset is None else offset

        def __iter__(self):  # pragma: no cover - compatibility shim
            yield from (self.topic, self.partition, self.offset)

    class Consumer:
        def __init__(self, config: Dict[str, Any]) -> None:
            self.config = dict(config)
            self._assignment: List[TopicPartition] = []
            self.closed = False

        def assign(self, partitions: Iterable[TopicPartition]) -> None:
            self._assignment = list(partitions)

        def assignment(self) -> List[TopicPartition]:
            return list(self._assignment)

        def poll(self, timeout: float | None = None) -> Any:
            return None

        def committed(
            self, partitions: Iterable[TopicPartition], timeout: float | None = None
        ) -> List[TopicPartition]:
            return []

        def seek(self, partition: TopicPartition) -> None:
            return None

        def commit(self, *args: Any, **kwargs: Any) -> None:
            return None

        def close(self) -> None:
            self.closed = True

    class Producer:
        def __init__(self, config: Dict[str, Any]) -> None:
            self.config = dict(config)

        def produce(self, *args: Any, **kwargs: Any) -> None:
            return None

        def flush(self, *args: Any, **kwargs: Any) -> None:
            return None

    module.KafkaError = KafkaError
    module.KafkaException = KafkaException
    module.TopicPartition = TopicPartition
    module.Consumer = Consumer
    module.Producer = Producer
    module.OFFSET_BEGINNING = -2
    module.OFFSET_END = -1

    admin_module = types.ModuleType("confluent_kafka.admin")

    class ClusterMetadata:
        def __init__(self) -> None:
            self.topics: Dict[str, Any] = {}

    class AdminClient:
        def __init__(self, config: Dict[str, Any]) -> None:
            self.config = dict(config)

        def list_topics(self, timeout: float | None = None) -> ClusterMetadata:
            return ClusterMetadata()

    admin_module.AdminClient = AdminClient
    admin_module.ClusterMetadata = ClusterMetadata

    schema_module = types.ModuleType("confluent_kafka.schema_registry")

    class SchemaRegistryClient:
        def __init__(self, config: Dict[str, Any]) -> None:
            self.config = dict(config)

        def get_subjects(self) -> list[str]:  # pragma: no cover - compatibility shim
            return []

    schema_module.SchemaRegistryClient = SchemaRegistryClient

    module.admin = admin_module
    module.schema_registry = schema_module

    sys.modules["confluent_kafka"] = module
    sys.modules["confluent_kafka.admin"] = admin_module
    sys.modules["confluent_kafka.schema_registry"] = schema_module


if "confluent_kafka" not in sys.modules:
    _create_confluent_stub()

from stream_weaver.core import sw_server_core as _sw_server_core

_sw_server_core._KAFKA_CLIENT_PROPERTIES = {
    "bootstrap.servers": "stub:9092",
    "group.id": "stream-weaver-shared",
}
