"""Tests for Kafka consumer assignment helpers."""

from __future__ import annotations

from stream_weaver.apps.kafka_consumer import (
    TopicPartition,
    _prime_consumer_assignment,
)


class _MessageStub:
    def __init__(self, *, topic: str, partition: int, offset: int) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset

    @staticmethod
    def error():  # pragma: no cover - compat shim
        return None

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset


class _ConsumerStub:
    def __init__(self) -> None:
        self._polled = False
        self.seeks: list[tuple[str, int, int]] = []

    def poll(self, timeout=None):  # pragma: no cover - signature compatibility
        if not self._polled:
            self._polled = True
            return _MessageStub(topic="demo", partition=3, offset=42)
        return None

    def seek(self, topic_partition):  # pragma: no cover - signature compatibility
        self.seeks.append(
            (topic_partition.topic, topic_partition.partition, topic_partition.offset)
        )

    def assignment(
        self,
    ) -> list[TopicPartition]:  # pragma: no cover - signature compatibility
        if self._polled:
            return [TopicPartition("demo", 3)]
        return []


def test_prime_consumer_assignment_rewinds_polled_message():
    consumer = _ConsumerStub()

    _prime_consumer_assignment(consumer, [TopicPartition("demo", 3)])

    assert consumer.seeks == [("demo", 3, 42)]
