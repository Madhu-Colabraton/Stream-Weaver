import json
from typing import Any

import pytest

from stream_weaver.apps.kafka_consumer import (
    SubscriptionState,
    TopicPartition,
    _InMemoryKafkaConsumer,
    _find_next_message,
    _record_subscription_progress,
    _resolve_requested_partitions,
)


def _create_subscription(**kwargs: Any) -> SubscriptionState:
    defaults = dict(
        subscription_id="sub-test",
        topic="customers",
        subject="customers-value",
        partition=0,
        key=None,
        version=1,
        kind="avro",
        fields=[],
        flattened_schema={},
        ast=None,
        metadata={},
        offset_mode="latest",
        auto_commit=False,
        consumer=None,
        resume_offsets={},
    )
    defaults.update(kwargs)
    return SubscriptionState(**defaults)


@pytest.fixture(autouse=True)
def reset_transport():
    from stream_weaver.apps.transports import TRANSPORT

    TRANSPORT.drain()
    yield
    TRANSPORT.drain()


def test_record_subscription_progress_tracks_offsets() -> None:
    subscription = _create_subscription()
    message_entry = {"offset": 12, "partition": 0}

    _record_subscription_progress(subscription, message_entry)

    assert subscription.last_message_id == 12
    assert subscription.resume_offsets[0] == 13


def test_resolve_requested_partitions_defaults_to_all() -> None:
    partitions = _resolve_requested_partitions("customers", None, {"customers": 3})
    assert partitions == [0, 1, 2]

    partitions = _resolve_requested_partitions("customers", 1, {"customers": 3})
    assert partitions == [1]

    partitions = _resolve_requested_partitions("customers", None, {})
    assert partitions == [0]
