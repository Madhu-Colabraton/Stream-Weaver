import builtins
import importlib.util
import logging
import sys
import types
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional

import pytest

MODULE_NAME = "stream_weaver.apps.transports"
BASE_DIR = Path(__file__).resolve().parents[1]
MODULE_PATH = BASE_DIR / "stream_weaver" / "apps" / "transports.py"

if "stream_weaver" not in sys.modules:
    stream_weaver_pkg = types.ModuleType("stream_weaver")
    # type: ignore[attr-defined]
    stream_weaver_pkg.__path__ = [str(BASE_DIR / "stream_weaver")]
    sys.modules["stream_weaver"] = stream_weaver_pkg

if "stream_weaver.apps" not in sys.modules:
    apps_pkg = types.ModuleType("stream_weaver.apps")
    # type: ignore[attr-defined]
    apps_pkg.__path__ = [str(BASE_DIR / "stream_weaver" / "apps")]
    sys.modules["stream_weaver.apps"] = apps_pkg

spec = importlib.util.spec_from_file_location(MODULE_NAME, MODULE_PATH)
if spec is None or spec.loader is None:  # pragma: no cover - defensive guard
    raise ImportError(
        f"Unable to load module spec for {MODULE_NAME} from {MODULE_PATH}"
    )

transports = importlib.util.module_from_spec(spec)
sys.modules[MODULE_NAME] = transports
spec.loader.exec_module(transports)
# type: ignore[attr-defined]
sys.modules["stream_weaver.apps"].transports = transports
# type: ignore[attr-defined]
sys.modules["stream_weaver"].apps = sys.modules["stream_weaver.apps"]

KafkaTransport = transports.KafkaTransport


@pytest.mark.parametrize(
    ("subject", "expected_topic", "expected_label"),
    [
        ("key.orders-key", "orders", "topic-name"),
        ("Key.orders-key", "orders", "topic-name"),
        ("KEY.orders-key", "orders", "topic-name"),
        ("orders-value", "orders", "topic-name"),
        ("value.orders-value", "orders", "topic-name"),
        (
            "partyref.partymaster.v1-value-value",
            "partyref.partymaster.v1-value",
            "topic-name",
        ),
        ("pho-com.sub.tropic-value", "pho-com.sub.tropic", "topic-name"),
        ("payments-com.example.Payment", "payments", "topic-record-name"),
        (
            "  payments-com.example.Payment-key  ",
            "Payment-key",
            "record-name",
        ),
    ],
)
def test_infer_topic_candidates_variants(
    subject: str, expected_topic: str, expected_label: str
) -> None:
    transport = KafkaTransport(env={})
    candidates = transport.infer_topic_candidates(subject)
    assert candidates
    topic, label = candidates[0]
    assert topic == expected_topic
    assert label == expected_label


def test_infer_topic_candidates_edge_cases() -> None:
    transport = KafkaTransport(env={})

    assert transport.infer_topic_candidates(None) == []
    assert transport.infer_topic_candidates("   ") == []

    candidates = transport.infer_topic_candidates(" value.events ")
    assert candidates == []

    role = KafkaTransport._detect_role_from_prefix("value.events")
    assert role == "value"
    stripped, resolved_role = transport._strip_role_prefix("value.events", role)
    assert stripped == "events"
    assert resolved_role == "value"


@pytest.mark.parametrize(
    ("subject", "expected_topic"),
    [
        ("key.orders-key", "orders"),
        ("Key.orders-key", "orders"),
        ("orders-value", "orders"),
        ("payments-com.example.Payment", "payments"),
        (
            "partyref.partymaster.v1-value-value",
            "partyref.partymaster.v1-value",
        ),
        ("pho-com.sub.tropic-value", "pho-com.sub.tropic"),
    ],
)
def test_resolve_topic_infers_when_no_explicit_override(
    subject: str, expected_topic: str, caplog: pytest.LogCaptureFixture
) -> None:
    env_key = (
        "STREAM_WEAVER_KAFKA_TOPIC_"
        f"{KafkaTransport._normalise_subject_for_env(subject)}"
    )
    env = {
        env_key: "env-topic",
        "STREAM_WEAVER_KAFKA_TOPIC": "env-default",
        "STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-",
    }
    client_properties = {
        f"streamweaver.producer.topic.{subject}": "props-topic",
        "streamweaver.producer.topic": "props-default",
        "streamweaver.producer.topic_prefix": "props-prefix-",
    }
    transport = KafkaTransport(env=env)

    caplog.set_level(logging.WARNING)
    caplog.clear()

    result = transport._resolve_topic(None, subject, client_properties)

    assert result == expected_topic
    assert not caplog.records


def test_resolve_topic_respects_explicit_override(
    caplog: pytest.LogCaptureFixture,
) -> None:
    subject = "key.orders-key"
    env = {
        "STREAM_WEAVER_KAFKA_TOPIC_KEY_ORDERS_KEY": "env-topic",
        "STREAM_WEAVER_KAFKA_TOPIC": "env-default",
    }
    client_properties = {
        "streamweaver.producer.topic": "props-default",
        "streamweaver.producer.topic_prefix": "props-prefix-",
    }
    transport = KafkaTransport(env=env)

    caplog.set_level(logging.WARNING)
    caplog.clear()

    result = transport._resolve_topic("manual-topic", subject, client_properties)

    assert result == "manual-topic"
    assert not caplog.records


def test_resolve_topic_configuration_precedence(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING)

    subject = "Key.unconfigured"
    explicit = "manual-topic"
    normalised_subject = KafkaTransport._normalise_subject_for_topic(subject)

    env_with_subject = {
        "STREAM_WEAVER_KAFKA_TOPIC_KEY_UNCONFIGURED": "env-subject",
        "STREAM_WEAVER_KAFKA_TOPIC": "env-default",
        "STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-",
    }
    properties_with_defaults = {
        "streamweaver.producer.topic": "props-default",
        "streamweaver.producer.topic_prefix": "props-prefix-",
    }
    properties_prefix_only = {
        "streamweaver.producer.topic_prefix": "props-prefix-",
    }

    transport_with_subject = KafkaTransport(env=env_with_subject)
    caplog.clear()
    assert (
        transport_with_subject._resolve_topic(
            explicit, subject, properties_with_defaults
        )
        == explicit
    )
    assert not caplog.records

    caplog.clear()
    assert (
        transport_with_subject._resolve_topic(None, subject, properties_with_defaults)
        == "env-subject"
    )
    assert not caplog.records

    env_without_subject = {
        "STREAM_WEAVER_KAFKA_TOPIC": "env-default",
        "STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-",
    }
    transport_env_default = KafkaTransport(env=env_without_subject)

    properties_with_subject = dict(properties_with_defaults)
    properties_with_subject[f"streamweaver.producer.topic.{subject}"] = "props-subject"

    caplog.clear()
    assert (
        transport_env_default._resolve_topic(explicit, subject, properties_with_subject)
        == explicit
    )
    assert not caplog.records

    caplog.clear()
    assert (
        transport_env_default._resolve_topic(None, subject, properties_with_subject)
        == "props-subject"
    )
    assert not caplog.records

    properties_topic_only = {"topic": "legacy-topic"}
    caplog.clear()
    assert (
        transport_env_default._resolve_topic(explicit, subject, properties_topic_only)
        == explicit
    )
    assert not caplog.records

    caplog.clear()
    assert (
        transport_env_default._resolve_topic(None, subject, properties_with_defaults)
        == "props-default"
    )
    assert not caplog.records

    caplog.clear()
    assert (
        transport_env_default._resolve_topic(None, subject, properties_prefix_only)
        == "env-default"
    )
    assert not caplog.records

    env_prefix_only = {"STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-"}
    transport_env_prefix = KafkaTransport(env=env_prefix_only)

    caplog.clear()
    assert (
        transport_env_prefix._resolve_topic(explicit, subject, properties_prefix_only)
        == explicit
    )
    assert not caplog.records

    caplog.clear()
    assert (
        transport_env_prefix._resolve_topic(None, subject, properties_prefix_only)
        == f"props-prefix-{normalised_subject}"
    )
    assert not caplog.records

    caplog.clear()
    assert (
        transport_env_prefix._resolve_topic(None, subject, {})
        == f"env-prefix-{normalised_subject}"
    )
    assert not caplog.records

    transport_manual = KafkaTransport(env={})
    caplog.clear()
    assert transport_manual._resolve_topic(explicit, subject, {}) == explicit
    assert not caplog.records


def test_kafka_transport_skips_without_bootstrap(
    caplog: pytest.LogCaptureFixture,
) -> None:
    transport = KafkaTransport(env={})
    caplog.set_level(logging.WARNING)
    caplog.clear()

    ack = transport.send(
        {"headers": {}},
        client_properties={},
        subject="orders",
        session_id="sess-2",
    )

    assert ack is not None
    assert ack["status"] == "skipped"
    assert "bootstrap" in ack["reason"].lower()
    assert not caplog.records


def test_kafka_transport_send_uses_subject_specific_topic(
    caplog: pytest.LogCaptureFixture,
) -> None:
    produced_messages: List[Dict[str, Any]] = []
    captured_configs: List[Dict[str, Any]] = []

    class StubMetadata:
        def __init__(self, topic: str, partition: int, offset: int) -> None:
            self._topic = topic
            self._partition = partition
            self._offset = offset

        def topic(self) -> str:
            return self._topic

        def partition(self) -> int:
            return self._partition

        def offset(self) -> int:
            return self._offset

        @staticmethod
        def timestamp() -> int:
            return 1_650_000_000

    class StubFuture:
        def __init__(self, topic: str, partition: int, offset: int) -> None:
            self._metadata = StubMetadata(topic, partition, offset)

        def get(self, timeout: float | None = None) -> StubMetadata:
            _ = timeout
            return self._metadata

    class RecordingProducer:
        @staticmethod
        def send(topic: str, **kwargs: Any) -> StubFuture:
            produced_messages.append({"topic": topic, **kwargs})
            partition = kwargs.get("partition")
            partition_value = 0 if partition is None else int(partition)
            return StubFuture(topic, partition_value, len(produced_messages))

    def factory(config: Dict[str, Any]) -> RecordingProducer:
        captured_configs.append(dict(config))
        return RecordingProducer()

    caplog.set_level(logging.WARNING)

    subject = "streamweaver.order_json"
    explicit = "manual-topic"

    transport = KafkaTransport(
        env={"STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "dev-"},
        producer_factory=factory,
    )

    record: Dict[str, Any] = {"headers": {"kafka": {}}}
    client_properties = {
        "bootstrap.servers": "kafka:19092",
        f"streamweaver.producer.topic.{subject}": "orders-topic",
        "streamweaver.producer.topic_prefix": "props-prefix-",
    }

    caplog.clear()
    ack_inferred = transport.send(
        record,
        client_properties=client_properties,
        subject=subject,
        session_id="sess-1",
    )

    assert ack_inferred is not None
    assert ack_inferred["status"] == "delivered", ack_inferred
    assert ack_inferred["topic"] == "orders-topic"
    assert ack_inferred["session"] == "sess-1"
    assert produced_messages

    produced_auto = produced_messages[0]
    assert produced_auto["topic"] == "orders-topic"
    assert isinstance(produced_auto["value"], bytes)

    produced_messages.clear()

    caplog.clear()
    ack_manual = transport.send(
        record,
        client_properties=client_properties,
        topic=explicit,
        subject=subject,
        session_id="sess-1",
    )

    assert ack_manual is not None
    assert ack_manual["status"] == "delivered", ack_manual
    assert ack_manual["topic"] == explicit
    assert ack_manual["session"] == "sess-1"
    assert produced_messages

    produced_manual = produced_messages[0]
    assert produced_manual["topic"] == explicit
    assert isinstance(produced_manual["value"], bytes)

    assert captured_configs
    config = captured_configs[0]
    assert config["bootstrap.servers"] == "kafka:19092"

    assert not caplog.records


def test_kafka_python_syntax_error_is_handled(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    transport = KafkaTransport(env={})
    transport._producer_factory = None
    caplog.set_level(logging.INFO)

    real_import = builtins.__import__

    def fake_import(name, globals=None, locals=None, fromlist=(), level=0):
        if name == "kafka":
            raise SyntaxError("invalid syntax")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", fake_import)

    caplog.clear()
    factory = transport._load_default_factory()

    assert factory is None
    assert (
        transport._load_error
        == "Kafka python backend could not be loaded. Install confluent-kafka "
        "or a kafka-python distribution compatible with this Python version."
    )
    assert any(
        "Kafka transport disabled: no producer backend available" in record.getMessage()
        for record in caplog.records
    )


def test_kafka_transport_performs_startup_check(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    attempts: list[str] = []
    real_import = builtins.__import__

    def fake_import(name, globals=None, locals=None, fromlist=(), level=0):
        if name == "confluent_kafka":
            attempts.append(name)
            raise ImportError("missing confluent_kafka")
        if name == "kafka":
            attempts.append(name)
            raise SyntaxError("invalid syntax")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    caplog.set_level(logging.INFO)
    caplog.clear()

    transport = KafkaTransport(env={})

    assert "kafka" in attempts, "expected startup check to attempt kafka import"
    assert transport._load_error == transports._KAFKA_PYTHON_UNAVAILABLE_MESSAGE
    assert any(
        "Kafka transport disabled: no producer backend available" in record.getMessage()
        for record in caplog.records
    )


def test_fetch_topic_partitions_handles_client_property_errors(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    transport = KafkaTransport(env={})
    transport._load_error = None

    def bad_config(self, client_properties):
        raise ValueError("missing bootstrap")

    monkeypatch.setattr(
        KafkaTransport,
        "_build_producer_config",
        bad_config,
        raising=False,
    )

    caplog.set_level(logging.INFO)
    caplog.clear()

    result = transport.fetch_topic_partitions(["orders"], client_properties={})

    assert result == {}
    assert transport._load_error
    assert transport._load_error.startswith("Invalid Kafka client configuration")
    assert any(
        "invalid client properties" in record.getMessage().lower()
        for record in caplog.records
    )


def test_fetch_topic_partitions_uses_admin_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = KafkaTransport(env={})
    transport._load_error = None

    def fake_build_config(self, client_properties):
        return {"bootstrap.servers": "localhost:9092"}

    class DummyProducer:
        pass

    def fake_get_producer(self, config):
        return DummyProducer()

    admin_calls: List[Optional[Iterable[str]]] = []

    def fake_fetch_with_admin(self, config, topics=None):
        admin_calls.append(topics)
        if topics is None:
            return {}
        return {topic: 7 for topic in topics}

    monkeypatch.setattr(
        KafkaTransport,
        "_build_producer_config",
        fake_build_config,
        raising=False,
    )
    monkeypatch.setattr(
        KafkaTransport,
        "_get_producer",
        fake_get_producer,
        raising=False,
    )
    monkeypatch.setattr(
        KafkaTransport,
        "_fetch_partitions_with_admin_client",
        fake_fetch_with_admin,
        raising=False,
    )

    result = transport.fetch_topic_partitions(["orders"], client_properties={})

    assert result == {"orders": 7}
    assert admin_calls and admin_calls[-1] == ["orders"]


def test_fetch_topic_partitions_enumerates_all_topics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = KafkaTransport(env={})
    transport._load_error = None

    def fake_build_config(self, client_properties):
        return {"bootstrap.servers": "localhost:9092"}

    class DummyProducer:
        pass

    def fake_get_producer(self, config):
        return DummyProducer()

    def fake_fetch_with_admin(self, config, topics):
        assert topics is None or list(topics) == []
        return {"alpha": 2, "beta": 1}

    monkeypatch.setattr(
        KafkaTransport,
        "_build_producer_config",
        fake_build_config,
        raising=False,
    )
    monkeypatch.setattr(
        KafkaTransport,
        "_get_producer",
        fake_get_producer,
        raising=False,
    )
    monkeypatch.setattr(
        KafkaTransport,
        "_fetch_partitions_with_admin_client",
        fake_fetch_with_admin,
        raising=False,
    )

    result = transport.fetch_topic_partitions(None, client_properties={})

    assert result == {"alpha": 2, "beta": 1}


def test_admin_client_prefers_describe_topics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = KafkaTransport(env={})

    class StubAdminClient:
        def __init__(self) -> None:
            self.describe_calls: List[Any] = []
            self.list_calls: List[Any] = []

        def describe_topics(self, *args: Any, **kwargs: Any) -> Mapping[str, Any]:
            self.describe_calls.append((args, kwargs))
            topics: Iterable[str]
            if args:
                topics = args[0]
            else:
                topics = kwargs.get("topics", [])
            if not topics:
                topics = ["alpha"]
            return {
                topic: {"partitions": [object(), object()]}
                for topic in topics
            }

        def list_topics(self, *args: Any, **kwargs: Any) -> Mapping[str, Any]:
            self.list_calls.append((args, kwargs))
            topic = kwargs.get("topic")
            if topic:
                return {"topics": {topic: {"partitions": [object()]}}}
            return {"topics": {"alpha": {"partitions": [object()]}}}

    admin_client = StubAdminClient()

    monkeypatch.setattr(
        KafkaTransport,
        "_get_admin_client",
        lambda self, config: admin_client,
        raising=False,
    )

    result = transport._fetch_partitions_with_admin_client(
        {"bootstrap.servers": "localhost:9092"}, ["orders"]
    )

    assert result == {"orders": 2}
    assert admin_client.describe_calls
    assert not admin_client.list_calls


def test_admin_client_describe_topics_without_explicit_topics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = KafkaTransport(env={})

    class StubAdminClient:
        def __init__(self) -> None:
            self.describe_calls: List[Any] = []

        def describe_topics(self, *args: Any, **kwargs: Any) -> Mapping[str, Any]:
            self.describe_calls.append((args, kwargs))
            return {
                "alpha": {"partitions": [object()]},
                "beta": {"partitions": [object(), object()]},
            }

    admin_client = StubAdminClient()

    monkeypatch.setattr(
        KafkaTransport,
        "_get_admin_client",
        lambda self, config: admin_client,
        raising=False,
    )

    result = transport._fetch_partitions_with_admin_client(
        {"bootstrap.servers": "localhost:9092"}
    )

    assert result == {"alpha": 1, "beta": 2}
    assert admin_client.describe_calls == [
        ((), {"request_timeout": transport._delivery_timeout})
    ]


def test_admin_client_describe_topics_future_results(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = KafkaTransport(env={}, delivery_timeout=1.25)

    class StubFuture:
        def __init__(self, value: Any) -> None:
            self.value = value
            self.calls: List[Any] = []

        def result(self, timeout: Optional[float] = None) -> Any:
            self.calls.append(timeout)
            return self.value

    future = StubFuture({"partitions": [object(), object(), object()]})

    class StubAdminClient:
        def __init__(self) -> None:
            self.describe_calls: List[Any] = []

        def describe_topics(self, topics: Iterable[str], **_: Any) -> Mapping[str, Any]:
            self.describe_calls.append(topics)
            return {"orders": future}

    admin_client = StubAdminClient()

    monkeypatch.setattr(
        KafkaTransport,
        "_get_admin_client",
        lambda self, config: admin_client,
        raising=False,
    )

    result = transport._fetch_partitions_with_admin_client(
        {"bootstrap.servers": "localhost:9092"}, ["orders"]
    )

    assert result == {"orders": 3}
    assert admin_client.describe_calls == [["orders"]]
    assert future.calls == [pytest.approx(1.25)]


def test_admin_client_describe_topics_future_topic_entries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = KafkaTransport(env={}, delivery_timeout=2.0)

    class StubFuture:
        def __init__(self, name: str, partitions: int) -> None:
            self._name = name
            self._partitions = partitions
            self.calls: List[Any] = []

        def result(self, timeout: Optional[float] = None) -> Any:
            self.calls.append(timeout)
            return {
                "name": self._name,
                "partitions": [object() for _ in range(self._partitions)],
            }

    class StubMetadata:
        def __init__(self, futures: Iterable[StubFuture]) -> None:
            self._futures = list(futures)

        def topics(self) -> Iterable[StubFuture]:
            return list(self._futures)

    futures = [StubFuture("orders", 4), StubFuture("payments", 2)]

    class StubAdminClient:
        def __init__(self) -> None:
            self.calls: List[Any] = []

        def describe_topics(self, topics: Iterable[str], **_: Any) -> Any:
            self.calls.append(topics)
            return StubMetadata(futures)

    admin_client = StubAdminClient()

    monkeypatch.setattr(
        KafkaTransport,
        "_get_admin_client",
        lambda self, config: admin_client,
        raising=False,
    )

    result = transport._fetch_partitions_with_admin_client(
        {"bootstrap.servers": "localhost:9092"}, ["orders", "payments"]
    )

    assert result == {"orders": 4, "payments": 2}
    assert admin_client.calls == [["orders", "payments"]]
    assert futures[0].calls == [pytest.approx(2.0)]
    assert futures[1].calls == [pytest.approx(2.0)]


def test_admin_client_list_topics_when_describe_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = KafkaTransport(env={})

    class StubAdminClient:
        def __init__(self) -> None:
            self.list_calls: List[Any] = []

        def list_topics(self, *args: Any, **kwargs: Any) -> Mapping[str, Any]:
            self.list_calls.append((args, kwargs))
            topic = kwargs.get("topic")
            partitions = [object(), object(), object()]
            if topic:
                return {"topics": {topic: {"partitions": partitions}}}
            return {"topics": {"orders": {"partitions": partitions}}}

    admin_client = StubAdminClient()

    monkeypatch.setattr(
        KafkaTransport,
        "_get_admin_client",
        lambda self, config: admin_client,
        raising=False,
    )

    result = transport._fetch_partitions_with_admin_client(
        {"bootstrap.servers": "localhost:9092"}, ["orders"]
    )

    assert result == {"orders": 3}
    assert admin_client.list_calls


def test_admin_client_list_topics_when_describe_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = KafkaTransport(env={})

    class StubAdminClient:
        def __init__(self) -> None:
            self.describe_calls: List[Any] = []
            self.list_calls: List[Any] = []

        def describe_topics(self, *args: Any, **kwargs: Any) -> Mapping[str, Any]:
            self.describe_calls.append((args, kwargs))
            raise RuntimeError("boom")

        def list_topics(self, *args: Any, **kwargs: Any) -> Mapping[str, Any]:
            self.list_calls.append((args, kwargs))
            topic = kwargs.get("topic")
            if topic:
                return {"topics": {topic: {"partitions": [object(), object()]}}}
            return {"topics": {"orders": {"partitions": [object(), object()]}}}

    admin_client = StubAdminClient()

    monkeypatch.setattr(
        KafkaTransport,
        "_get_admin_client",
        lambda self, config: admin_client,
        raising=False,
    )

    result = transport._fetch_partitions_with_admin_client(
        {"bootstrap.servers": "localhost:9092"}, ["orders"]
    )

    assert result == {"orders": 2}
    assert admin_client.describe_calls
    assert admin_client.list_calls


def test_send_reports_client_property_errors(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    transport = KafkaTransport(env={})
    transport._load_error = None

    def bad_config(self, client_properties):
        raise KeyError("bootstrap.servers")

    monkeypatch.setattr(
        KafkaTransport,
        "_build_producer_config",
        bad_config,
        raising=False,
    )

    caplog.set_level(logging.INFO)
    caplog.clear()

    ack = transport.send(
        {},
        subject="orders-value",
        session_id="session-1",
        client_properties={},
    )

    assert ack["status"] == "skipped"
    assert ack["reason"].startswith("Invalid Kafka client configuration")
    assert ack["session"] == "session-1"
    assert ack["topic"] == "orders"
    assert transport._load_error == ack["reason"]
    assert any(
        "invalid client properties" in record.getMessage().lower()
        for record in caplog.records
    )
