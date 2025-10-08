"""Application blueprints for Stream-Weaver."""

from .landing import landing
from .schema_studio import schema_studio
from .kafka_registry_schema_viewer import kafka_registry_schema_viewer
from .kafka_producer import kafka_producer
from .kafka_consumer import kafka_consumer

__all__ = [
    "landing",
    "schema_studio",
    "kafka_registry_schema_viewer",
    "kafka_producer",
    "kafka_consumer",
]
