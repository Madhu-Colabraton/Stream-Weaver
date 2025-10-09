"""Application blueprints for Stream-Weaver."""

__all__ = [
    "landing",
    "schema_studio",
    "kafka_registry_schema_viewer",
    "kafka_producer",
    "kafka_consumer",
]


def __getattr__(name):
    if name == "landing":
        from .landing import landing as blueprint

        return blueprint
    if name == "schema_studio":
        from .schema_studio import schema_studio as blueprint

        return blueprint
    if name == "kafka_registry_schema_viewer":
        from .kafka_registry_schema_viewer import (
            kafka_registry_schema_viewer as blueprint,
        )

        return blueprint
    if name == "kafka_producer":
        from .kafka_producer import kafka_producer as blueprint

        return blueprint
    if name == "kafka_consumer":
        from .kafka_consumer import kafka_consumer as blueprint

        return blueprint
    raise AttributeError(name)
