"""Landing page listing all Stream-Weaver applications."""

from __future__ import annotations

from flask import Blueprint, current_app, render_template, url_for

landing = Blueprint("landing", __name__)


APP_CARDS = [
    {
        "code": "A",
        "name": "Stream-Weaver Schema-Studio",
        "description": "Upload or link to a schema, inspect the normalized AST, and export validated data.",
        "endpoint": "schema_studio.schema_studio_home",
        "cta": "Open Schema-Studio",
    },
    {
        "code": "B",
        "name": "Stream-Weaver Kafka-Schema-Registry-Viewer",
        "description": "Pull schemas from a registry-like source and explore the rendered AST without uploads.",
        "endpoint": "kafka_registry_schema_viewer.index",
        "cta": "Open Schema Registry Viewer",
    },
    {
        "code": "C",
        "name": "Stream-Weaver Kafka-Producer",
        "description": "Validate outgoing producer payloads with the shared pipeline before queueing them to the transport.",
        "endpoint": "kafka_producer.index",
        "cta": "Open Kafka Producer",
    },
    {
        "code": "D",
        "name": "Stream-Weaver Kafka-Consumer",
        "description": "Validate incoming records, reuse the renderer for observability, and forward the payload via the producer delivery stage.",
        "endpoint": "kafka_consumer.index",
        "cta": "Open Kafka Consumer",
    },
]


@landing.get("/")
def home():
    available = current_app.view_functions
    apps = []
    for card in APP_CARDS:
        if card["endpoint"] not in available:
            continue
        apps.append(
            {
                "code": card["code"],
                "name": card["name"],
                "description": card["description"],
                "href": url_for(card["endpoint"]),
                "cta": card["cta"],
            }
        )
    return render_template("index.html", apps=apps)


__all__ = ["landing"]
