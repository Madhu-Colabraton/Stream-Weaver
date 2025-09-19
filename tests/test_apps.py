import json
import pathlib
import sys
from io import BytesIO

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stream_weaver import create_app
from stream_weaver.apps.registry import REGISTRY_SCHEMAS
from stream_weaver.apps.transports import TRANSPORT


@pytest.fixture
def client():
    app = create_app()
    app.config.update(TESTING=True)
    with app.test_client() as client:
        yield client


@pytest.fixture(autouse=True)
def clear_transport():
    TRANSPORT.drain()
    yield
    TRANSPORT.drain()


def test_homepage_lists_all_apps(client):
    response = client.get("/")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "Stream-Weaver Schema-Studio" in html
    assert 'href="/schema-studio' in html
    assert "/kafka-registry-schema-viewer/" in html
    assert "/kafka-producer/" in html
    assert "/kafka-consumer/" in html


def test_schema_studio_page_served_from_new_route(client):
    response = client.get("/schema-studio/")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "Load Schema" in html
    assert "Regenerate" in html


def test_schema_studio_load_and_export(client):
    schema = json.dumps(
        {
            "title": "Customer Profile",
            "type": "object",
            "properties": {
                "name": {"type": "string"},
                "age": {"type": "integer", "minimum": 0},
            },
            "required": ["name"],
        }
    )

    data = {
        "file": (BytesIO(schema.encode("utf-8")), "schema.json"),
    }

    load_response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert load_response.status_code == 200
    payload = load_response.get_json()
    assert payload["kind"] == "json"
    assert payload["metadata"]["name"] == "Customer Profile"

    export_response = client.post(
        "/api/export",
        json={
            "kind": payload["kind"],
            "flattened_schema": payload["flattened_schema"],
            "instance": {"name": "Ada", "age": "33"},
        },
    )
    assert export_response.status_code == 200
    assert export_response.mimetype == "application/json"


def test_schema_studio_load_uses_filename_when_title_missing(client):
    schema = json.dumps(
        {
            "type": "object",
            "properties": {
                "id": {"type": "string"},
            },
        }
    )

    data = {
        "file": (BytesIO(schema.encode("utf-8")), "fallback.avsc"),
    }

    load_response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert load_response.status_code == 200
    payload = load_response.get_json()
    assert payload["metadata"]["name"] == "fallback.avsc"


def test_registry_viewer_load(client):
    subject = "stream-weaver.customer-value"
    assert subject in REGISTRY_SCHEMAS

    response = client.post(
        "/kafka-registry-schema-viewer/api/load",
        json={"subject": subject},
    )
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["kind"] == "avro"
    assert payload["metadata"]["subject"] == subject


def test_producer_send_validates_and_enqueues(client):
    subject = "stream-weaver.customer-value"
    response = client.post(
        "/kafka-producer/api/send",
        json={
            "subject": subject,
            "instance": {
                "customer_id": "c-1",
                "email": "ada@example.com",
                "is_premium": "true",
            },
        },
    )
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["status"] == "queued"
    assert payload["ack"]["stored"] == 1


def test_consumer_validates_and_reuses_delivery(client):
    subject = "stream-weaver.customer-value"
    response = client.post(
        "/kafka-consumer/api/consume",
        json={
            "subject": subject,
            "instance": {
                "customer_id": "c-99",
                "email": "grace@example.com",
                "is_premium": None,
            },
        },
    )
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["kind"] == "avro"
    assert payload["transport_ack"]["stored"] >= 1
