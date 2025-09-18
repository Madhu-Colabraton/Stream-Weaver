"""Sample schemas that simulate a schema registry."""
from __future__ import annotations

import json
from typing import Dict


CUSTOMER_AVRO_SCHEMA = {
    "type": "record",
    "name": "Customer",
    "namespace": "stream_weaver.sample",
    "fields": [
        {"name": "customer_id", "type": "string"},
        {"name": "email", "type": "string"},
        {"name": "is_premium", "type": ["null", "boolean"], "default": None},
    ],
}

ORDER_JSON_SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "Order",
    "type": "object",
    "properties": {
        "order_id": {"type": "string"},
        "amount": {"type": "number", "minimum": 0},
        "currency": {"type": "string", "enum": ["USD", "EUR", "GBP"]},
    },
    "required": ["order_id", "amount", "currency"],
}

REGISTRY_SCHEMAS: Dict[str, str] = {
    "stream-weaver.customer-value": json.dumps(CUSTOMER_AVRO_SCHEMA),
    "stream-weaver.order-json": json.dumps(ORDER_JSON_SCHEMA),
}
