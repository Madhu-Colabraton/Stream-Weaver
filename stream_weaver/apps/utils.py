"""HTTP helpers shared by app blueprints."""
from __future__ import annotations

from io import BytesIO

from flask import Response, current_app, send_file

from stream_weaver.core import DeliveryResult


def send_delivery(delivery: DeliveryResult) -> Response:
    if delivery.inline or not delivery.filename:
        response = current_app.response_class(delivery.payload, mimetype=delivery.mimetype)
    else:
        buffer = BytesIO(delivery.payload)
        response = send_file(
            buffer,
            mimetype=delivery.mimetype,
            as_attachment=True,
            download_name=delivery.filename,
        )
    for header, value in delivery.headers.items():
        response.headers[header] = value
    return response
