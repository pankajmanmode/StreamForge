"""Transform raw StreamForge events into normalized records."""

import json
from datetime import datetime
from decimal import Decimal
from typing import Any

from streamforge.schemas.events import Event


def transform_raw_event(
    raw_event_id: int,
    raw_payload: str,
) -> dict[str, Any]:
    """Validate and flatten a raw event into an analytics-ready record."""

    try:
        record = json.loads(raw_payload)
    except json.JSONDecodeError as exc:
        raise ValueError("Invalid JSON payload") from exc

    event = Event.from_dict(record)
    payload = event.payload

    transformed = {
        "event_id": event.event_id,
        "event_type": event.event_type,
        "event_timestamp": datetime.fromisoformat(
            event.event_timestamp.replace("Z", "+00:00")
        ),
        "schema_version": event.schema_version,
        "customer_id": payload.get("customer_id"),
        "email": payload.get("email"),
        "product_id": payload.get("product_id"),
        "order_id": payload.get("order_id"),
        "amount": None,
        "currency": payload.get("currency"),
        "source_raw_event_id": raw_event_id,
    }

    if event.event_type == "order_created":
        transformed["amount"] = Decimal(str(payload["amount"]))

    return transformed
