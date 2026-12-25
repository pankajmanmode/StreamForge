"""Unit tests for raw event transformation."""

from decimal import Decimal

import pytest

from streamforge.processing.transform import transform_raw_event


@pytest.mark.parametrize(
    ("event_type", "payload", "expected"),
    [
        (
            "customer_registered",
            {
                "customer_id": "CUST-101",
                "email": "customer101@example.com",
            },
            {
                "customer_id": "CUST-101",
                "email": "customer101@example.com",
            },
        ),
        (
            "product_viewed",
            {
                "customer_id": "CUST-101",
                "product_id": "PROD-501",
            },
            {
                "customer_id": "CUST-101",
                "product_id": "PROD-501",
            },
        ),
        (
            "order_created",
            {
                "order_id": "ORD-1001",
                "customer_id": "CUST-101",
                "amount": 1499.50,
                "currency": "INR",
            },
            {
                "customer_id": "CUST-101",
                "order_id": "ORD-1001",
                "amount": Decimal("1499.5"),
                "currency": "INR",
            },
        ),
    ],
)
def test_transform_valid_events(event_type, payload, expected):
    raw_payload = {
        "event_id": "550e8400-e29b-41d4-a716-446655440001",
        "event_type": event_type,
        "event_timestamp": "2026-12-25T10:00:00Z",
        "schema_version": "1.0",
        "payload": payload,
    }

    import json

    result = transform_raw_event(
        raw_event_id=1,
        raw_payload=json.dumps(raw_payload),
    )

    for field, value in expected.items():
        assert result[field] == value

    assert result["source_raw_event_id"] == 1
    assert result["event_type"] == event_type
    assert result["schema_version"] == "1.0"
    assert result["event_timestamp"].isoformat().endswith("+00:00")


def test_transform_rejects_invalid_json():
    with pytest.raises(ValueError, match="Invalid JSON payload"):
        transform_raw_event(
            raw_event_id=1,
            raw_payload='{"event_id": invalid}',
        )


def test_transform_rejects_invalid_event():
    raw_payload = """
    {
        "event_id": "invalid-uuid",
        "event_type": "customer_registered",
        "event_timestamp": "2026-12-25T10:00:00Z",
        "schema_version": "1.0",
        "payload": {
            "customer_id": "CUST-101",
            "email": "customer101@example.com"
        }
    }
    """

    with pytest.raises(ValueError, match="valid UUID"):
        transform_raw_event(
            raw_event_id=1,
            raw_payload=raw_payload,
        )
