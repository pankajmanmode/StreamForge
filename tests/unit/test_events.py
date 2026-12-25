"""Tests for the StreamForge event contract."""

from uuid import uuid4

import pytest

from streamforge.schemas.events import Event


@pytest.fixture
def valid_record():
    return {
        "event_id": str(uuid4()),
        "event_type": "order_created",
        "event_timestamp": "2026-12-25T10:30:00Z",
        "schema_version": "1.0",
        "payload": {
            "order_id": "ORD-1001",
            "customer_id": "CUST-101",
            "amount": 1499.50,
            "currency": "INR",
        },
    }


def test_valid_event_is_created(valid_record):
    event = Event.from_dict(valid_record)

    assert event.event_type == "order_created"
    assert event.schema_version == "1.0"
    assert event.payload["currency"] == "INR"


def test_event_can_be_converted_to_dictionary(valid_record):
    event = Event.from_dict(valid_record)

    assert event.to_dict() == valid_record


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("event_id", "not-a-uuid", "valid UUID"),
        ("event_type", "unknown_event", "Unsupported event_type"),
        ("event_timestamp", "2026-12-25T10:30:00", "end with Z"),
        ("event_timestamp", "invalid-dateZ", "valid ISO 8601"),
        ("schema_version", "2.0", "schema_version must be 1.0"),
        ("payload", [], "payload must be a JSON object"),
    ],
)
def test_invalid_event_fields_are_rejected(valid_record, field, value, message):
    valid_record[field] = value

    with pytest.raises(ValueError, match=message):
        Event.from_dict(valid_record)


def test_missing_field_is_rejected(valid_record):
    del valid_record["payload"]

    with pytest.raises(ValueError, match="Missing required fields"):
        Event.from_dict(valid_record)


def test_extra_field_is_rejected(valid_record):
    valid_record["unexpected"] = "value"

    with pytest.raises(ValueError, match="Unexpected fields"):
        Event.from_dict(valid_record)


@pytest.mark.parametrize(
    ("event_type", "payload"),
    [
        ("customer_registered", {"customer_id": "C1"}),
        ("product_viewed", {"customer_id": "C1"}),
        (
            "order_created",
            {
                "order_id": "O1",
                "customer_id": "C1",
                "amount": 100,
            },
        ),
    ],
)
def test_missing_event_specific_payload_fields_are_rejected(
    valid_record, event_type, payload
):
    valid_record["event_type"] = event_type
    valid_record["payload"] = payload

    with pytest.raises(ValueError, match="Missing required payload fields"):
        Event.from_dict(valid_record)


def test_order_amount_must_be_positive(valid_record):
    valid_record["payload"]["amount"] = -10

    with pytest.raises(ValueError, match="positive number"):
        Event.from_dict(valid_record)


def test_order_currency_must_be_uppercase(valid_record):
    valid_record["payload"]["currency"] = "inr"

    with pytest.raises(ValueError, match="uppercase code"):
        Event.from_dict(valid_record)
