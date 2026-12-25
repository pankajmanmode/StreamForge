"""Core event envelope and validation."""

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

SUPPORTED_EVENT_TYPES = {
    "customer_registered",
    "product_viewed",
    "order_created",
}

SCHEMA_VERSION = "1.0"

REQUIRED_PAYLOAD_FIELDS = {
    "customer_registered": {"customer_id", "email"},
    "product_viewed": {"customer_id", "product_id"},
    "order_created": {"order_id", "customer_id", "amount", "currency"},
}


@dataclass(frozen=True)
class Event:
    """A validated StreamForge event."""

    event_id: str
    event_type: str
    event_timestamp: str
    schema_version: str
    payload: dict[str, Any]

    def __post_init__(self) -> None:
        try:
            UUID(self.event_id)
        except (ValueError, TypeError, AttributeError) as exc:
            raise ValueError("event_id must be a valid UUID") from exc

        if self.event_type not in SUPPORTED_EVENT_TYPES:
            raise ValueError(f"Unsupported event_type: {self.event_type}")

        if self.schema_version != SCHEMA_VERSION:
            raise ValueError(f"schema_version must be {SCHEMA_VERSION}")

        if not isinstance(self.payload, dict):
            raise ValueError("payload must be a JSON object")

        missing = REQUIRED_PAYLOAD_FIELDS[self.event_type] - self.payload.keys()
        if missing:
            raise ValueError(f"Missing required payload fields: {sorted(missing)}")

        for field in ("customer_id", "email", "product_id", "order_id"):
            if field in self.payload:
                value = self.payload[field]
                if not isinstance(value, str) or not value.strip():
                    raise ValueError(f"{field} must be a non-empty string")

        if self.event_type == "order_created":
            amount = self.payload["amount"]
            if (
                isinstance(amount, bool)
                or not isinstance(amount, (int, float))
                or amount <= 0
            ):
                raise ValueError("amount must be a positive number")

            currency = self.payload["currency"]
            if (
                not isinstance(currency, str)
                or len(currency) != 3
                or not currency.isalpha()
                or not currency.isupper()
            ):
                raise ValueError("currency must be a three-letter uppercase code")

        if not self.event_timestamp.endswith("Z"):
            raise ValueError("event_timestamp must be UTC and end with Z")

        try:
            timestamp = datetime.fromisoformat(
                self.event_timestamp.replace("Z", "+00:00")
            )
        except ValueError as exc:
            raise ValueError("event_timestamp must be valid ISO 8601") from exc

        if timestamp.utcoffset() != timedelta(0):
            raise ValueError("event_timestamp must use UTC")

    def to_dict(self) -> dict[str, Any]:
        """Return the event as a dictionary."""
        return asdict(self)

    @classmethod
    def from_dict(cls, record: dict[str, Any]) -> "Event":
        """Build and validate an event from a dictionary."""
        required_fields = {
            "event_id",
            "event_type",
            "event_timestamp",
            "schema_version",
            "payload",
        }

        if not isinstance(record, dict):
            raise ValueError("Event record must be a JSON object")

        missing = required_fields - record.keys()
        extra = record.keys() - required_fields

        if missing:
            raise ValueError(f"Missing required fields: {sorted(missing)}")
        if extra:
            raise ValueError(f"Unexpected fields: {sorted(extra)}")

        return cls(**record)
