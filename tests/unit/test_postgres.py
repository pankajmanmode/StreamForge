"""Unit tests for PostgreSQL raw event storage."""

from datetime import UTC
from unittest.mock import MagicMock, patch

from streamforge.storage.postgres import (
    create_raw_events_table,
    get_connection,
    insert_raw_event,
)


def test_get_connection_uses_environment_configuration():
    with patch("streamforge.storage.postgres.psycopg.connect") as connect:
        get_connection()

    connect.assert_called_once_with(
        host="localhost",
        port=5432,
        dbname="streamforge",
        user="streamforge",
        password="streamforge",
    )


def test_create_raw_events_table_executes_and_commits():
    connection = MagicMock()

    create_raw_events_table(connection)

    connection.cursor.assert_called_once()
    connection.commit.assert_called_once()
    connection.rollback.assert_not_called()


def test_create_raw_events_table_rolls_back_on_failure():
    connection = MagicMock()
    connection.cursor.return_value.__enter__.side_effect = RuntimeError(
        "Database error"
    )

    try:
        create_raw_events_table(connection)
    except RuntimeError:
        pass
    else:
        raise AssertionError("Expected database error")

    connection.rollback.assert_called_once()
    connection.commit.assert_not_called()


def test_insert_raw_event_persists_event_metadata():
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    raw_payload = (
        '{"event_id":"event-123",'
        '"event_type":"customer_registered",'
        '"payload":{"customer_id":"CUST-101"}}'
    )

    inserted = insert_raw_event(
        connection=connection,
        raw_payload=raw_payload,
        kafka_topic="commerce.events",
        kafka_partition=0,
        kafka_offset=5,
    )

    assert inserted is True
    cursor.execute.assert_called_once()
    parameters = cursor.execute.call_args.args[1]

    assert parameters == (
        "event-123",
        "customer_registered",
        raw_payload,
        "commerce.events",
        0,
        5,
    )
    connection.commit.assert_called_once()


def test_insert_raw_event_returns_false_for_duplicate():
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = None

    inserted = insert_raw_event(
        connection=connection,
        raw_payload='{"event_id":"event-123"}',
        kafka_topic="commerce.events",
        kafka_partition=0,
        kafka_offset=5,
    )

    assert inserted is False
    connection.commit.assert_called_once()


def test_insert_raw_event_preserves_malformed_json():
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (2,)

    raw_payload = '{"event_id": invalid json}'

    inserted = insert_raw_event(
        connection=connection,
        raw_payload=raw_payload,
        kafka_topic="commerce.events",
        kafka_partition=0,
        kafka_offset=6,
    )

    assert inserted is True

    parameters = cursor.execute.call_args.args[1]

    assert parameters[0] is None
    assert parameters[1] is None
    assert parameters[2] == raw_payload
    connection.commit.assert_called_once()


def test_insert_raw_event_rolls_back_on_failure():
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.execute.side_effect = RuntimeError("Database unavailable")

    try:
        insert_raw_event(
            connection=connection,
            raw_payload='{"event_id":"event-123"}',
            kafka_topic="commerce.events",
            kafka_partition=0,
            kafka_offset=5,
        )
    except RuntimeError:
        pass
    else:
        raise AssertionError("Expected database error")

    connection.rollback.assert_called_once()
    connection.commit.assert_not_called()


def test_create_processed_events_table_executes_and_commits():
    from streamforge.storage.postgres import create_processed_events_table

    connection = MagicMock()

    create_processed_events_table(connection)

    cursor = connection.cursor.return_value.__enter__.return_value
    query = cursor.execute.call_args.args[0]

    assert "CREATE TABLE IF NOT EXISTS processed_events" in query
    assert "REFERENCES raw_events(id)" in query
    assert "UNIQUE" in query
    connection.commit.assert_called_once()
    connection.rollback.assert_not_called()


def test_create_processed_events_table_rolls_back_on_failure():
    from streamforge.storage.postgres import create_processed_events_table

    connection = MagicMock()
    connection.cursor.return_value.__enter__.side_effect = RuntimeError(
        "Database error"
    )

    import pytest

    with pytest.raises(RuntimeError, match="Database error"):
        create_processed_events_table(connection)

    connection.rollback.assert_called_once()
    connection.commit.assert_not_called()


def test_insert_processed_event_persists_transformed_record():
    from datetime import datetime
    from decimal import Decimal

    from streamforge.storage.postgres import insert_processed_event

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = ("550e8400-e29b-41d4-a716-446655440001",)
    cursor.rowcount = 1

    event = {
        "event_id": "550e8400-e29b-41d4-a716-446655440001",
        "event_type": "order_created",
        "event_timestamp": datetime(2026, 12, 25, 10, 10, tzinfo=UTC),
        "schema_version": "1.0",
        "customer_id": "CUST-101",
        "email": None,
        "product_id": None,
        "order_id": "ORD-1001",
        "amount": Decimal("1499.50"),
        "currency": "INR",
        "source_raw_event_id": 3,
    }

    inserted = insert_processed_event(connection, event)

    assert inserted is True
    assert cursor.execute.call_count == 2
    parameters = cursor.execute.call_args_list[0].args[1]

    assert parameters[0] == event["event_id"]
    assert parameters[1] == "order_created"
    assert parameters[8] == Decimal("1499.50")
    assert parameters[10] == 3

    connection.commit.assert_called_once()
    connection.rollback.assert_not_called()


def test_insert_processed_event_returns_false_for_duplicate():
    from streamforge.storage.postgres import insert_processed_event

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = None
    cursor.rowcount = 1

    event = {
        "event_id": "550e8400-e29b-41d4-a716-446655440001",
        "event_type": "customer_registered",
        "event_timestamp": "2026-12-25T10:00:00Z",
        "schema_version": "1.0",
        "customer_id": "CUST-101",
        "email": "customer101@example.com",
        "product_id": None,
        "order_id": None,
        "amount": None,
        "currency": None,
        "source_raw_event_id": 1,
    }

    inserted = insert_processed_event(connection, event)

    assert inserted is False
    assert cursor.execute.call_count == 2
    assert cursor.rowcount == 1
    connection.rollback.assert_not_called()
    connection.commit.assert_called_once()


def test_insert_processed_event_rolls_back_on_failure():
    import pytest

    from streamforge.storage.postgres import insert_processed_event

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.execute.side_effect = RuntimeError("Database unavailable")

    event = {
        "event_id": "550e8400-e29b-41d4-a716-446655440001",
        "event_type": "customer_registered",
        "event_timestamp": "2026-12-25T10:00:00Z",
        "schema_version": "1.0",
        "customer_id": "CUST-101",
        "email": "customer101@example.com",
        "product_id": None,
        "order_id": None,
        "amount": None,
        "currency": None,
        "source_raw_event_id": 1,
    }

    with pytest.raises(RuntimeError, match="Database unavailable"):
        insert_processed_event(connection, event)

    connection.rollback.assert_called_once()
    connection.commit.assert_not_called()


def test_mark_raw_event_rejected_updates_status_and_commits():
    from streamforge.storage.postgres import mark_raw_event_rejected

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.rowcount = 1

    mark_raw_event_rejected(connection, raw_event_id=10)

    cursor.execute.assert_called_once()
    assert "processing_status = 'rejected'" in cursor.execute.call_args.args[0]
    assert cursor.execute.call_args.args[1] == (10,)
    connection.commit.assert_called_once()
    connection.rollback.assert_not_called()


def test_mark_raw_event_rejected_rolls_back_when_event_is_missing():
    import pytest

    from streamforge.storage.postgres import mark_raw_event_rejected

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.rowcount = 0

    with pytest.raises(RuntimeError, match="Could not reject raw event 10"):
        mark_raw_event_rejected(connection, raw_event_id=10)

    connection.rollback.assert_called_once()
    connection.commit.assert_not_called()


def test_fetch_unprocessed_raw_events_returns_pending_events():
    from streamforge.storage.postgres import fetch_unprocessed_raw_events

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    expected = [(1, '{"event_id":"event-1"}'), (2, '{"event_id":"event-2"}')]
    cursor.fetchall.return_value = expected

    result = fetch_unprocessed_raw_events(connection, batch_size=100)

    assert result == expected
    cursor.execute.assert_called_once()
    assert cursor.execute.call_args.args[1] == (100,)


def test_fetch_unprocessed_raw_events_rejects_invalid_batch_size():
    import pytest

    from streamforge.storage.postgres import fetch_unprocessed_raw_events

    connection = MagicMock()

    with pytest.raises(ValueError, match="batch_size must be greater than zero"):
        fetch_unprocessed_raw_events(connection, batch_size=0)

    connection.cursor.assert_not_called()


def test_insert_processed_event_rolls_back_when_raw_status_update_fails():
    import pytest

    from streamforge.storage.postgres import insert_processed_event

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = ("550e8400-e29b-41d4-a716-446655440001",)
    cursor.rowcount = 0

    event = {
        "event_id": "550e8400-e29b-41d4-a716-446655440001",
        "event_type": "customer_registered",
        "event_timestamp": "2026-12-25T10:00:00Z",
        "schema_version": "1.0",
        "customer_id": "CUST-101",
        "email": "customer101@example.com",
        "product_id": None,
        "order_id": None,
        "amount": None,
        "currency": None,
        "source_raw_event_id": 10,
    }

    with pytest.raises(
        RuntimeError,
        match="Could not update raw event processing status",
    ):
        insert_processed_event(connection, event)

    connection.rollback.assert_called_once()
    connection.commit.assert_not_called()
