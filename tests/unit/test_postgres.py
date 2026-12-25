"""Unit tests for PostgreSQL raw event storage."""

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
