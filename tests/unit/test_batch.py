"""Unit tests for the StreamForge batch processor."""

from unittest.mock import MagicMock, patch

import pytest

from streamforge.processing.batch import process_batch


@patch("streamforge.processing.batch.get_connection")
@patch("streamforge.processing.batch.create_processed_events_table")
@patch("streamforge.processing.batch.fetch_unprocessed_raw_events")
@patch("streamforge.processing.batch.transform_raw_event")
@patch("streamforge.processing.batch.insert_processed_event")
def test_process_batch_processes_valid_events(
    insert_event,
    transform_event,
    fetch_events,
    create_table,
    get_connection,
):
    connection = MagicMock()
    get_connection.return_value = connection

    fetch_events.return_value = [
        (1, '{"event_id":"event-1"}'),
        (2, '{"event_id":"event-2"}'),
    ]
    transform_event.side_effect = [
        {"event_id": "event-1"},
        {"event_id": "event-2"},
    ]
    insert_event.side_effect = [True, True]

    result = process_batch(batch_size=100)

    assert result == {
        "fetched": 2,
        "processed": 2,
        "rejected": 0,
        "duplicates": 0,
    }

    assert transform_event.call_count == 2
    assert insert_event.call_count == 2
    connection.close.assert_called_once()


@patch("streamforge.processing.batch.get_connection")
@patch("streamforge.processing.batch.create_processed_events_table")
@patch("streamforge.processing.batch.fetch_unprocessed_raw_events")
@patch("streamforge.processing.batch.transform_raw_event")
@patch("streamforge.processing.batch.insert_processed_event")
@patch("streamforge.processing.batch.mark_raw_event_rejected")
def test_process_batch_rejects_invalid_events(
    mark_rejected,
    insert_event,
    transform_event,
    fetch_events,
    create_table,
    get_connection,
):
    connection = MagicMock()
    get_connection.return_value = connection

    fetch_events.return_value = [
        (1, "invalid json"),
        (2, '{"event_id":"valid-event"}'),
    ]
    transform_event.side_effect = [
        ValueError("Invalid JSON payload"),
        {"event_id": "valid-event"},
    ]
    insert_event.return_value = True

    result = process_batch(batch_size=100)

    assert result == {
        "fetched": 2,
        "processed": 1,
        "rejected": 1,
        "duplicates": 0,
    }

    mark_rejected.assert_called_once_with(
        connection=connection,
        raw_event_id=1,
    )
    insert_event.assert_called_once()
    connection.close.assert_called_once()


@patch("streamforge.processing.batch.get_connection")
@patch("streamforge.processing.batch.create_processed_events_table")
@patch("streamforge.processing.batch.fetch_unprocessed_raw_events")
@patch("streamforge.processing.batch.transform_raw_event")
@patch("streamforge.processing.batch.insert_processed_event")
def test_process_batch_counts_duplicates(
    insert_event,
    transform_event,
    fetch_events,
    create_table,
    get_connection,
):
    connection = MagicMock()
    get_connection.return_value = connection

    fetch_events.return_value = [(1, '{"event_id":"event-1"}')]
    transform_event.return_value = {"event_id": "event-1"}
    insert_event.return_value = False

    result = process_batch(batch_size=100)

    assert result["processed"] == 0
    assert result["duplicates"] == 1
    connection.close.assert_called_once()


def test_process_batch_rejects_invalid_batch_size():
    with pytest.raises(ValueError, match="batch_size"):
        process_batch(batch_size=0)
