"""Unit tests for StreamForge pipeline orchestration."""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from streamforge.orchestration.pipeline import (
    consume_events,
    main,
    process_events,
    publish_events,
    run_pipeline,
    validate_data,
)


@patch("streamforge.orchestration.pipeline.publish_file")
@patch("streamforge.orchestration.pipeline.KafkaProducer")
def test_publish_events_success(mock_producer_class, mock_publish_file):
    """Verify successful event publishing and producer cleanup."""
    mock_producer = MagicMock()
    mock_producer_class.return_value = mock_producer
    mock_publish_file.return_value = (3, 0)

    input_path = Path("examples/events/valid_events.jsonl")

    result = publish_events(input_path=input_path)

    assert result == (3, 0)

    mock_producer_class.assert_called_once()
    mock_publish_file.assert_called_once_with(
        input_path=input_path,
        producer=mock_producer,
        topic="commerce.events",
    )
    mock_producer.close.assert_called_once()


@patch("streamforge.orchestration.pipeline.publish_file")
@patch("streamforge.orchestration.pipeline.KafkaProducer")
def test_publish_events_closes_producer_on_failure(
    mock_producer_class,
    mock_publish_file,
):
    """Verify producer cleanup when publishing fails."""
    mock_producer = MagicMock()
    mock_producer_class.return_value = mock_producer

    mock_publish_file.side_effect = RuntimeError("Kafka publishing failed")

    input_path = Path("examples/events/valid_events.jsonl")

    import pytest

    with pytest.raises(RuntimeError, match="Kafka publishing failed"):
        publish_events(input_path=input_path)

    mock_producer.close.assert_called_once()


@patch("streamforge.orchestration.pipeline.consume_messages")
@patch("streamforge.orchestration.pipeline.KafkaConsumer")
@patch("streamforge.orchestration.pipeline.create_raw_events_table")
@patch("streamforge.orchestration.pipeline.get_connection")
def test_consume_events_success(
    mock_get_connection,
    mock_create_table,
    mock_consumer_class,
    mock_consume_messages,
):
    """Verify successful Kafka consumption."""
    mock_connection = MagicMock()
    mock_consumer = MagicMock()

    mock_get_connection.return_value = mock_connection
    mock_consumer_class.return_value = mock_consumer
    mock_consume_messages.return_value = 3

    result = consume_events(expected_messages=3)

    assert result == 3
    mock_create_table.assert_called_once_with(mock_connection)
    mock_consume_messages.assert_called_once()
    mock_consumer.close.assert_called_once()
    mock_connection.close.assert_called_once()


@patch("streamforge.orchestration.pipeline.consume_messages")
@patch("streamforge.orchestration.pipeline.KafkaConsumer")
@patch("streamforge.orchestration.pipeline.create_raw_events_table")
@patch("streamforge.orchestration.pipeline.get_connection")
def test_consume_events_detects_missing_messages(
    mock_get_connection,
    mock_create_table,
    mock_consumer_class,
    mock_consume_messages,
):
    """Verify failure when fewer messages are consumed."""
    import pytest

    from streamforge.orchestration.pipeline import PipelineError

    mock_connection = MagicMock()
    mock_consumer = MagicMock()

    mock_get_connection.return_value = mock_connection
    mock_consumer_class.return_value = mock_consumer
    mock_consume_messages.return_value = 2

    with pytest.raises(PipelineError, match="Expected 3 messages"):
        consume_events(expected_messages=3)

    mock_consumer.close.assert_called_once()
    mock_connection.close.assert_called_once()


@patch("streamforge.orchestration.pipeline.process_batch")
def test_process_events_success(mock_process_batch):
    """Verify successful batch processing."""
    expected_result = {
        "fetched": 3,
        "processed": 3,
        "rejected": 0,
        "duplicates": 0,
    }
    mock_process_batch.return_value = expected_result

    result = process_events(batch_size=100)

    assert result == expected_result
    mock_process_batch.assert_called_once_with(batch_size=100)


@patch("streamforge.orchestration.pipeline.process_batch")
def test_process_events_detects_rejected_events(mock_process_batch):
    """Verify pipeline failure when batch rejects events."""
    from streamforge.orchestration.pipeline import PipelineError

    mock_process_batch.return_value = {
        "fetched": 3,
        "processed": 2,
        "rejected": 1,
        "duplicates": 0,
    }

    with pytest.raises(PipelineError, match="rejected 1 events"):
        process_events(batch_size=100)


@patch("streamforge.orchestration.pipeline.assert_quality_passed")
@patch("streamforge.orchestration.pipeline.run_quality_checks")
@patch("streamforge.orchestration.pipeline.get_connection")
def test_validate_data_success(
    mock_get_connection,
    mock_run_checks,
    mock_assert_passed,
):
    """Verify successful data quality validation."""
    mock_connection = MagicMock()
    mock_get_connection.return_value = mock_connection

    expected_results = {
        "null_required_fields": 0,
        "missing_event_fields": 0,
        "invalid_event_definitions": 0,
        "invalid_order_values": 0,
        "duplicate_event_ids": 0,
        "duplicate_source_references": 0,
    }
    mock_run_checks.return_value = expected_results

    result = validate_data()

    assert result == expected_results
    mock_assert_passed.assert_called_once_with(expected_results)
    mock_connection.close.assert_called_once()


@patch("streamforge.orchestration.pipeline.assert_quality_passed")
@patch("streamforge.orchestration.pipeline.run_quality_checks")
@patch("streamforge.orchestration.pipeline.get_connection")
def test_validate_data_detects_quality_failure(
    mock_get_connection,
    mock_run_checks,
    mock_assert_passed,
):
    """Verify quality failures stop pipeline validation."""
    from streamforge.orchestration.pipeline import PipelineError
    from streamforge.quality.checks import QualityCheckError

    mock_connection = MagicMock()
    mock_get_connection.return_value = mock_connection

    mock_run_checks.return_value = {
        "null_required_fields": 2,
    }

    mock_assert_passed.side_effect = QualityCheckError(
        "Data quality checks failed: null_required_fields: 2"
    )

    with pytest.raises(PipelineError, match="Data quality validation failed"):
        validate_data()

    mock_connection.close.assert_called_once()


@patch("streamforge.orchestration.pipeline.validate_data")
@patch("streamforge.orchestration.pipeline.process_events")
@patch("streamforge.orchestration.pipeline.consume_events")
@patch("streamforge.orchestration.pipeline.publish_events")
def test_run_pipeline_success(
    mock_publish,
    mock_consume,
    mock_process,
    mock_validate,
):
    """Verify complete pipeline execution."""

    mock_publish.return_value = (3, 0)
    mock_consume.return_value = 3

    mock_process.side_effect = [
        {
            "fetched": 3,
            "processed": 3,
            "rejected": 0,
            "duplicates": 0,
        },
        {
            "fetched": 0,
            "processed": 0,
            "rejected": 0,
            "duplicates": 0,
        },
    ]

    mock_validate.return_value = {
        "null_required_fields": 0,
        "missing_event_fields": 0,
        "invalid_event_definitions": 0,
        "invalid_order_values": 0,
        "duplicate_event_ids": 0,
        "duplicate_source_references": 0,
    }

    result = run_pipeline(
        input_path=Path("examples/events/valid_events.jsonl"),
        batch_size=100,
    )

    assert result["published"] == 3
    assert result["consumed"] == 3
    assert result["batch"]["processed"] == 3

    mock_publish.assert_called_once()
    mock_consume.assert_called_once_with(
        expected_messages=3,
        bootstrap_servers="localhost:29092",
        topic="commerce.events",
    )
    assert mock_process.call_count == 2
    mock_validate.assert_called_once()


@patch("streamforge.orchestration.pipeline.run_pipeline")
def test_main_success(mock_run_pipeline, monkeypatch):
    """Verify CLI arguments are passed to the pipeline."""
    monkeypatch.setattr(
        "sys.argv",
        [
            "streamforge-pipeline",
            "--input",
            "examples/events/valid_events.jsonl",
            "--bootstrap-servers",
            "localhost:29092",
            "--topic",
            "commerce.events",
            "--batch-size",
            "50",
        ],
    )

    mock_run_pipeline.return_value = {"published": 3}

    main()

    mock_run_pipeline.assert_called_once_with(
        input_path=Path("examples/events/valid_events.jsonl"),
        bootstrap_servers="localhost:29092",
        topic="commerce.events",
        batch_size=50,
    )


@patch("streamforge.orchestration.pipeline.run_pipeline")
def test_main_pipeline_failure(mock_run_pipeline, monkeypatch):
    """Verify CLI exits with code 1 when pipeline execution fails."""
    from streamforge.orchestration.pipeline import PipelineError

    monkeypatch.setattr(
        "sys.argv",
        ["streamforge-pipeline"],
    )
    mock_run_pipeline.side_effect = PipelineError("Pipeline failed")

    with pytest.raises(SystemExit) as exc_info:
        main()

    assert exc_info.value.code == 1


def test_main_invalid_batch_size(monkeypatch):
    """Verify CLI handles an invalid batch size."""
    monkeypatch.setattr(
        "sys.argv",
        ["streamforge-pipeline", "--batch-size", "0"],
    )

    with pytest.raises(SystemExit) as exc_info:
        main()

    assert exc_info.value.code == 1
