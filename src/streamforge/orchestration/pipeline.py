"""Orchestrate the StreamForge event processing pipeline."""

import json
import logging
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer

from streamforge.ingestion.consumer import consume_messages
from streamforge.ingestion.producer import publish_file
from streamforge.processing.batch import process_batch
from streamforge.quality.checks import (
    QualityCheckError,
    assert_quality_passed,
    run_quality_checks,
)
from streamforge.storage.postgres import (
    create_raw_events_table,
    get_connection,
)

logger = logging.getLogger(__name__)


class PipelineError(RuntimeError):
    """Raised when a StreamForge pipeline execution fails."""


def publish_events(
    input_path: Path,
    bootstrap_servers: str = "localhost:29092",
    topic: str = "commerce.events",
) -> tuple[int, int]:
    """Publish input events to Kafka."""
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=3,
    )

    try:
        published, rejected = publish_file(
            input_path=input_path,
            producer=producer,
            topic=topic,
        )

        logger.info(
            "Pipeline ingestion: published=%s rejected=%s",
            published,
            rejected,
        )

        return published, rejected

    finally:
        producer.close()


def consume_events(
    expected_messages: int,
    bootstrap_servers: str = "localhost:29092",
    topic: str = "commerce.events",
) -> int:
    """Consume published Kafka events into PostgreSQL."""

    if expected_messages < 0:
        raise ValueError("expected_messages cannot be negative")

    if expected_messages == 0:
        return 0

    connection = get_connection()
    consumer = None

    try:
        create_raw_events_table(connection)

        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id="streamforge-raw-storage",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )

        consumed = consume_messages(
            consumer=consumer,
            connection=connection,
            max_messages=expected_messages,
        )

        if consumed != expected_messages:
            raise PipelineError(
                f"Expected {expected_messages} messages, but consumed {consumed}"
            )

        logger.info("Pipeline consumption complete: %s", consumed)
        return consumed

    finally:
        if consumer is not None:
            consumer.close()

        connection.close()


def process_events(batch_size: int = 100) -> dict[str, int]:
    """Transform and store pending raw events."""

    try:
        result = process_batch(batch_size=batch_size)

        logger.info("Pipeline batch processing complete: %s", result)

        if result["rejected"] > 0:
            raise PipelineError(
                f"Batch processing rejected {result['rejected']} events"
            )

        return result

    except PipelineError:
        raise
    except Exception as exc:
        raise PipelineError(f"Batch processing failed: {exc}") from exc


def validate_data() -> dict[str, int]:
    """Run data quality checks against processed events."""

    connection = get_connection()

    try:
        results = run_quality_checks(connection)
        assert_quality_passed(results)

        logger.info("Pipeline quality checks passed: %s", results)

        return results

    except QualityCheckError as exc:
        raise PipelineError(f"Data quality validation failed: {exc}") from exc

    finally:
        connection.close()


def run_pipeline(
    input_path: Path,
    bootstrap_servers: str = "localhost:29092",
    topic: str = "commerce.events",
    batch_size: int = 100,
) -> dict:
    """Execute the complete StreamForge pipeline."""

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")

    logger.info("Starting StreamForge pipeline")

    # Stage 1: Publish events.
    published, rejected = publish_events(
        input_path=input_path,
        bootstrap_servers=bootstrap_servers,
        topic=topic,
    )

    # Stage 2: Consume published events.
    consumed = consume_events(
        expected_messages=published,
        bootstrap_servers=bootstrap_servers,
        topic=topic,
    )

    # Stage 3: Process all pending batches.
    totals = {
        "fetched": 0,
        "processed": 0,
        "rejected": 0,
        "duplicates": 0,
    }

    while True:
        batch_result = process_events(batch_size=batch_size)

        for key in totals:
            totals[key] += batch_result[key]

        if batch_result["fetched"] == 0:
            break

    # Stage 4: Validate processed data.
    quality_results = validate_data()

    summary = {
        "published": published,
        "input_rejected": rejected,
        "consumed": consumed,
        "batch": totals,
        "quality": quality_results,
    }

    logger.info("StreamForge pipeline completed: %s", summary)

    if rejected > 0:
        raise PipelineError(f"Pipeline completed with {rejected} rejected input events")

    return summary


def main() -> None:
    """Run the complete StreamForge pipeline from the command line."""
    import argparse

    parser = argparse.ArgumentParser(
        description="Run the complete StreamForge event pipeline."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("examples/events/valid_events.jsonl"),
        help="Path to the input JSONL file.",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:29092",
        help="Kafka bootstrap servers.",
    )
    parser.add_argument(
        "--topic",
        default="commerce.events",
        help="Kafka topic.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=100,
        help="Number of events to process per batch.",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    try:
        summary = run_pipeline(
            input_path=args.input,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            batch_size=args.batch_size,
        )
        logger.info("Pipeline execution successful: %s", summary)

    except (PipelineError, OSError, ValueError) as exc:
        logger.error("Pipeline execution failed: %s", exc)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
