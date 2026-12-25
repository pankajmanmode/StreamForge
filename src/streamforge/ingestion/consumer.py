"""Consume Kafka events and persist them in PostgreSQL."""

import argparse
import logging
import os

from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata

from streamforge.storage.postgres import (
    create_raw_events_table,
    get_connection,
    insert_raw_event,
)

logger = logging.getLogger(__name__)


def consume_messages(
    consumer: KafkaConsumer,
    connection,
    max_messages: int | None = None,
    poll_timeout_ms: int = 1000,
) -> int:
    """Persist Kafka messages before committing their offsets."""

    processed = 0

    while max_messages is None or processed < max_messages:
        records_by_partition = consumer.poll(
            timeout_ms=poll_timeout_ms,
            max_records=100,
        )

        if not records_by_partition:
            if max_messages is None:
                continue
            break

        for _, records in records_by_partition.items():
            for record in records:
                raw_payload = record.value.decode("utf-8")

                inserted = insert_raw_event(
                    connection=connection,
                    raw_payload=raw_payload,
                    kafka_topic=record.topic,
                    kafka_partition=record.partition,
                    kafka_offset=record.offset,
                )

                # Commit only after the database operation succeeds.
                consumer.commit(
                    offsets={
                        TopicPartition(
                            record.topic, record.partition
                        ): OffsetAndMetadata(record.offset + 1, "", -1)
                    }
                )

                processed += 1

                logger.info(
                    "Processed Kafka message: topic=%s partition=%s "
                    "offset=%s inserted=%s",
                    record.topic,
                    record.partition,
                    record.offset,
                    inserted,
                )

                if max_messages is not None and processed >= max_messages:
                    return processed

    return processed


def main() -> None:
    """Run the Kafka-to-PostgreSQL consumer."""

    parser = argparse.ArgumentParser(
        description="Persist StreamForge Kafka events in PostgreSQL."
    )
    parser.add_argument(
        "--topic",
        default="commerce.events",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=(
            f"{os.getenv('KAFKA_HOST', 'localhost')}:{os.getenv('KAFKA_PORT', '29092')}"
        ),
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=3,
        help="Maximum messages to process; use 0 for unlimited.",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    connection = get_connection()
    consumer = None

    try:
        create_raw_events_table(connection)

        consumer = KafkaConsumer(
            args.topic,
            bootstrap_servers=args.bootstrap_servers,
            group_id="streamforge-raw-storage",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )

        max_messages = args.max_messages or None

        processed = consume_messages(
            consumer=consumer,
            connection=connection,
            max_messages=max_messages,
        )

        logger.info("Consumption complete: processed=%s", processed)

    finally:
        if consumer is not None:
            consumer.close()

        connection.close()


if __name__ == "__main__":
    main()
