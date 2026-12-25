"""Batch-process raw events into analytics-ready PostgreSQL records."""

import argparse
import logging

from streamforge.processing.transform import transform_raw_event
from streamforge.storage.postgres import (
    create_processed_events_table,
    fetch_unprocessed_raw_events,
    get_connection,
    insert_processed_event,
    mark_raw_event_rejected,
)

logger = logging.getLogger(__name__)


def process_batch(batch_size: int = 100) -> dict[str, int]:
    """Transform and store one batch of raw events."""

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")

    connection = get_connection()

    processed = 0
    rejected = 0
    duplicates = 0

    try:
        create_processed_events_table(connection)

        raw_events = fetch_unprocessed_raw_events(
            connection=connection,
            batch_size=batch_size,
        )

        for raw_event_id, raw_payload in raw_events:
            try:
                transformed = transform_raw_event(
                    raw_event_id=raw_event_id,
                    raw_payload=raw_payload,
                )
            except ValueError as exc:
                rejected += 1
                logger.warning(
                    "Rejected raw event: raw_event_id=%s reason=%s",
                    raw_event_id,
                    exc,
                )

                mark_raw_event_rejected(
                    connection=connection,
                    raw_event_id=raw_event_id,
                )
                continue

            inserted = insert_processed_event(
                connection=connection,
                event=transformed,
            )

            if inserted:
                processed += 1
            else:
                duplicates += 1

        result = {
            "fetched": len(raw_events),
            "processed": processed,
            "rejected": rejected,
            "duplicates": duplicates,
        }

        logger.info("Batch processing complete: %s", result)
        return result

    finally:
        connection.close()


def main() -> None:
    """Run the StreamForge batch processor."""

    parser = argparse.ArgumentParser(
        description="Transform raw StreamForge events into processed records."
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=100,
        help="Maximum number of raw events to process per run.",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    process_batch(batch_size=args.batch_size)


if __name__ == "__main__":
    main()
