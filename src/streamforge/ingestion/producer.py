"""Publish validated JSONL events to Kafka."""

import argparse
import json
import logging
from pathlib import Path
from typing import Any

from kafka import KafkaProducer

from streamforge.schemas.events import Event

logger = logging.getLogger(__name__)


def publish_file(
    input_path: Path,
    producer: Any,
    topic: str = "commerce.events",
) -> tuple[int, int]:
    """Publish valid events and report rejected records."""

    published = 0
    rejected = 0

    with input_path.open(encoding="utf-8") as event_file:
        for line_number, line in enumerate(event_file, start=1):
            if not line.strip():
                continue

            try:
                record = json.loads(line)
                event = Event.from_dict(record)
            except (json.JSONDecodeError, ValueError) as exc:
                logger.error(
                    "Rejected event at line %s: %s",
                    line_number,
                    exc,
                )
                rejected += 1
                continue

            producer.send(
                topic,
                key=event.event_id.encode("utf-8"),
                value=event.to_dict(),
            ).get(timeout=10)

            published += 1

    producer.flush()

    logger.info(
        "Ingestion complete: published=%s rejected=%s",
        published,
        rejected,
    )

    return published, rejected


def main() -> None:
    """Run the Kafka event producer from the command line."""

    parser = argparse.ArgumentParser(
        description="Publish StreamForge sample events to Kafka."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("examples/events/valid_events.jsonl"),
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:29092",
    )
    parser.add_argument(
        "--topic",
        default="commerce.events",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=None,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=3,
    )

    try:
        publish_file(args.input, producer, args.topic)
    finally:
        producer.close()


if __name__ == "__main__":
    main()
