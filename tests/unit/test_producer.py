"""Unit tests for the StreamForge Kafka producer."""

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from streamforge.ingestion.producer import main, publish_file


class FakeFuture:
    """Simulate the result returned by KafkaProducer.send()."""

    def get(self, timeout=None):
        return {"status": "success"}


class FakeProducer:
    """Capture messages without requiring a running Kafka broker."""

    def __init__(self):
        self.messages = []
        self.flushed = False

    def send(self, topic, key, value):
        self.messages.append(
            {
                "topic": topic,
                "key": key,
                "value": value,
            }
        )
        return FakeFuture()

    def flush(self):
        self.flushed = True


def test_publish_file_sends_valid_events():
    producer = FakeProducer()
    input_path = Path("examples/events/valid_events.jsonl")

    published, rejected = publish_file(
        input_path=__import__("pathlib").Path(input_path),
        producer=producer,
    )

    assert published == 3
    assert rejected == 0
    assert len(producer.messages) == 3
    assert all(message["topic"] == "commerce.events" for message in producer.messages)
    assert producer.flushed is True


def test_publish_file_rejects_invalid_events():
    producer = FakeProducer()
    input_path = Path("examples/events/invalid_events.jsonl")

    published, rejected = publish_file(
        input_path=__import__("pathlib").Path(input_path),
        producer=producer,
    )

    assert published == 0
    assert rejected == 3
    assert producer.messages == []
    assert producer.flushed is True


def test_publish_file_handles_blank_lines_and_invalid_json(tmp_path):
    producer = FakeProducer()

    valid_event = {
        "event_id": "123e4567-e89b-12d3-a456-426614174000",
        "event_type": "customer_registered",
        "event_timestamp": "2026-12-25T10:30:00Z",
        "schema_version": "1.0",
        "payload": {
            "customer_id": "CUST-001",
            "email": "customer@example.com",
        },
    }

    input_path = tmp_path / "mixed_events.jsonl"
    input_path.write_text(
        "\n" + json.dumps(valid_event) + "\n" + "{invalid json}\n",
        encoding="utf-8",
    )

    published, rejected = publish_file(
        input_path=input_path,
        producer=producer,
    )

    assert published == 1
    assert rejected == 1
    assert len(producer.messages) == 1
    assert producer.messages[0]["key"] == (valid_event["event_id"].encode("utf-8"))
    assert producer.flushed is True


def test_publish_file_propagates_kafka_send_failure(tmp_path):
    input_path = Path("examples/events/valid_events.jsonl")

    producer = MagicMock()
    producer.send.return_value.get.side_effect = TimeoutError(
        "Kafka acknowledgement timed out"
    )

    with pytest.raises(
        TimeoutError,
        match="Kafka acknowledgement timed out",
    ):
        publish_file(
            input_path=input_path,
            producer=producer,
        )

    producer.flush.assert_not_called()


def test_main_closes_producer_when_publish_fails():
    producer = MagicMock()

    with (
        patch(
            "streamforge.ingestion.producer.KafkaProducer",
            return_value=producer,
        ),
        patch(
            "streamforge.ingestion.producer.publish_file",
            side_effect=RuntimeError("Publishing failed"),
        ),
        patch(
            "sys.argv",
            ["producer", "--input", "sample.jsonl"],
        ),
    ):
        with pytest.raises(RuntimeError, match="Publishing failed"):
            main()

    producer.close.assert_called_once()
