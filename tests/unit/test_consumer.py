"""Unit tests for the Kafka-to-PostgreSQL consumer."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from kafka import TopicPartition

from streamforge.ingestion.consumer import consume_messages, main


def make_record(offset=5):
    """Create a sample Kafka message."""

    return SimpleNamespace(
        topic="commerce.events",
        partition=0,
        offset=offset,
        value=b'{"event_id":"event-123","event_type":"customer_registered"}',
    )


class FakeConsumer:
    """Simulate Kafka polling and offset commits."""

    def __init__(self, records):
        self.records = records
        self.commit_calls = []

    def poll(self, timeout_ms, max_records):
        records = self.records
        self.records = {}
        return records

    def commit(self, offsets):
        self.commit_calls.append(offsets)


def test_consumer_persists_message_and_commits_offset():
    record = make_record(offset=5)
    topic_partition = TopicPartition("commerce.events", 0)
    consumer = FakeConsumer({topic_partition: [record]})
    connection = MagicMock()

    with patch(
        "streamforge.ingestion.consumer.insert_raw_event",
        return_value=True,
    ) as insert:
        processed = consume_messages(
            consumer=consumer,
            connection=connection,
            max_messages=1,
        )

    assert processed == 1
    insert.assert_called_once_with(
        connection=connection,
        raw_payload=record.value.decode("utf-8"),
        kafka_topic="commerce.events",
        kafka_partition=0,
        kafka_offset=5,
    )

    assert len(consumer.commit_calls) == 1
    committed_offset = consumer.commit_calls[0][topic_partition]
    assert committed_offset.offset == 6


def test_consumer_does_not_commit_when_database_insert_fails():
    record = make_record(offset=5)
    topic_partition = TopicPartition("commerce.events", 0)
    consumer = FakeConsumer({topic_partition: [record]})
    connection = MagicMock()

    with patch(
        "streamforge.ingestion.consumer.insert_raw_event",
        side_effect=RuntimeError("Database unavailable"),
    ):
        with pytest.raises(RuntimeError, match="Database unavailable"):
            consume_messages(
                consumer=consumer,
                connection=connection,
                max_messages=1,
            )

    assert consumer.commit_calls == []


def test_consumer_processes_duplicate_message_and_commits_offset():
    record = make_record(offset=8)
    topic_partition = TopicPartition("commerce.events", 0)
    consumer = FakeConsumer({topic_partition: [record]})
    connection = MagicMock()

    with patch(
        "streamforge.ingestion.consumer.insert_raw_event",
        return_value=False,
    ):
        processed = consume_messages(
            consumer=consumer,
            connection=connection,
            max_messages=1,
        )

    assert processed == 1
    assert len(consumer.commit_calls) == 1
    assert consumer.commit_calls[0][topic_partition].offset == 9


def test_consumer_does_not_commit_invalid_utf8_message():
    record = make_record(offset=10)
    record.value = b"\xff\xfe"

    topic_partition = TopicPartition("commerce.events", 0)
    consumer = FakeConsumer({topic_partition: [record]})
    connection = MagicMock()

    with pytest.raises(UnicodeDecodeError):
        consume_messages(
            consumer=consumer,
            connection=connection,
            max_messages=1,
        )

    assert consumer.commit_calls == []


def test_consumer_returns_zero_when_no_messages_are_available():
    consumer = FakeConsumer({})
    connection = MagicMock()

    processed = consume_messages(
        consumer=consumer,
        connection=connection,
        max_messages=1,
    )

    assert processed == 0
    assert consumer.commit_calls == []


def test_consumer_main_closes_resources_when_processing_fails():
    connection = MagicMock()
    consumer = MagicMock()

    with (
        patch(
            "streamforge.ingestion.consumer.get_connection",
            return_value=connection,
        ),
        patch("streamforge.ingestion.consumer.create_raw_events_table"),
        patch(
            "streamforge.ingestion.consumer.KafkaConsumer",
            return_value=consumer,
        ),
        patch(
            "streamforge.ingestion.consumer.consume_messages",
            side_effect=RuntimeError("Processing failed"),
        ),
        patch("sys.argv", ["consumer", "--max-messages", "1"]),
    ):
        with pytest.raises(RuntimeError, match="Processing failed"):
            main()

    consumer.close.assert_called_once()
    connection.close.assert_called_once()
