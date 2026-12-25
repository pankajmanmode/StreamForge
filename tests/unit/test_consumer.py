"""Unit tests for the Kafka-to-PostgreSQL consumer."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from kafka import TopicPartition

from streamforge.ingestion.consumer import consume_messages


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
