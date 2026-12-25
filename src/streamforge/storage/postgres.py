"""PostgreSQL storage operations for raw Kafka events."""

import json
import os

import psycopg


def get_connection() -> psycopg.Connection:
    """Create a PostgreSQL connection using environment configuration."""

    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "streamforge"),
        user=os.getenv("POSTGRES_USER", "streamforge"),
        password=os.getenv("POSTGRES_PASSWORD", "streamforge"),
    )


def create_raw_events_table(
    connection: psycopg.Connection,
) -> None:
    """Create the raw event landing table if it does not exist."""

    query = """
        CREATE TABLE IF NOT EXISTS raw_events (
            id BIGSERIAL PRIMARY KEY,
            event_id TEXT,
            event_type TEXT,
            raw_payload TEXT NOT NULL,
            kafka_topic TEXT NOT NULL,
            kafka_partition INTEGER NOT NULL,
            kafka_offset BIGINT NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_raw_events_kafka_position
                UNIQUE (kafka_topic, kafka_partition, kafka_offset)
        );
    """

    try:
        with connection.cursor() as cursor:
            cursor.execute(query)
        connection.commit()
    except Exception:
        connection.rollback()
        raise


def insert_raw_event(
    connection: psycopg.Connection,
    raw_payload: str,
    kafka_topic: str,
    kafka_partition: int,
    kafka_offset: int,
) -> bool:
    """Persist a raw Kafka message and return whether it was inserted."""

    event_id = None
    event_type = None

    try:
        record = json.loads(raw_payload)

        if isinstance(record, dict):
            event_id = record.get("event_id")
            event_type = record.get("event_type")

    except json.JSONDecodeError:
        # Preserve malformed JSON as raw text for investigation.
        pass

    query = """
        INSERT INTO raw_events (
            event_id,
            event_type,
            raw_payload,
            kafka_topic,
            kafka_partition,
            kafka_offset
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (
            kafka_topic,
            kafka_partition,
            kafka_offset
        ) DO NOTHING
        RETURNING id;
    """

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                query,
                (
                    event_id,
                    event_type,
                    raw_payload,
                    kafka_topic,
                    kafka_partition,
                    kafka_offset,
                ),
            )
            inserted = cursor.fetchone() is not None

        connection.commit()
        return inserted

    except Exception:
        connection.rollback()
        raise
