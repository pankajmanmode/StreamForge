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

    create_query = """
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

    migration_query = """
        ALTER TABLE raw_events
        ADD COLUMN IF NOT EXISTS processing_status
        TEXT NOT NULL DEFAULT 'pending'
        CHECK (
            processing_status IN (
                'pending',
                'processed',
                'rejected',
                'duplicate'
            )
        );
    """

    try:
        with connection.cursor() as cursor:
            cursor.execute(create_query)
            cursor.execute(migration_query)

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


def create_processed_events_table(
    connection: psycopg.Connection,
) -> None:
    """Create the analytics-ready processed events table."""

    query = """
        CREATE TABLE IF NOT EXISTS processed_events (
            event_id UUID PRIMARY KEY,
            event_type TEXT NOT NULL,
            event_timestamp TIMESTAMPTZ NOT NULL,
            schema_version TEXT NOT NULL,
            customer_id TEXT,
            email TEXT,
            product_id TEXT,
            order_id TEXT,
            amount NUMERIC(18, 2),
            currency CHAR(3),
            source_raw_event_id BIGINT NOT NULL UNIQUE
                REFERENCES raw_events(id),
            processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
    """

    try:
        with connection.cursor() as cursor:
            cursor.execute(query)
        connection.commit()
    except Exception:
        connection.rollback()
        raise


def insert_processed_event(
    connection: psycopg.Connection,
    event: dict,
) -> bool:
    """Insert a processed event and update its raw event status atomically."""

    query = """
        INSERT INTO processed_events (
            event_id,
            event_type,
            event_timestamp,
            schema_version,
            customer_id,
            email,
            product_id,
            order_id,
            amount,
            currency,
            source_raw_event_id
        )
        VALUES (
            %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s
        )
        ON CONFLICT DO NOTHING
        RETURNING event_id;
    """

    parameters = (
        event["event_id"],
        event["event_type"],
        event["event_timestamp"],
        event["schema_version"],
        event["customer_id"],
        event["email"],
        event["product_id"],
        event["order_id"],
        event["amount"],
        event["currency"],
        event["source_raw_event_id"],
    )

    try:
        with connection.cursor() as cursor:
            cursor.execute(query, parameters)
            inserted = cursor.fetchone() is not None

            status = "processed" if inserted else "duplicate"

            cursor.execute(
                """
                UPDATE raw_events
                SET processing_status = %s
                WHERE id = %s;
                """,
                (status, event["source_raw_event_id"]),
            )

            if cursor.rowcount != 1:
                raise RuntimeError("Could not update raw event processing status")

        connection.commit()
        return inserted

    except Exception:
        connection.rollback()
        raise


def mark_raw_event_rejected(
    connection: psycopg.Connection,
    raw_event_id: int,
) -> None:
    """Mark an invalid raw event as rejected."""

    query = """
        UPDATE raw_events
        SET processing_status = 'rejected'
        WHERE id = %s;
    """

    try:
        with connection.cursor() as cursor:
            cursor.execute(query, (raw_event_id,))

            if cursor.rowcount != 1:
                raise RuntimeError(f"Could not reject raw event {raw_event_id}")

        connection.commit()

    except Exception:
        connection.rollback()
        raise


def fetch_unprocessed_raw_events(
    connection: psycopg.Connection,
    batch_size: int,
) -> list[tuple[int, str]]:
    """Fetch raw events awaiting processing."""

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")

    query = """
        SELECT id, raw_payload
        FROM raw_events
        WHERE processing_status = 'pending'
        ORDER BY id
        LIMIT %s;
    """

    with connection.cursor() as cursor:
        cursor.execute(query, (batch_size,))
        return cursor.fetchall()
