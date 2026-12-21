# StreamForge Architecture

## 1. Purpose

StreamForge is a local-first data engineering project demonstrating a small,
reproducible event-streaming pipeline using open-source technologies.

The MVP focuses on a working end-to-end flow rather than a large technology
stack. It should be easy to run locally, test, understand, and extend.

## 2. MVP architecture

The MVP uses:

- Python for event generation, validation, and processing.
- Apache Kafka for event streaming.
- PostgreSQL for raw and processed event storage.
- Docker Compose for local infrastructure.
- pytest for automated testing.
- SQL for analytics and data quality checks.
- GitHub Actions for continuous integration.

## 3. MVP data flow

```text
Synthetic Event Producer (Python)
              |
              v
       Event Validation
              |
              v
       Kafka Topic
     commerce.events
              |
              v
      Python Consumer
              |
              v
   Validate and Transform
              |
              v
         PostgreSQL
        /           \
       v             v
  Raw Events    Processed Events
       \             /
        v           v
       SQL Analytics and
       Data Quality Checks
```

## 4. Event contract

Events use a JSON envelope with the following fields:

| Field | Description |
|---|---|
| event_id | Unique identifier for the event |
| event_type | Type of business event |
| event_timestamp | Event timestamp in ISO 8601 UTC format |
| schema_version | Version of the event contract |
| payload | Event-specific JSON object |

Initial event examples can represent e-commerce activities such as
customer registration, product views, and purchases.

## 5. Processing responsibilities

### Producer

- Generate synthetic business events.
- Create the standard JSON event envelope.
- Validate required envelope fields.
- Publish valid events to Kafka topic `commerce.events`.

### Kafka

- Receive and retain events for consumption.
- Use a single-node local KRaft configuration for the MVP.

### Consumer

- Read events from Kafka.
- Validate the envelope and event-specific payload.
- Transform valid events into a normalized representation.
- Persist the original event and processed representation in PostgreSQL.
- Commit Kafka offsets only after the database transaction succeeds.

### PostgreSQL

Maintain two logical data layers:

- Raw events: retain the original event JSON for traceability.
- Processed events: store normalized fields for SQL analytics.

The `event_id` must be unique in the relevant storage layer to support
idempotent processing.

## 6. Delivery and failure handling

The MVP uses at-least-once message delivery with an idempotent database sink.

It does not claim exactly-once processing.

The consumer should commit an offset only after successful database
persistence. Reprocessing an event must not create duplicate records.

Invalid events should be rejected and logged. Automated tests should cover
invalid events and database failure scenarios.

A dedicated dead-letter queue and advanced retry framework are deferred.

## 7. Local connectivity

When applications run directly on the host:

- Kafka: `localhost:29092`
- PostgreSQL: `localhost:5432`

When applications run inside the Docker Compose network:

- Kafka: `kafka:9092`
- PostgreSQL: `postgres:5432`

Credentials and local configuration should be provided through environment
variables. Do not commit real credentials.

## 8. Docker services

The MVP requires only:

- Apache Kafka
- PostgreSQL

Docker Compose provides local service startup, health checks, persistent
named volumes, and configuration.

## 9. Testing and verification

The MVP should include:

- Unit tests for event creation and validation.
- Unit tests for transformation logic.
- Consumer and producer integration tests where practical.
- Tests for duplicate event handling.
- Tests for invalid event rejection.
- End-to-end verification that a produced event reaches PostgreSQL.
- SQL checks for record counts, required fields, and uniqueness.

## 10. Explicit MVP exclusions

The following are not required for the first MVP:

- Apache Spark or PySpark
- Apache Iceberg
- MinIO or other object storage
- Apache Airflow
- dbt
- Kafka Connect
- Schema Registry
- FastAPI or other API services
- Prometheus and Grafana
- Kubernetes
- Cloud deployment on AWS or GCP
- Advanced dashboards and monitoring

These technologies can be considered in later extensions after the core
pipeline is working.

## 11. MVP completion proof

The MVP is complete when a developer can:

1. Start Kafka and PostgreSQL using Docker Compose.
2. Generate a valid synthetic event using Python.
3. Publish the event to Kafka.
4. Consume, validate, and transform the event using Python.
5. Persist raw and processed records in PostgreSQL.
6. Verify the results using SQL.
7. Run automated tests successfully.

The primary success criterion is a reproducible
producer -> Kafka -> consumer -> PostgreSQL pipeline.
