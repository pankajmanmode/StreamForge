# StreamForge Architecture

## 1. Purpose

StreamForge is a local-first data engineering project demonstrating a small,
reproducible event-streaming pipeline using open-source technologies.

The MVP focuses on a working end-to-end flow rather than a large technology
stack. It should be easy to run locally, test, understand, and extend.

## 2. MVP architecture

The MVP uses:

- Python for event generation, validation, ingestion, and batch processing.
- Apache Kafka for event streaming.
- PostgreSQL for raw and processed event storage.
- Docker Compose for local infrastructure.
- pytest for automated testing.
- SQL for analytics and data quality checks.
- GitHub Actions for continuous integration.

## 3. MVP data flow

```text
                 Pipeline Orchestrator (Python CLI)
                              |
                              v
                     1. PUBLISH EVENTS
                              |
                      Synthetic Producer
                              |
                       Event Validation
                         /         \
                      Valid       Invalid
                        |            |
                        v            v
                 Kafka Topic     Input Rejected
              commerce.events
                        |
                        v
                     2. CONSUME
                        |
                   Python Consumer
                        |
                        v
               PostgreSQL: raw_events
                        |
                        v
                    3. TRANSFORM
                        |
               Python Batch Processor
                        |
                 Parse / Validate
                    /       \
                 Valid     Invalid
                   |          |
                   v          v
              Transform   Mark Rejected
                   |
                   v
            Check Uniqueness
                /       \
             New       Duplicate
              |            |
              v            v
          Processed     Duplicate
              |
              v
    PostgreSQL: processed_events
              |
              v
             4. DATA QUALITY
              |
       Seven Quality Checks
              |
              v
       Quality Check Results
              |
              v
        SQL Analytics (manual)
```

The Kafka consumer and batch processor are separate modules with distinct responsibilities. When the complete pipeline is executed through the orchestration CLI, these stages run sequentially within the same Python process. They can also be executed independently for development and troubleshooting.
The consumer is responsible for durable raw ingestion. The batch processor
reads pending rows from PostgreSQL, validates and transforms them, and writes
analytics-ready records.

## 4. Event contract

StreamForge events use a versioned JSON envelope.

### 4.1 Standard event envelope

| Field | Type | Required | Description |
|---|---|---|---|
| event_id | String (UUID) | Yes | Globally unique event identifier |
| event_type | String | Yes | Supported business event type |
| event_timestamp | String | Yes | ISO 8601 UTC timestamp ending in Z |
| schema_version | String | Yes | Event contract version, initially 1.0 |
| payload | JSON object | Yes | Event-specific business data |

### 4.2 Supported event types

| Event type | Required payload fields |
|---|---|
| customer_registered | customer_id, email |
| product_viewed | customer_id, product_id |
| order_created | order_id, customer_id, amount, currency |

Additional payload fields may be included for future extensions, but
the required fields must always be present.

For order_created:
- amount must be a positive number.
- currency must be a three-letter uppercase code, such as INR.

### 4.3 Timestamp convention

Event timestamps must:
- Follow ISO 8601 format.
- Represent UTC.
- End with the Z suffix.

Example: `2026-12-25T10:10:00Z`

The event timestamp represents when the business event occurred, not
when the consumer or batch processor processed it.

### 4.4 Schema versioning

The initial contract version is `1.0`.

The schema_version field is included in every event so that future
contract changes can be identified and handled explicitly.

Breaking changes should introduce a new contract version rather than
silently changing the meaning of existing fields.

### 4.5 Sample records

Valid and invalid examples are maintained in:

- `examples/events/valid_events.jsonl`
- `examples/events/invalid_events.jsonl`

Each JSONL line represents one independent event record.

The Python event model validates the envelope and required
event-specific payload fields.

## 5. Processing Responsibilities

### Pipeline Orchestrator

- Continue processing valid input records even when some input records are rejected.
- Return a non-zero exit code when input records were rejected, even if the remaining pipeline stages complete successfully.
- Raise a pipeline error when batch processing rejects stored raw events or a data-quality check fails.

The orchestration CLI is the entry point for executing the complete StreamForge pipeline.

It coordinates four sequential stages:

1. **Publish:** Validate input events and publish valid records to Kafka.
2. **Consume:** Consume the published messages and persist them in PostgreSQL.
3. **Transform:** Process pending raw events in batches and store normalized records.
4. **Validate:** Execute data-quality checks against processed records.

The orchestrator also:

- Accepts configurable input file, Kafka bootstrap servers, topic, and batch size.
- Verifies that the expected number of published messages is consumed.
- Continues batch processing until no pending records remain.
- Reports pipeline execution results and raises errors when a stage fails.

### Producer

- Generate synthetic business events.
- Create the standard JSON event envelope.
- Validate required envelope fields.
- Publish valid events to Kafka topic `commerce.events`.
- Reject invalid input records before publication.

### Kafka

- Receive and retain events for consumption.
- Use a single-node local KRaft configuration for the MVP.

### Kafka Consumer

- Read events from Kafka topic `commerce.events`.
- Persist the original event JSON and Kafka metadata in `raw_events`.
- Commit Kafka offsets only after the database insert succeeds.
- Avoid duplicate raw records using the Kafka topic, partition, and offset uniqueness constraint.

### Batch Processor

- Fetch only raw events with `processing_status = 'pending'`.
- Parse the stored JSON payload.
- Validate the event using the shared `Event` contract.
- Flatten event-specific payload fields into a normalized record.
- Convert event timestamps to timezone-aware Python datetimes.
- Convert order amounts to `Decimal`.
- Insert valid records into `processed_events`.
- Mark invalid records as `rejected` and continue processing the batch.
- Mark successfully inserted records as `processed`.
- Mark records that conflict with processed-table uniqueness constraints as `duplicate`.

### Data Quality Checks

The quality module validates the structure and contents of `processed_events`.

It performs seven checks:

| Check | Validation |
|---|---|
| missing_required_columns | Expected database columns exist |
| null_required_fields | Mandatory event fields are not NULL |
| missing_event_fields | Required fields for each event type are populated |
| invalid_event_definitions | Event types are supported and schema version is `1.0` |
| invalid_order_values | Order amounts are positive and currency codes contain three uppercase letters |
| duplicate_event_ids | No duplicate event IDs exist |
| duplicate_source_references | No duplicate source raw-event references exist |

Each check returns a violation count. A zero count indicates that the check passed.

The quality assertion raises `QualityCheckError` when one or more checks report violations.

### PostgreSQL

Maintain two logical data layers:

- **Raw events:** retain the original event JSON and Kafka metadata for traceability.
- **Processed events:** store normalized fields for SQL analytics.

The `processed_events` table includes the source raw-event ID, linked to `raw_events(id)`, so a processed record can be traced to its original input.

### 5.1 Processing Status Values

The `raw_events.processing_status` column uses these values:

| Status | Meaning |
|---|---|
| pending | Raw event has not yet been handled by the batch processor |
| processed | A normalized record was inserted successfully |
| rejected | JSON parsing or event validation failed |
| duplicate | A processed-table uniqueness conflict prevented insertion |

The batch processor selects only pending records. A subsequent run therefore does not fetch records already marked processed, rejected, or duplicate.

## 6. Delivery and failure handling

The Kafka ingestion stage uses at-least-once message delivery with an
idempotent PostgreSQL raw-event sink. It does not claim exactly-once processing.

The consumer commits an offset only after the raw event database operation
succeeds. Re-delivery of the same Kafka position does not create another raw
record because `(kafka_topic, kafka_partition, kafka_offset)` is unique.

The batch processor uses a database transaction for the processed-record
insert and corresponding raw status update. If that database operation fails,
the transaction is rolled back and the error is propagated.

Invalid JSON and invalid event contracts are marked rejected. The processor
continues with the remaining records in the batch. Rejected records remain in
the raw table for investigation.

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

The MVP includes or should include:

- Unit tests for event creation and validation.
- Unit tests for producer and consumer behavior.
- Unit tests for transformation logic.
- Unit tests for PostgreSQL storage and transaction handling.
- Unit tests for batch processing, invalid-event rejection, and duplicate
  handling.
- End-to-end verification that produced events reach raw and processed
  PostgreSQL tables.
- SQL checks for event counts, customer activity, revenue, and data quality.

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
2. Generate valid synthetic events using Python.
3. Publish events to Kafka topic `commerce.events`.
4. Consume Kafka messages and persist their original payloads in
   `raw_events`.
5. Run the Python batch processor to validate and transform pending raw events.
6. Persist normalized records in `processed_events`.
7. Verify event counts and business aggregates using SQL.
8. Run the automated test suite successfully.

The primary success criterion is a reproducible
producer -> Kafka -> consumer -> raw PostgreSQL -> batch processor ->
processed PostgreSQL -> SQL analytics pipeline.
