# StreamForge Project Roadmap

## Project objective

Build a local-first, open-source event-streaming data engineering platform
that demonstrates event ingestion, processing, storage, and analytics.

The first MVP was scoped for approximately 10–20 hours of focused
implementation. Actual effort may vary with debugging and verification.

## Phase 0 — Repository and environment foundation

Status: Complete

- [x] Create and initialize the GitHub repository.
- [x] Establish the initial project structure.
- [x] Add Python project configuration.
- [x] Add Docker Compose configuration.
- [x] Set up the local development environment.
- [x] Verify Python, Git, Docker, and Docker Compose availability.

## Phase 1 — Finalize MVP architecture and scope (SF-06)

Status: Complete

- [x] Confirm the minimum end-to-end pipeline.
- [x] Select Python, Kafka, and PostgreSQL as the core implementation stack.
- [x] Define the JSON event envelope.
- [x] Define producer and consumer responsibilities.
- [x] Define raw and processed PostgreSQL storage.
- [x] Agree on at-least-once delivery and idempotent persistence.
- [x] Defer optional technologies and infrastructure.
- [x] Document and verify the approved architecture.
- [x] Verify the roadmap against the agreed MVP scope.

Exit criteria: The architecture and roadmap describe a small, testable,
end-to-end event-streaming pipeline without unnecessary services.

## Phase 2 — Local infrastructure (SF-07)

Status: Complete

- [x] Review Docker Compose configuration.
- [x] Start Kafka and PostgreSQL.
- [x] Verify container health.
- [x] Verify host and container connectivity.
- [x] Verify persistent volumes.
- [x] Test clean stop and restart.
- [x] Document local configuration and connection details.

Exit criteria: Kafka and PostgreSQL start reliably and remain healthy using
Docker Compose.

## Phase 3 — Event contract and producer (SF-08)

Status: Complete

- [x] Implement the event envelope.
- [x] Implement synthetic e-commerce event generation.
- [x] Validate required event fields.
- [x] Add producer configuration.
- [x] Publish events to `commerce.events`.
- [x] Add unit tests.

Exit criteria: The Python producer publishes valid events to Kafka.

## Phase 4 — Kafka consumer and raw ingestion (SF-09)

Status: Complete

- [x] Implement Kafka consumer configuration.
- [x] Consume events from `commerce.events`.
- [x] Persist original event JSON and Kafka metadata in PostgreSQL.
- [x] Commit Kafka offsets only after successful database persistence.
- [x] Handle duplicate Kafka positions through a uniqueness constraint.
- [x] Add consumer and storage unit tests.
- [x] Verify live Kafka-to-PostgreSQL ingestion.

Exit criteria: Kafka messages are durably stored in `raw_events`, and offsets
are committed only after successful persistence.

## Phase 5 — Transformation and analytics-ready storage (SF-10)

Status: Implementation and live verification complete; final documentation
and Git commit pending.

- [x] Add processing status to `raw_events`.
- [x] Create the `processed_events` table.
- [x] Fetch pending raw events in configurable batches.
- [x] Parse and validate raw JSON using the shared event contract.
- [x] Transform all three supported event types into normalized records.
- [x] Convert event timestamps and monetary amounts to suitable Python types.
- [x] Persist processed records and update raw status transactionally.
- [x] Mark invalid events as rejected without stopping the remaining batch.
- [x] Handle processed-table uniqueness conflicts.
- [x] Add unit tests for transformation, storage, and batch processing.
- [x] Verify the live batch processor against PostgreSQL.
- [x] Verify event distribution, revenue, and customer activity with SQL.
- [x] Verify a repeat batch run does not fetch already-handled records.
- [ ] Review and commit the final documentation and implementation changes.

Exit criteria: Pending raw events are transformed into analytics-ready
PostgreSQL records, invalid events are retained and marked rejected, and SQL
queries can verify the resulting business data.

## Phase 6 — MVP end-to-end sign-off

Status: Pending final consolidated verification

- [ ] Re-run the complete producer-to-analytics workflow from a documented
      local starting state.
- [ ] Verify raw and processed table contents.
- [ ] Run the complete automated test suite and quality checks.
- [ ] Verify invalid-event handling in the integrated workflow.
- [ ] Review database failure and safe reprocessing behavior.
- [ ] Confirm documentation matches the final implementation.
- [ ] Record final MVP evidence and sign-off.

Exit criteria: A developer can reproduce the complete event-to-database
pipeline locally and verify its output using SQL.

## Future extensions — Outside the first MVP

Consider these only after the first MVP is complete:

- PySpark for distributed processing.
- Apache Iceberg for lakehouse table management.
- MinIO for object storage.
- Apache Airflow for orchestration.
- dbt for analytics transformations.
- FastAPI for exposing data through APIs.
- Prometheus and Grafana for monitoring.
- Cloud deployment on AWS or GCP.
- Kubernetes for container orchestration.

## Scope control

The first MVP is intentionally limited to Python, Kafka, PostgreSQL,
Docker Compose, SQL, pytest, and GitHub Actions.

Do not introduce additional infrastructure or frameworks unless a
demonstrated MVP requirement cannot be met with the existing stack.
