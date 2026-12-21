# StreamForge Project Roadmap

## Project objective

Build a local-first, open-source event-streaming data engineering platform
that demonstrates event ingestion, processing, storage, and analytics.

The first MVP should be achievable within approximately 10–20 hours of
focused implementation.

## Phase 0 — Repository and environment foundation

Status: Foundation setup

- [x] Create and initialize the GitHub repository.
- [x] Establish the initial project structure.
- [x] Add Python project configuration.
- [x] Add Docker Compose configuration.
- [x] Set up the local development environment.
- [x] Verify Python, Git, Docker, and Docker Compose availability.

## Phase 1 — Finalize MVP architecture and scope

Status: SF-06

- [x] Confirm the minimum end-to-end pipeline.
- [x] Select Python, Kafka, and PostgreSQL as the core implementation stack.
- [x] Define the JSON event envelope.
- [x] Define producer and consumer responsibilities.
- [x] Define raw and processed PostgreSQL storage.
- [x] Agree on at-least-once delivery and idempotent persistence.
- [x] Defer optional technologies and infrastructure.
- [x] Document and verify the approved architecture.
- [x] Verify the roadmap against the agreed MVP scope.

Exit criteria:

The architecture and roadmap clearly describe a small, testable,
end-to-end event-streaming pipeline without unnecessary services.

## Phase 2 — Local infrastructure

Status: SF-07

- [ ] Review Docker Compose configuration.
- [ ] Start Kafka and PostgreSQL.
- [ ] Verify container health.
- [ ] Verify host and container connectivity.
- [ ] Verify persistent volumes.
- [ ] Test clean stop and restart.
- [ ] Document local configuration and connection details.

Exit criteria:

Kafka and PostgreSQL start reliably and remain healthy using Docker Compose.

## Phase 3 — Event contract and producer

Status: Planned

- [ ] Implement the event envelope.
- [ ] Implement synthetic e-commerce event generation.
- [ ] Validate required event fields.
- [ ] Add producer configuration.
- [ ] Publish events to `commerce.events`.
- [ ] Add unit tests.

Exit criteria:

The Python producer publishes valid events to Kafka.

## Phase 4 — Consumer and transformation

Status: Planned

- [ ] Implement Kafka consumer configuration.
- [ ] Consume events from `commerce.events`.
- [ ] Validate incoming events.
- [ ] Implement transformation into a normalized record.
- [ ] Handle invalid events.
- [ ] Add consumer and transformation tests.

Exit criteria:

The consumer reliably reads, validates, and transforms events.

## Phase 5 — PostgreSQL storage

Status: Planned

- [ ] Create the raw events table.
- [ ] Create the processed events table.
- [ ] Implement database connection management.
- [ ] Persist original event JSON.
- [ ] Persist normalized records.
- [ ] Add unique event ID constraints.
- [ ] Implement transactional persistence.
- [ ] Test duplicate event handling.

Exit criteria:

Valid events are stored in raw and processed tables without duplicate
records during reprocessing.

## Phase 6 — End-to-end pipeline verification

Status: Planned

- [ ] Run producer, Kafka, consumer, and PostgreSQL together.
- [ ] Verify an event reaches both storage layers.
- [ ] Verify data using SQL queries.
- [ ] Run automated tests.
- [ ] Test invalid event handling.
- [ ] Test database failure and safe message reprocessing.
- [ ] Document the complete local execution process.

Exit criteria:

A developer can reproduce the complete event-to-database pipeline locally.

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
