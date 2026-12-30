# StreamForge

**A local-first event streaming data engineering platform.**

StreamForge demonstrates an end-to-end event processing pipeline using Python, Apache Kafka and PostgreSQL. It ingests synthetic e-commerce events, validates event contracts, stores raw events, transforms valid records into analytics-ready data, and runs data quality checks.

The project demonstrates practical data engineering concepts: event-driven ingestion, reliable processing, data validation, idempotent storage, batch transformation, orchestration and automated testing.

## Current MVP

The working MVP supports:

- Synthetic event generation and JSONL file ingestion.
- Event contract validation.
- Publishing valid events to Apache Kafka.
- Consuming Kafka messages and persisting raw events in PostgreSQL.
- Batch transformation into analytics-ready records.
- Rejection and duplicate handling.
- Data quality checks against processed records.
- End-to-end execution through a command-line orchestrator.
- Automated unit tests and code quality checks.

## Architecture

```text
             JSONL Input File
                    |
                    v
             Event Validation
                    |
             +------+------+
             |             |
           Valid         Invalid
             |             |
             v             v
          Apache         Rejected
           Kafka          Count
       commerce.events
             |
             v
       Python Consumer
             |
             v
         PostgreSQL
         raw_events
             |
             v
       Batch Processing
       /      |       \
    Valid  Invalid  Duplicate
      |       |        |
      v       v        v
  Transform  Reject  Track
      |
      v
   processed_events
      |
      v
  Data Quality Checks
      |
      v
  Analytics-ready Data
```

The orchestration CLI coordinates the stages above. The underlying producer, consumer and batch-processing modules can also be run independently.

For detailed architecture and design decisions, see [Architecture](docs/architecture.md).

## Technology Stack

| Component | Technology |
|---|---|
| Language | Python 3.11+ |
| Event streaming | Apache Kafka |
| Raw and processed storage | PostgreSQL |
| Database connectivity | Psycopg |
| Kafka client | kafka-python |
| Local infrastructure | Docker Compose |
| Testing | Pytest |
| Code quality | Ruff |
| CI | GitHub Actions |

## Prerequisites

Install the following before starting:

- Python 3.11 or later
- Docker Desktop or Docker Engine with Docker Compose
- Git

The commands below assume a Git Bash terminal on Windows. Adjust virtual environment activation for other shells.

## Getting Started

### 1. Clone the repository

```bash
git clone <repository-url>
cd StreamForge
```

### 2. Create and activate a virtual environment

```bash
python -m venv .venv
source .venv/Scripts/activate
```

For Linux/macOS:

```bash
source .venv/bin/activate
```

### 3. Install dependencies

```bash
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

### 4. Start the infrastructure

```bash
docker compose -f docker/docker-compose.yml up -d
```

Verify the services:

```bash
docker compose -f docker/docker-compose.yml ps
```

Kafka and PostgreSQL should be running and healthy before executing the pipeline.

### 5. Create the Kafka topic

```bash
docker compose -f docker/docker-compose.yml exec kafka \
  kafka-topics --create \
  --if-not-exists \
  --topic commerce.events \
  --bootstrap-server kafka:9092 \
  --partitions 1 \
  --replication-factor 1
```

Verify the topic:

```bash
docker compose -f docker/docker-compose.yml exec kafka \
  kafka-topics --list --bootstrap-server kafka:9092
```

## Run the Complete Pipeline

The recommended way to execute the MVP is through the orchestration module:

```bash
python -m streamforge.orchestration.pipeline
```

By default, it uses:

| Configuration | Default |
|---|---|
| Input | `examples/events/valid_events.jsonl` |
| Kafka broker | `localhost:29092` |
| Kafka topic | `commerce.events` |
| Batch size | `100` |

### Pipeline Stages

1. **Publish:** Reads the input file, validates events and publishes valid records to Kafka.
2. **Consume:** Reads the published Kafka messages and persists them into PostgreSQL raw storage.
3. **Process:** Processes pending raw events in batches and writes valid transformed records to processed storage.
4. **Quality:** Executes data quality checks against the processed records.

### Custom Execution

The CLI supports the following arguments:

```bash
python -m streamforge.orchestration.pipeline \
  --input examples/events/valid_events.jsonl \
  --bootstrap-servers localhost:29092 \
  --topic commerce.events \
  --batch-size 100
```

To inspect all available arguments:

```bash
python -m streamforge.orchestration.pipeline --help
```

### Important Input-Rejection Behaviour

Invalid input records are rejected during ingestion, while valid records continue through the pipeline.

After processing and quality checks, the CLI exits with code `1` if the input contained rejected records.

Therefore, a non-zero exit code can indicate that the pipeline completed its processing stages but encountered invalid input records.

A rejection during batch processing currently raises a pipeline error immediately.

## Inspect the Data

Connect to PostgreSQL:

```bash
docker compose -f docker/docker-compose.yml exec postgres \
  psql -U streamforge -d streamforge
```

### Check Raw Event Processing Status

```sql
SELECT processing_status, COUNT(*)
FROM raw_events
GROUP BY processing_status
ORDER BY processing_status;
```

### Check Processed Event Distribution

```sql
SELECT event_type, COUNT(*)
FROM processed_events
GROUP BY event_type
ORDER BY event_type;
```

### Inspect Raw Events

```sql
SELECT
    id,
    event_id,
    event_type,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    processing_status,
    ingested_at
FROM raw_events
ORDER BY id DESC
LIMIT 10;
```

### Inspect Transformed Events

```sql
SELECT
    event_id,
    event_type,
    event_timestamp,
    customer_id,
    product_id,
    order_id,
    amount,
    currency,
    source_raw_event_id,
    processed_at
FROM processed_events
ORDER BY processed_at DESC
LIMIT 10;
```

Exit PostgreSQL:

```sql
\q
```

## Testing and Code Quality

Run the complete test suite:

```bash
python -m pytest -v
```

Run Ruff lint checks:

```bash
python -m ruff check .
```

Verify formatting:

```bash
python -m ruff format --check .
```

Apply formatting when needed:

```bash
python -m ruff format .
```

The SF-12 regression verification completed with:

- 70 passing tests.
- Successful Ruff lint checks.
- 30 files passing formatting verification.

## Project Structure

```text
StreamForge/
├── .github/
│   └── workflows/
│       └── ci.yml
├── config/
├── data/
│   ├── raw/
│   └── processed/
├── docker/
│   └── docker-compose.yml
├── docs/
│   ├── architecture.md
│   ├── development-guide.md
│   └── project-roadmap.md
├── examples/
│   └── events/
│       ├── valid_events.jsonl
│       ├── invalid_events.jsonl
│       └── sf12_load_test_1000.jsonl
├── scripts/
├── src/
│   └── streamforge/
│       ├── ingestion/
│       ├── orchestration/
│       ├── processing/
│       ├── quality/
│       ├── schemas/
│       └── storage/
├── tests/
│   ├── unit/
│   └── integration/
├── .dockerignore
├── .env.example
├── .gitignore
├── LICENSE
├── Makefile
├── README.md
└── pyproject.toml
```

## Optional Makefile Shortcuts

The repository includes a Makefile for developers with GNU Make installed.

| Command | Description |
|---|---|
| `make help` | Display available commands |
| `make install` | Install development dependencies |
| `make lint` | Run Ruff lint and format checks |
| `make format` | Format Python files |
| `make test` | Run Pytest |
| `make infra-up` | Start local infrastructure |
| `make infra-down` | Stop local infrastructure |
| `make infra-logs` | Follow infrastructure logs |

These shortcuts are optional. All development and infrastructure operations can also be executed directly using the commands documented above.

## Shutdown

Stop the infrastructure:

```bash
docker compose -f docker/docker-compose.yml down
```

To remove containers and persistent volumes:

```bash
docker compose -f docker/docker-compose.yml down -v
```

**Warning:** `down -v` deletes the persistent Kafka and PostgreSQL volumes, including stored project data.

## Current Limitations and Future Scope

The current MVP is intentionally focused on Python, Kafka, PostgreSQL and local execution.

The following technologies are potential future extensions and are not part of the current implemented MVP:

- Apache Spark / PySpark
- Apache Iceberg and MinIO
- Apache Airflow
- dbt
- FastAPI
- Prometheus and Grafana
- Cloud deployment on AWS or GCP
- Kubernetes

Additional future improvements may include retry handling, dead-letter queues, stronger operational observability and expanded integration testing.

## Documentation

- [Architecture](docs/architecture.md) — system design, data flow and engineering decisions.
- [Development Guide](docs/development-guide.md) — local setup, development commands and operational instructions.
- [Project Roadmap](docs/project-roadmap.md) — milestones, implementation progress and future scope.

## Project Status

StreamForge has progressed beyond its initial infrastructure foundation to a working end-to-end event processing MVP.

The project has demonstrated ingestion through Kafka, raw event persistence, batch transformation, analytics-ready storage and data quality validation, with automated regression coverage.

The next focus is completing and validating the project documentation and demo workflow.

## License

StreamForge is licensed under the Apache License 2.0.
See [LICENSE](LICENSE).