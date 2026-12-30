# Development Guide

## Environment Setup

StreamForge requires Python 3.11+ and Docker with Docker Compose.

```bash
python -m venv .venv

# Git Bash on Windows
source .venv/Scripts/activate

# Linux/macOS
# source .venv/bin/activate

python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

Use `.env.example` as a reference for local infrastructure variables. Copy it to `.env` only when local overrides are needed. `.env` is ignored and must not contain real secrets or credentials intended for sharing.

## Local Infrastructure

Start the services:

```bash
docker compose -f docker/docker-compose.yml up -d
```

Check health and running containers:

```bash
docker compose -f docker/docker-compose.yml ps
```

Stop the services:

```bash
docker compose -f docker/docker-compose.yml down
```

Use `down -v` only when you intentionally want to remove the local Kafka and PostgreSQL volumes.

## Event Processing Workflow

Run commands from the repository root with the project virtual environment activated.

### Recommended: Run the Complete Pipeline

The orchestration CLI executes the complete event-processing workflow:

1. **Publish** — Read and validate input JSONL records, then publish valid events to Kafka.
2. **Consume** — Read the published Kafka messages and persist them in PostgreSQL `raw_events`.
3. **Transform** — Process pending raw events in batches and write analytics-ready records to `processed_events`.
4. **Validate** — Run data-quality checks against the processed data.

Run with default settings:

```bash
python -m streamforge.orchestration.pipeline
```

Default configuration:

| Option | Default |
|---|---|
| Input file | `examples/events/valid_events.jsonl` |
| Kafka bootstrap servers | `localhost:29092` |
| Kafka topic | `commerce.events` |
| Batch size | `100` |

Override the defaults when required:

```bash
python -m streamforge.orchestration.pipeline \
  --input examples/events/valid_events.jsonl \
  --bootstrap-servers localhost:29092 \
  --topic commerce.events \
  --batch-size 100
```

View available options:

```bash
python -m streamforge.orchestration.pipeline --help
```

**Input rejection behaviour:** Invalid input records are rejected before publication. The pipeline continues processing valid records and runs quality checks, but returns a non-zero exit code if input records were rejected.

Review the pipeline summary and logs to distinguish input rejections from processing or infrastructure failures.

### Individual Commands

The following commands are useful when developing, debugging, or testing individual pipeline stages.

#### 1. Publish Events

```bash
python -m streamforge.ingestion.producer
```

The producer validates generated event envelopes and publishes valid events to the Kafka topic `commerce.events`.

#### 2. Consume Events into PostgreSQL

```bash
python -m streamforge.ingestion.consumer --max-messages 3
```

The consumer reads Kafka messages and stores their original JSON payloads and Kafka metadata in the PostgreSQL `raw_events` table. It commits Kafka offsets only after the corresponding database operation succeeds.

The default maximum is three messages. Use `--max-messages 0` for continuous consumption.

#### 3. Transform Pending Events

```bash
python -m streamforge.processing.batch --batch-size 100
```

The batch processor selects up to 100 rows whose `processing_status` is `pending`. It parses and validates each event, flattens its payload into an analytics-ready record, and inserts valid records into `processed_events`.

Invalid events are marked `rejected`. Successful inserts are marked `processed`. Processed-table uniqueness conflicts are counted as `duplicate`.

The processor logs a summary containing fetched, processed, rejected, and duplicate counts.

Running the batch command again does not fetch rows already marked processed, rejected, or duplicate.

### Inspect Raw and Processed Records

Inspect raw event statuses:

```bash
docker compose -f docker/docker-compose.yml exec postgres psql -U streamforge -d streamforge -c "SELECT processing_status, COUNT(*) FROM raw_events GROUP BY processing_status ORDER BY processing_status;"
```

Inspect processed event types:

```bash
docker compose -f docker/docker-compose.yml exec postgres psql -U streamforge -d streamforge -c "SELECT event_type, COUNT(*) AS total_events FROM processed_events GROUP BY event_type ORDER BY event_type;"
```

Calculate order revenue and average order value:

```bash
docker compose -f docker/docker-compose.yml exec postgres psql -U streamforge -d streamforge -c "SELECT currency, COUNT(*) AS order_count, SUM(amount) AS total_revenue, AVG(amount) AS average_order_value FROM processed_events WHERE event_type = 'order_created' GROUP BY currency;"
```

Summarize customer activity and spend:

```bash
docker compose -f docker/docker-compose.yml exec postgres psql -U streamforge -d streamforge -c "SELECT customer_id, COUNT(*) AS total_events, COUNT(*) FILTER (WHERE event_type = 'order_created') AS orders, SUM(amount) FILTER (WHERE event_type = 'order_created') AS total_spend FROM processed_events GROUP BY customer_id;"
```

## Quality Checks

Run Ruff linting and formatting checks:

```bash
python -m ruff check .
python -m ruff format --check .
```

Format Python files:

```bash
python -m ruff format .
```

Run tests:

```bash
python -m pytest
```

## Repository Conventions

- Keep source code in `src/streamforge`.
- Keep business logic independent from infrastructure details where practical.
- Put unit tests under `tests/unit` and integration tests under `tests/integration`.
- Use environment variables for credentials and connection settings.
- Do not commit secrets or local data.
- Keep the MVP limited to the approved Python, Kafka, PostgreSQL, Docker Compose, and SQL stack unless a demonstrated requirement justifies an extension.

## CI

GitHub Actions checks out the repository, installs the `dev` extras, runs Ruff, and runs Pytest on Python 3.11.

## Infrastructure Reference

### Service Endpoints

| Service | Host endpoint | Docker network endpoint |
|---|---|---|
| Kafka | localhost:29092 | kafka:9092 |
| PostgreSQL | localhost:5432 | postgres:5432 |

Kafka uses KRaft mode and does not require Zookeeper.

### Persistent Volumes

| Volume | Container mount |
|---|---|
| docker_kafka-data | /var/lib/kafka/data |
| docker_postgres-data | /var/lib/postgresql/data |

Docker Compose retains these volumes when containers are stopped with `down`.

Use `down -v` only when intentionally deleting local data.

### Environment Variables

The `.env.example` file documents the available configuration:

| Variable | Purpose |
|---|---|
| KAFKA_HOST | Kafka host |
| KAFKA_PORT | Kafka host port |
| KAFKA_CLUSTER_ID | Kafka cluster identifier |
| POSTGRES_HOST | PostgreSQL host |
| POSTGRES_PORT | PostgreSQL host port |
| POSTGRES_DB | Database name |
| POSTGRES_USER | Database user |
| POSTGRES_PASSWORD | Local database password |

Docker Compose loads `.env` automatically when it exists in the project working directory. Keep `.env` out of version control.