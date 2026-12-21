# Development guide

## Environment setup

StreamForge requires Python 3.11+ and Docker with Docker Compose.

```bash
python -m venv .venv
# Windows PowerShell
.venv\Scripts\Activate.ps1
# Linux/macOS
# source .venv/bin/activate

python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

Use `.env.example` as a reference for local infrastructure variables. Copy it to
`.env` only when local overrides are needed. `.env` is ignored and must not contain
real secrets or credentials intended for sharing.

## Local infrastructure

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

Use `down -v` only when you intentionally want to remove the local Kafka and
PostgreSQL volumes.

## Quality checks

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

## Repository conventions

- Keep source code in `src/streamforge`.
- Keep business logic independent from infrastructure details where practical.
- Put unit tests under `tests/unit` and integration tests under `tests/integration`.
- Use environment variables for credentials and connection settings.
- Do not commit secrets or local data.
- Do not add pipeline behavior in this foundation unless it is part of the requested
  repository scope.

## CI

GitHub Actions checks out the repository, installs the `dev` extras, runs Ruff,
and runs Pytest on Python 3.11.

## Infrastructure reference

### Service endpoints

| Service | Host endpoint | Docker network endpoint |
|---|---|---|
| Kafka | localhost:29092 | kafka:9092 |
| PostgreSQL | localhost:5432 | postgres:5432 |

Kafka uses KRaft mode and does not require Zookeeper.

### Persistent volumes

| Volume | Container mount |
|---|---|
| docker_kafka-data | /var/lib/kafka/data |
| docker_postgres-data | /var/lib/postgresql/data |

Docker Compose retains these volumes when containers are stopped with `down`.
Use `down -v` only when intentionally deleting local data.

### Environment variables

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

Docker Compose loads `.env` automatically when it exists in the project
working directory. Keep `.env` out of version control.
