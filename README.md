# StreamForge

StreamForge is an open-source, local-first platform for demonstrating an end-to-end
event streaming data engineering pipeline. This repository is the initial development
foundation: it provides a Python package layout, local infrastructure configuration,
documentation, test tooling, and CI. The streaming application itself is not implemented yet.

## Objectives

- Demonstrate event-driven ingestion.
- Demonstrate real-time event processing.
- Provide data validation and transformation foundations.
- Define structured storage boundaries.
- Use reliable, testable pipeline components.
- Support containerized local development.

The intended initial use case covers synthetic e-commerce events:
customer registration, product views, add-to-cart events, purchases, and payment events.

## Architecture overview

The initial architecture separates concerns into:

- `ingestion`: future interfaces for receiving and publishing events.
- `processing`: future validation and transformation logic.
- `storage`: future structured data persistence.
- `schemas`: future event contracts.
- `common`: small shared support code.

Local infrastructure currently consists of Apache Kafka in KRaft mode and PostgreSQL.
Kafka runs without Zookeeper. No producers, consumers, database operations, or
application processing pipeline are included in this foundation.

See [Architecture](docs/architecture.md) for the component responsibilities and
planned MVP boundaries.

## Technology stack

### MVP

- Python 3.11+
- Apache Kafka
- PostgreSQL
- Docker and Docker Compose
- Pytest
- Ruff

Apache Spark/PySpark, Apache Iceberg, Apache Airflow, dbt Core, FastAPI,
Prometheus, and Grafana are roadmap items and are not implemented or configured here.

## Repository structure

```text
.
├── .github/workflows/       CI workflow
├── config/                  External configuration placeholders
├── data/raw/                Raw local data placeholders
├── data/processed/          Processed local data placeholders
├── docs/                    Architecture and development documentation
├── docker/                  Local infrastructure Compose file
├── scripts/                 Future project automation
├── src/streamforge/         Python src-layout package
├── tests/unit/              Unit tests
├── tests/integration/       Integration tests
├── Makefile                 Common development commands
└── pyproject.toml           Package and tool configuration
```

## Prerequisites

- Python 3.11 or newer
- Docker Engine with Docker Compose
- Make (optional; commands can be run directly)

## Local setup

Create an isolated environment and install the project:

```bash
python -m venv .venv
# Windows PowerShell
.venv\Scripts\Activate.ps1
# Linux/macOS
# source .venv/bin/activate

python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

Copy the example environment file if you need to customize local values:

```bash
cp .env.example .env
```

On Windows PowerShell, use `Copy-Item .env.example .env`.
Docker Compose defaults are suitable for local development; do not commit `.env`.

Start local infrastructure:

```bash
docker compose -f docker/docker-compose.yml up -d
docker compose -f docker/docker-compose.yml ps
```

Stop infrastructure while retaining volumes:

```bash
docker compose -f docker/docker-compose.yml down
```

Remove the local containers and volumes with:

```bash
docker compose -f docker/docker-compose.yml down -v
```

## Development workflow

Run the checks used by CI:

```bash
python -m ruff check .
python -m ruff format --check .
python -m pytest
```

Format source and tests:

```bash
python -m ruff format .
```

The Makefile provides shortcuts:

```text
make install
make lint
make format
make test
make infra-up
make infra-down
make infra-logs
```

## Roadmap

The MVP roadmap is documented in [Project roadmap](docs/project-roadmap.md).
Future technologies are intentionally excluded from the initial foundation.

## License

StreamForge is licensed under the Apache License 2.0. See [LICENSE](LICENSE).
