.PHONY: help install lint format test infra-up infra-down infra-logs

help:
	@echo "StreamForge development commands:"
	@echo "  make install    Install the project with development dependencies"
	@echo "  make lint       Run Ruff lint and format checks"
	@echo "  make format     Format Python files"
	@echo "  make test       Run Pytest"
	@echo "  make infra-up   Start local infrastructure"
	@echo "  make infra-down Stop local infrastructure"
	@echo "  make infra-logs Follow local infrastructure logs"

install:
	python -m pip install --upgrade pip
	python -m pip install -e ".[dev]"

lint:
	python -m ruff check .
	python -m ruff format --check .

format:
	python -m ruff format .

test:
	python -m pytest

infra-up:
	docker compose --env-file .env.example -f docker/docker-compose.yml up -d

infra-down:
	docker compose --env-file .env.example -f docker/docker-compose.yml down

infra-logs:
	docker compose --env-file .env.example -f docker/docker-compose.yml logs -f
