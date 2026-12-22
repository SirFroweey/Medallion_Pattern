PYTHON ?= uv run --frozen python
TENANT ?= aws_demo
.DEFAULT_GOAL := help

.PHONY: help install hooks lint format typecheck test coverage quality check demo airflow charts clean

help: ## Show these targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-10s %s\n", $$1, $$2}'

install: ## Create .venv with uv from uv.lock (dev and dbt groups)
	uv sync --frozen

hooks: install ## Install the pre-commit hooks (ruff, mypy, gitleaks, quality gate)
	uv run --frozen pre-commit install

lint: ## Run every pre-commit hook on all files
	uv run --frozen pre-commit run --all-files

format: ## Format and auto-fix with ruff
	uv run --frozen ruff format .
	uv run --frozen ruff check --fix .

typecheck: ## Type-check with mypy
	uv run --frozen mypy

test: ## Run the test suite (uv puts the venv's dbt on PATH, so the dbt integration tests run too)
	uv run --frozen pytest

coverage: ## Run the tests with a coverage report (fails under the floor in pyproject.toml)
	uv run --frozen pytest --cov --cov-report=term

quality: ## Rate uncommitted changes LOW/MEDIUM/HIGH
	sh tools/quality_gate/run.sh report

check: lint typecheck coverage ## Everything CI runs

demo: ## Run the SQL demo tenant end to end in Docker
	docker compose run --build --rm pipeline --tenant demo

airflow: ## Start Airflow locally on http://localhost:8080
	docker compose --profile airflow up --build -d airflow

# Download the tenant's latest dbt quality boards from S3 to data/charts/<tenant>/. Needs boto3 and AWS credentials.
charts: ## Download the latest dbt quality boards from S3 (TENANT=aws_demo)
	$(PYTHON) -m pipeline.charts --tenant $(TENANT)

clean: ## Remove caches and build artifacts
	rm -rf .pytest_cache .mypy_cache .ruff_cache .coverage htmlcov coverage.xml
	find . -name __pycache__ -type d -prune -not -path './.venv/*' -exec rm -rf {} +
