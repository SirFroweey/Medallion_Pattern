# Customer Orders Pipeline

A small Docker Compose project that reads joined SQL rows or equivalent rows from a JSON API, organizes them into customer records, and publishes a summary in PostgreSQL. The source is synthetic and comes with the project. Everything runs locally with Docker Engine and Compose, or a compatible local setup. Pulling the public images and Python packages requires internet access. The project needs no API key, cloud account, or credit card.

## Run directly

Copy `.env.example` to `.env` and choose a login for the local PostgreSQL container. Git ignores `.env`. Then, from the project directory:

```sh
docker compose run --build --rm pipeline --tenant demo
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d demo -c "SELECT tenant_id, customer_id, order_count, total_spent FROM gold.customer_summary ORDER BY tenant_id, customer_id;"'
```

The seed should produce two customers. Customer 1 has two distinct orders totaling 4,000 cents. Customer 2 has no orders and a zero total. The demo source declares complete snapshots. Rerunning it merges Gold and removes missing rows in one transaction.

## Run with Airflow

```sh
docker compose --profile airflow up --build -d airflow
docker compose logs airflow
```

Once Airflow is ready, use the local credentials from its startup logs at <http://localhost:8080>. Enable and trigger `customer_orders_demo` for SQL or `customer_orders_api_demo` for the gateway fixture, or `customer_orders_public_api_demo` for live synthetic data from DummyJSON. Run one entry point at a time for the same tenant because both use its snapshot files.

## Tenant configuration

Airflow discovers `tenants/*/config.json` and creates one DAG per file. The included `tenants/demo/config.json` contains the tenant ID, a description, an `objects` list, and the name of the environment variable used for the gold connection.

To add a tenant, copy `tenants/demo/config.json` into `tenants/<tenant-id>/config.json` and set `tenantId` to match the folder name. Set `goldDbSecretName` to the environment variable holding the PostgreSQL connection string.

Configure each entry in `objects` with an `objectId` and a `source`.

- **SQL:** Set `source.type` to `sql`, `dialect` to `postgresql` or `sqlite`, `dbSecretName` to the connection variable, and `queryFile` to a filename under the tenant’s `sql/` folder. PostgreSQL expects a DSN. SQLite expects a path to an existing database mounted in the container. Extract templates can use placeholders such as `{table}` and `{order_column}`. Provide their names in `source.identifiers`. The adapter quotes each identifier and binds filter values separately.
- **API:** Set `source.type` to `api` and set `apiSource` to an integration name. The pipeline calls the [internal source API](api-gateway/README.md), which owns provider URLs, credentials, and adapters. Try the bundled fixture with `docker compose run --build --rm pipeline --tenant api_demo`, or run with `--tenant public_api_demo` to read the free public DummyJSON API.

With a supported API vendor or SQL schema, onboarding is config-only. Reuse the API provider and add an integration JSON only if the tenant needs its own vendor account or credential. For SQL, reuse the query file and give the tenant its own connection reference. Enable the generated DAG after supplying the referenced connection environment variables. The repo includes onboarding skills for [API tenants](.agents/skills/onboard-api-tenant/SKILL.md) and [SQL tenants](.agents/skills/onboard-sql-tenant/SKILL.md).

All pipeline SQL lives in `tenants/<tenant-id>/sql/` beside `config.json`. This includes extraction, DuckDB, Athena, and PostgreSQL load statements. A tenant can set `sqlTemplateTenant` to reuse another tenant’s SQL. A same-named local file takes precedence. The [API demo](tenants/api_demo/config.json) reuses the [demo SQL](tenants/demo/sql/).

Within an object, set `source.filters.customerId` or `source.filters.orderId` to scope the same joined-row fields for either source. SQL binds those values as parameters. The gateway applies them before pagination. Filtered objects use upsert mode and leave Gold rows outside the filter in place.

The `bronzeModel` setting selects a dbt model, and `bronzeColumns` maps expected column names to source names. The `customers` object in the demo maps `id` to `customer_id` and leaves order columns null. Both SQL and API objects feed the same customer-order contract after bronze. Pass SQL and gold connection variables only to the Airflow and pipeline services. Pass upstream API credentials only to `source-api`. Keep credential values in an untracked `.env` or the container environment.

`metadata.legacy` selects the plain-Python transform when `true` and the pandas transform when `false`. Existing configs without the flag use plain Python. The demo config uses pandas. Both paths use [the same Pydantic contracts](pipeline/contracts.py) for source rows and transformed entities. The load task checks its rows against the gold contract before writing them.

See [Architecture](architecture.md) or [Architecture in plain English](architecture-simpler.md).

Raw, bronze, and silver files are stored per tenant and object. The local DAG has one `<tenant>_<entity>` task group per object, each running extract → transform → load. Every object publishes to its own Gold table (`goldTable`) and ledger. To run just one object in the CLI, add `--object customers`. Gold is keyed by `(tenant_id, customer_id)`. Each config selects its source independently. Tenants configured with the same connection and query or API endpoint will read the same source data.

The optional [AWS lakehouse deployment](aws/README.md) splits the layers into separate DAGs, each with a `<tenant>_<entity>` task group per entity: `<tenant>_extract` (source → Raw in S3) triggers `<tenant>_dbt_bronze` (Raw → Bronze), which triggers `<tenant>_dbt_silver` (Bronze → Silver). dbt builds those as Iceberg tables through Athena. When an entity's Silver tests pass, its `<tenant>_<entity>_consumer` reads the new rows through Athena and upserts them into PostgreSQL, loading each Silver run once. The same dbt project serves both: the `local` target uses DuckDB and the `aws` target uses Athena.

## Data flow

| Layer | What it produces |
| --- | --- |
| Raw | Original rows returned by the adapter in `data/raw/<tenantId>/<objectId>/<date>/source_rows.json` |
| Bronze | The dbt Jinja model renames fields, casts types, and normalizes strings while preserving individual source rows. |
| Silver | The configured transform groups and deduplicates rows. dbt writes and tests customer and order Parquet under `data/silver/<tenantId>/`. |
| Gold | DuckDB queries the silver Parquet and the pipeline publishes `gold.customer_summary` in PostgreSQL. |

The source query joins customers to orders and order items. Orders with multiple items appear more than once, and a customer with no orders appears with a null order ID. The transform uses the first row for customer fields, deduplicates orders by order ID within each customer, skips null children, and computes the total and count. All amounts are integer cents.

Airflow passes artifact references between tasks. The demo uses a shared Docker volume and stores dbt history and incremental state in one DuckDB database per tenant object. Run one writer per object.

## Local dbt Charts

After dbt records test results, the pipeline logs the path to the native `quality.yml` board in its `target/` directory. Use that directory as the dbt Charts project. Local `dct` reads `run_results.json` directly.

```sh
docker compose --profile charts run --build --rm -T charts render data/dbt/demo/runs/<run-id>/target/quality.yml --project-dir data/dbt/demo/runs/<run-id>/target --format html --output - > quality.html
```

The board shows test counts and details. dbt’s raw test artifacts remain under the run’s `target/` directory.

On AWS, the dbt DAGs render these boards and store them in S3. `make charts TENANT=aws_demo` downloads the latest ones. See [Quality boards](aws/README.md#quality-boards).

## Development

The project uses [uv](https://docs.astral.sh/uv/). `pyproject.toml` is the only dependency list you edit, and `uv.lock` pins the full tree. The Docker images install `requirements*.txt` files, which `tools/sync_requirements.py` generates from `pyproject.toml`. A pre-commit hook regenerates them, and a test fails if they are stale.

```sh
make install     # uv sync: creates .venv with the dev and dbt groups
make hooks       # installs the pre-commit hooks
make check       # what CI runs: every hook, mypy, tests with coverage
make help        # every target
```

On Windows, install make with `winget install ezwinports.make` and run it from Git Bash. Each target is also a plain command you can run directly, for example `uv run pytest`.

| Tool | Configuration | What it enforces |
| --- | --- | --- |
| ruff | `pyproject.toml` | Lint (E, W, F, I, N, UP, B, C4, SIM, RET, PTH) and formatting |
| mypy | `pyproject.toml` | Every function in application code annotated (`disallow_untyped_defs`), with the Pydantic plugin |
| pytest and coverage | `pyproject.toml` | The test suite and a coverage floor that only ratchets up |
| pre-commit | `.pre-commit-config.yaml` | File hygiene, private keys, gitleaks secret scan, ruff, mypy, quality gate |
| [Quality gate](tools/quality_gate/README.md) | `quality-gate.json` | LOW/MEDIUM/HIGH change complexity with guardrails; single responsibility, DRY, constants, Pydantic models and coupling rules; PII guardrails for Claude Code and commits |
| GitHub Actions | `.github/workflows/ci.yml` | The hooks, the tests, and the Docker demo end to end |
| Dependabot | `.github/dependabot.yml` | Weekly action and package updates, monthly base images |

The test suite runs without PostgreSQL or AWS services. Under `uv run`, the dbt integration tests use the virtual environment's dbt. The boto3, chart rendering and Airflow DAG checks run when boto3, `DCT_EXECUTABLE` and Airflow (Linux or macOS) are available. CI provides the first two.

### Code conventions

- Put user-facing strings in a `messages.py` module, other constants in a `constants.py` module, and tunables in config files.
- Write data models, configuration and boundary payloads as Pydantic models. Read environment settings through `pipeline/settings.py` (pydantic-settings). The API gateway is the exception: its image is standard library only, so it uses `NamedTuple`.
- Annotate every function's parameters and return type in application code.
- Write tests as plain pytest functions with `assert`, `parametrize` and fixtures.
- Report progress with `logging` in library code; `print` is for command-line output.
- Keep infrastructure (databases, AWS, Airflow) out of the domain modules.

The quality gate checks every change against these conventions; see its [rules](tools/quality_gate/README.md).
