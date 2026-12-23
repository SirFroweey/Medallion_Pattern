# Working in this repo

- Environment: `uv sync`, then run every tool through `uv run` (`uv run pytest`, `uv run mypy`, `uv run pre-commit run --all-files`). The Makefile lists the rest.
- Data models, config and boundary payloads are Pydantic models, not dataclasses; environment settings go through `pipeline/settings.py`. The API gateway stays standard library only (`NamedTuple`).
- Type-annotate every function in application code (mypy enforces it). Tests are plain pytest: functions, `assert`, `parametrize`, fixtures; no `unittest.TestCase`.
- Library code logs with `logging.getLogger(__name__)`; only command-line entry points `print`.
- Strings go in a `messages.py`, other constants in a `constants.py`, and tunables in config files (`quality-gate.json`, `tenants/*/config.json`).
- Keep functions small and single-purpose. Keep infrastructure (psycopg, duckdb, boto3, Airflow) out of `pipeline/contracts.py`, `transforms.py`, `serialization.py` and `query_config.py`. Airflow imports belong only in the DAG modules.
- The quality gate hooks rate each edit LOW, MEDIUM or HIGH. Treat MEDIUM findings as work to do or to explain; HIGH needs the user's approval. Prefer refactoring to raising a threshold. Rules and thresholds: `tools/quality_gate/README.md`.
- Never read or print customer data or secrets: `.env`, `data/`, data files, or database query output. The PII hooks deny these; don't route around them. Use synthetic fixtures (`example.com`, `555-01xx`).
- Dependencies: edit `pyproject.toml` only, then run `uv lock` and `uv run python tools/sync_requirements.py`. The `requirements*.txt` files are generated; never edit them by hand.
