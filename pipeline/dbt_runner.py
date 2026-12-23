"""Run tenant dbt models with isolated state and captured artifacts."""

import json
import logging
import os
import subprocess
from collections.abc import Iterable, Mapping
from datetime import date
from pathlib import Path
from shutil import copyfile
from typing import Any
from uuid import uuid4

from pipeline import aws_backend
from pipeline.config import DATA, ObjectConfig, TenantConfig
from pipeline.contracts import Customer
from pipeline.serialization import write_json_array
from pipeline.settings import tool_settings

logger = logging.getLogger(__name__)


def run_workspace(layer: str, config: TenantConfig, item: ObjectConfig, partition_day: date) -> tuple[Path, Path, Path]:
    run_id = uuid4().hex
    state = DATA / "dbt" / config.tenant_id
    if item.dbt_state_scope == "object":
        state /= item.object_id
    run_dir = state / "runs" / run_id
    run_dir.mkdir(parents=True)
    output = DATA / layer / config.tenant_id / item.object_id / partition_day.isoformat() / run_id
    output.mkdir(parents=True)
    return state, run_dir, output


def run_dbt(
    config: TenantConfig,
    state: Path,
    run_dir: Path,
    variables: dict[str, Any],
    selection: list[str],
    *,
    report: bool = False,
    target: str | None = None,
    environment: Mapping[str, str] | None = None,
) -> None:
    project = config.dbt_project_dir()
    target_dir = run_dir / "target"
    variables = {
        **variables,
        "bronze_file": config.artifacts.bronze_file,
        "silver_files": config.artifacts.silver_files,
    }
    env = _dbt_environment(config, state, run_dir, environment)
    try:
        subprocess.run(
            [
                tool_settings().dbt_executable,
                "build",
                "--project-dir",
                str(project),
                "--profiles-dir",
                str(project),
                "--target-path",
                str(target_dir),
                "--vars",
                json.dumps(variables),
                *(["--target", target] if target else []),
                *selection,
            ],
            check=True,
            env=env,
        )
    finally:
        if report:
            _copy_quality_board(project, target_dir)


def _dbt_environment(
    config: TenantConfig, state: Path, run_dir: Path, environment: Mapping[str, str] | None
) -> dict[str, str]:
    """dbt's process environment: the tenant's DuckDB limits and this run's own database, logs and spill."""
    spill = run_dir / "spill"
    spill.mkdir(exist_ok=True)
    env = {
        **os.environ,
        "CUSTOMER_DBT_DATABASE": str(state / "warehouse.duckdb"),
        "DBT_LOG_PATH": str(run_dir / "logs"),
        "CUSTOMER_DBT_MEMORY": config.resources.duckdb_memory,
        "CUSTOMER_DBT_THREADS": str(config.resources.duckdb_threads),
        "CUSTOMER_DBT_TEMP": spill.as_posix(),
        **(environment or {}),
    }
    env.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    return env


def _copy_quality_board(project: Path, target_dir: Path) -> None:
    """Put the dbt Charts board next to this run's results, if the project has one and dbt got that far."""
    template = project / "charts" / "quality.yml"
    charts_config = project / "dbt_charts.yml"
    if template.is_file() and charts_config.is_file() and (target_dir / "run_results.json").is_file():
        board = target_dir / "quality.yml"
        copyfile(template, board)
        copyfile(charts_config, target_dir / "dbt_charts.yml")
        logger.info("dbt Charts board: %s", board.relative_to(DATA.parent))


def build_silver(
    customers: Iterable[Customer] | None,
    config: TenantConfig,
    item: ObjectConfig,
    partition_day: date,
    *,
    bronze_path: Path | None = None,
    upload: bool = True,
) -> str:
    state, run_dir, output = run_workspace("silver", config, item, partition_day)
    if bronze_path is not None:
        staged = bronze_path
        input_kind = "bronze"
    elif customers is not None:
        staged = run_dir / "customers.json"
        with staged.open("w", encoding="utf-8") as stream:
            write_json_array(stream, (customer.model_dump() for customer in customers))
        input_kind = "entities"
    else:
        raise TypeError("build_silver needs customers or a bronze_path.")
    selection = ["--exclude", "tag:bronze"]
    if item.silver_selector is not None:
        selection.extend(["--select", item.silver_selector])
    run_dbt(
        config,
        state,
        run_dir,
        {"input_path": staged.as_posix(), "output_path": output.as_posix(), "input_kind": input_kind},
        selection,
        report=True,
    )

    for table, filename in config.artifacts.silver_files.items():
        parquet = output / filename
        if not parquet.is_file():
            raise RuntimeError(f"Silver models did not produce {parquet.name}.")
        if upload and config.aws is not None:
            prefix = f"silver/{item.object_id}"
            aws_backend.upload_partition_file(config.aws, config.tenant_id, partition_day, f"{prefix}/{table}", parquet)
    return str(output)
