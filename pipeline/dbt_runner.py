"""Run tenant dbt models with isolated state and captured artifacts."""

import json
import os
import subprocess
from shutil import copyfile
from uuid import uuid4

from pipeline import aws_backend
from pipeline.config import DATA
from pipeline.serialization import write_json_array


def run_workspace(layer, config, item, partition_day):
    run_id = uuid4().hex
    state = DATA / "dbt" / config.tenant_id
    if item.dbt_state_scope == "object":
        state /= item.object_id
    run_dir = state / "runs" / run_id
    run_dir.mkdir(parents=True)
    output = DATA / layer / config.tenant_id / item.object_id / partition_day.isoformat() / run_id
    output.mkdir(parents=True)
    return state, run_dir, output


def run_dbt(config, state, run_dir, variables, selection, *, report=False, target=None, environment=None):
    project = config.dbt_project_dir()
    target_dir = run_dir / "target"
    variables = {
        **variables,
        "bronze_file": config.artifacts.bronze_file,
        "silver_files": config.artifacts.silver_files,
    }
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
    try:
        subprocess.run(
            [
                os.environ.get("DBT_EXECUTABLE", "dbt"),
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
        template = project / "charts" / "quality.yml"
        charts_config = project / "dbt_charts.yml"
        if report and template.is_file() and charts_config.is_file() and (target_dir / "run_results.json").is_file():
            board = target_dir / "quality.yml"
            copyfile(template, board)
            copyfile(charts_config, target_dir / "dbt_charts.yml")
            print(f"dbt Charts board: {board.relative_to(DATA.parent)}")


def build_silver(customers, config, item, partition_day, *, bronze_path=None, upload=True):
    state, run_dir, output = run_workspace("silver", config, item, partition_day)
    if bronze_path is None:
        staged = run_dir / "customers.json"
        with staged.open("w", encoding="utf-8") as stream:
            write_json_array(stream, (customer.model_dump() for customer in customers))
        input_kind = "entities"
    else:
        staged = bronze_path
        input_kind = "bronze"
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
