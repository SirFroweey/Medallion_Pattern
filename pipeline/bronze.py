"""Build and read normalized bronze rows through the tenant's dbt model."""

from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from pipeline import aws_backend
from pipeline.dbt_runner import run_dbt, run_workspace

if TYPE_CHECKING:
    from pipeline.config import ObjectConfig, TenantConfig


def materialize_bronze(
    raw_reference: str,
    config: "TenantConfig",
    item: "ObjectConfig",
    partition_day: date,
    *,
    input_format: str = "array",
) -> Path:
    state, run_dir, output = run_workspace("bronze", config, item, partition_day)
    bronze_state = state / "bronze"
    bronze_state.mkdir(exist_ok=True)
    source_path = Path(raw_reference)
    if raw_reference.startswith("s3://"):
        source_path = run_dir / "source_rows.json"
        aws_backend.download_object(raw_reference, source_path)

    run_dbt(
        config,
        bronze_state,
        run_dir,
        {
            "input_path": source_path.as_posix(),
            "output_path": output.as_posix(),
            "input_format": input_format,
            "input_is_empty": source_path.stat().st_size == 0,
            "bronze_columns": item.bronze_columns.model_dump(),
        },
        ["--select", item.bronze_model],
    )

    parquet = output / config.artifacts.bronze_file
    if not parquet.is_file():
        raise RuntimeError(f"Bronze model {item.bronze_model} did not produce {parquet.name}.")
    return parquet


def build_bronze(raw_reference: str, config: "TenantConfig", item: "ObjectConfig", partition_day: date) -> Path:
    parquet = materialize_bronze(raw_reference, config, item, partition_day)
    if config.aws is not None:
        aws_backend.upload_partition_file(
            config.aws, config.tenant_id, partition_day, f"bronze/{item.object_id}", parquet
        )
    return parquet
