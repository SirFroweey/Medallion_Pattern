"""Build Silver using disk-backed dbt or bounded Python-compatible batches."""

from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from pipeline.bronze import build_bronze
from pipeline.dbt_runner import build_silver
from pipeline.parquet import iter_parquet_rows
from pipeline.transforms import transform_batches

if TYPE_CHECKING:
    from pipeline.config import ObjectConfig, TenantConfig


def transform_object(raw_reference: str, config: "TenantConfig", item: "ObjectConfig", partition_day: date) -> str:
    bronze = build_bronze(raw_reference, config, item, partition_day)
    return transform_bronze(bronze, config, item, partition_day)


def transform_bronze(
    bronze: Path, config: "TenantConfig", item: "ObjectConfig", partition_day: date, *, upload: bool = True
) -> str:
    if item.transform_engine == "dbt":
        return build_silver(None, config, item, partition_day, bronze_path=bronze, upload=upload)
    rows = iter_parquet_rows(bronze, config.read_sql(config.queries.read_bronze), config.resources)
    return build_silver(
        transform_batches(rows, config, item.transform_engine), config, item, partition_day, upload=upload
    )
