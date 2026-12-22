"""Build Silver using disk-backed dbt or bounded Python-compatible batches."""

from pipeline.bronze import build_bronze
from pipeline.dbt_runner import build_silver
from pipeline.parquet import iter_parquet_rows
from pipeline.transforms import transform_batches


def transform_object(raw_reference, config, item, partition_day):
    bronze = build_bronze(raw_reference, config, item, partition_day)
    return transform_bronze(bronze, config, item, partition_day)


def transform_bronze(bronze, config, item, partition_day, *, upload=True):
    if item.transform_engine == "dbt":
        return build_silver(None, config, item, partition_day, bronze_path=bronze, upload=upload)
    rows = iter_parquet_rows(bronze, config.read_sql(config.queries.read_bronze), config.resources)
    return build_silver(
        transform_batches(rows, config, item.transform_engine), config, item, partition_day, upload=upload
    )
