"""AWS settings, S3 transfers and Athena query execution for the lakehouse path."""

from collections.abc import Iterator, Sequence
from contextlib import closing
from datetime import date
from pathlib import Path
from time import monotonic, sleep
from typing import Any
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field

from pipeline.sources import sql_literal


class AssetPipelineConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    extractSchedule: str = "45 * * * *"
    # Consumers also run on this cron, so a lost trigger is picked up without waiting for the next Silver build.
    catchupSchedule: str = "0 */6 * * *"
    batchSize: int = Field(default=1000, ge=1, le=10000)
    queryTimeoutSeconds: int = Field(default=900, ge=30, le=3600)


class AwsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    bucket: str
    athenaDatabase: str
    athenaWorkgroup: str
    # Optional SNS topic for failed tasks.
    alertTopicArn: str | None = None
    assetPipeline: AssetPipelineConfig | None = None

    def tenant_schema(self, tenant_id: str) -> str:
        """The tenant's Glue database; dbt's generate_schema_name macro builds the same name."""
        return f"{self.athenaDatabase}_{tenant_id}"


def aws_client(service: str) -> closing[Any]:
    """Open a client for a ``with`` block. boto3 clients have close() but are not context managers."""
    import boto3

    return closing(boto3.client(service))


def upload_partition_file(config: AwsConfig, tenant_id: str, day: date, table_prefix: str, path: Path | str) -> str:
    date_path = f"year={day.year:04d}/month={day.month:02d}/day={day.day:02d}"
    key = f"tenant={tenant_id}/{table_prefix}/{date_path}/{Path(path).name}"
    with aws_client("s3") as s3:
        s3.upload_file(str(path), config.bucket, key)
    return f"s3://{config.bucket}/{key}"


def download_object(uri: str, destination: Path | str) -> None:
    location = urlsplit(uri)
    with aws_client("s3") as s3:
        s3.download_file(location.netloc, location.path.lstrip("/"), str(destination))


def wait_for_query(athena: Any, query_id: str, timeout_seconds: int) -> None:
    deadline = monotonic() + timeout_seconds
    while monotonic() < deadline:
        status = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
        state = status["State"]
        if state == "SUCCEEDED":
            return
        if state in {"FAILED", "CANCELLED"}:
            reason = status.get("StateChangeReason", state)
            raise RuntimeError(f"Athena query {query_id}: {reason}")
        sleep(1)
    athena.stop_query_execution(QueryExecutionId=query_id)
    raise TimeoutError(f"Athena query {query_id} exceeded {timeout_seconds} seconds.")


def run_query(config: AwsConfig, sql: str, parameters: Sequence[Any] = (), *, timeout_seconds: int) -> str:
    """Run one Athena statement in the tenant workgroup and return its execution ID."""
    with aws_client("athena") as athena:
        options: dict[str, Any] = (
            {"ExecutionParameters": [sql_literal(value) for value in parameters]} if parameters else {}
        )
        query_id = athena.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={"Database": config.athenaDatabase},
            WorkGroup=config.athenaWorkgroup,
            **options,
        )["QueryExecutionId"]
        wait_for_query(athena, query_id, timeout_seconds)
    return query_id


def read_query(
    config: AwsConfig, sql: str, parameters: Sequence[Any] = (), *, timeout_seconds: int
) -> Iterator[dict[str, str | None]]:
    """Yield result rows as dicts of strings. Use only for small control queries, never for data."""
    query_id = run_query(config, sql, parameters, timeout_seconds=timeout_seconds)
    with aws_client("athena") as athena:
        pages = athena.get_paginator("get_query_results").paginate(QueryExecutionId=query_id)
        for index, page in enumerate(pages):
            result = page["ResultSet"]
            columns = [column["Name"] for column in result["ResultSetMetadata"]["ColumnInfo"]]
            # Athena includes the column header as the first row of a SELECT.
            for row in result["Rows"][1:] if index == 0 else result["Rows"]:
                yield {column: cell.get("VarCharValue") for column, cell in zip(columns, row["Data"], strict=True)}
