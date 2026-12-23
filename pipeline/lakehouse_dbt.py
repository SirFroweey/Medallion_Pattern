"""Run one lakehouse dbt layer (Raw -> Bronze or Bronze -> Silver) for one entity on Athena."""

from datetime import UTC, date, datetime
from hashlib import sha256
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field

from pipeline.charts import publish_board
from pipeline.config import ObjectConfig, TenantConfig
from pipeline.contracts import Layer
from pipeline.dbt_runner import run_dbt, run_workspace
from pipeline.raw_extract import landed_complete

BatchId = Annotated[str, Field(pattern=r"^[0-9a-f]{32}$")]
DBT_TARGET = "aws"


class LakehouseBatch(BaseModel):
    """The extraction batch one DAG hands to the next through the triggered run's conf."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    batch_id: BatchId
    partition_day: date


def silver_run_id(dag_run_id: str, try_number: int) -> str:
    """Stamp each attempt separately, so rows a cleared run changes are not mistaken for already loaded ones."""
    return sha256(f"{dag_run_id}|{try_number}".encode()).hexdigest()[:32]


def layer_selection(layer: Layer) -> list[str]:
    # Cautious selection runs only the layer's own tests, never a later layer's test that reads it.
    return ["--select", f"tag:{layer}", "--indirect-selection", "cautious"]


def athena_environment(config: TenantConfig) -> dict[str, str]:
    aws = config.lakehouse_aws()
    return {
        "CUSTOMER_ATHENA_DATABASE": aws.athenaDatabase,
        "CUSTOMER_ATHENA_WORKGROUP": aws.athenaWorkgroup,
        "CUSTOMER_LAKE_BUCKET": aws.bucket,
    }


def layer_variables(
    config: TenantConfig,
    item: ObjectConfig,
    layer: Layer,
    batch: LakehouseBatch,
    silver_run_id: str | None,
    *,
    complete_snapshot: bool = False,
) -> dict[str, Any]:
    variables: dict[str, Any] = {
        "tenant_id": config.tenant_id,
        "object_id": item.object_id,
        "batch_id": batch.batch_id,
        "partition_day": batch.partition_day.isoformat(),
        "bronze_columns": item.bronze_columns.model_dump(),
    }
    if layer == "silver":
        variables.update(
            silver_run_id=silver_run_id,
            # Only a complete copy of the source can show that a row was deleted.
            complete_snapshot=complete_snapshot,
            ingested_at=datetime.now(UTC).isoformat(timespec="microseconds"),
        )
    return variables


def build_layer(
    config: TenantConfig, item: ObjectConfig, layer: Layer, batch: LakehouseBatch, silver_run_id: str | None = None
) -> None:
    """Build and test one entity's batch in one layer. A failed dbt test fails the Airflow task."""
    if layer == "silver" and silver_run_id is None:
        raise ValueError("A Silver build needs the run ID the consumer uses to find its rows.")
    complete = layer == "silver" and landed_complete(config, item.object_id, batch.partition_day, batch.batch_id)
    variables = layer_variables(config, item, layer, batch, silver_run_id, complete_snapshot=complete)
    state, run_dir, _ = run_workspace(f"lakehouse-{layer}", config, item, batch.partition_day)
    try:
        run_dbt(
            config,
            state,
            run_dir,
            variables,
            layer_selection(layer),
            report=True,
            target=DBT_TARGET,
            environment=athena_environment(config),
        )
    finally:
        # Failed tests are when the board matters most, so publish it either way.
        publish_board(config, item, layer, run_dir / "target")
