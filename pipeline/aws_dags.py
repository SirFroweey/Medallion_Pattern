"""Lakehouse DAG blueprints. Each DAG owns one hop through the medallion layers:

    {tenant}_extract            source -> Raw (S3)            cron; triggers dbt_bronze when every entity landed
    {tenant}_dbt_bronze         Raw -> Bronze (dbt, Athena)   triggered; triggers dbt_silver when every entity passed
    {tenant}_dbt_silver         Bronze -> Silver (dbt, Athena) triggered; updates an entity's asset when its tests pass
    {tenant}_{entity}_consumer  Silver -> Gold (PostgreSQL)   runs on its entity's asset, plus a catch-up cron

Every DAG groups an entity's tasks under ``{tenant}_{entity}``. Triggered runs receive the extraction batch
in their conf. Consumers work out what to load from the Gold ledger, not from the event that started them.
"""

from collections.abc import Callable
from typing import Any

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Asset, AssetOrTimeSchedule, CronTriggerTimetable, get_current_context, task

from pipeline.config import ObjectConfig, TenantConfig
from pipeline.contracts import Layer
from pipeline.dag_blueprint import DagBlueprint, run_timestamp
from pipeline.lake_store import silver_release_key
from pipeline.lakehouse_dbt import LakehouseBatch, build_layer, silver_run_id
from pipeline.raw_extract import batch_id, land_raw
from pipeline.silver_consumer import load_silver
from pipeline.silver_release import publish_release


def dbt_dag_id(config: TenantConfig, layer: Layer) -> str:
    return f"{config.tenant_id}_dbt_{layer}"


def entity_asset(config: TenantConfig, item: ObjectConfig) -> Asset:
    """The asset an entity's Silver build updates once its tests pass, and its consumer DAG waits on."""
    tenant = config.tenant_id
    return Asset(
        name=f"{tenant}_{item.object_id}",
        uri=f"s3://{config.lakehouse_aws().bucket}/{silver_release_key(tenant, item.object_id)}",
    )


def trigger_layer(config: TenantConfig, layer: Layer, batch: Any) -> TriggerDagRunOperator:
    """Start the next layer's DAG with this batch. A retry finds the run it already started."""
    return TriggerDagRunOperator(
        task_id=f"trigger_dbt_{layer}",
        trigger_dag_id=dbt_dag_id(config, layer),
        conf=batch,
        trigger_run_id="{{ dag.dag_id }}__{{ run_id }}",
        skip_when_already_exists=True,
    )


class AwsExtractDag(DagBlueprint):
    """Land every entity in Raw, then hand the batch to Bronze only if all of them succeeded."""

    @property
    def dag_id(self) -> str:
        return f"{self.config.tenant_id}_extract"

    @property
    def schedule(self) -> str:
        return self.config.lakehouse_pipeline().extractSchedule

    def define_tasks(self) -> None:
        @task
        def plan_batch() -> dict[str, Any]:
            context = get_current_context()
            batch = LakehouseBatch(batch_id=batch_id(context["run_id"]), partition_day=run_timestamp(context).date())
            return batch.model_dump(mode="json")

        batch = plan_batch()
        extracts: list[Any] = []
        for item in self.config.objects:
            with self.entity_group(item):
                extracts.append(self.define_entity(item)(batch))
        extracts >> trigger_layer(self.config, "bronze", batch)

    def define_entity(self, item: ObjectConfig) -> Callable[..., Any]:
        config = self.config

        @task
        def extract(batch: dict[str, Any]) -> dict[str, str]:
            planned = LakehouseBatch.model_validate(batch)
            return land_raw(config, item.object_id, planned.partition_day, planned.batch_id)

        return extract


class AwsDbtLayerDag(DagBlueprint):
    """Build one dbt layer for every entity in the triggering batch, one entity at a time.

    dbt merges each entity into shared Iceberg tables, and concurrent commits to one table conflict.
    """

    layer: Layer | None = None
    next_layer: Layer | None = None

    @property
    def dag_id(self) -> str:
        return dbt_dag_id(self.config, self.required_layer())

    @property
    def max_active_tasks(self) -> int:
        return 1

    def required_layer(self) -> Layer:
        if self.layer is None:
            raise TypeError(f"{type(self).__name__} must set `layer`.")
        return self.layer

    def define_tasks(self) -> None:
        @task
        def read_batch() -> dict[str, Any]:
            return LakehouseBatch.model_validate(get_current_context()["dag_run"].conf or {}).model_dump(mode="json")

        batch = read_batch()
        builds: list[Any] = []
        for item in self.config.objects:
            with self.entity_group(item):
                builds.append(self.define_entity(item)(batch))
        if self.next_layer is not None:
            builds >> trigger_layer(self.config, self.next_layer, batch)

    def outlets(self, item: ObjectConfig) -> list[Asset]:
        return []

    def after_build(self, item: ObjectConfig) -> None:
        """Runs only when the layer's models and tests succeeded."""

    def define_entity(self, item: ObjectConfig) -> Callable[..., Any]:
        config, layer = self.config, self.required_layer()

        @task(outlets=self.outlets(item))
        def dbt_build(batch: dict[str, Any]) -> None:
            context = get_current_context()
            run_id = silver_run_id(context["run_id"], context["ti"].try_number)
            build_layer(config, item, layer, LakehouseBatch.model_validate(batch), silver_run_id=run_id)
            self.after_build(item)

        return dbt_build


class AwsDbtBronzeDag(AwsDbtLayerDag):
    layer = "bronze"
    next_layer = "silver"


class AwsDbtSilverDag(AwsDbtLayerDag):
    layer = "silver"

    def outlets(self, item: ObjectConfig) -> list[Asset]:
        return [entity_asset(self.config, item)]

    def after_build(self, item: ObjectConfig) -> None:
        publish_release(self.config, item)


class AwsConsumerDag(DagBlueprint):
    """Load one entity's tested Silver rows into its Gold table, one run at a time (``max_active_runs=1``)."""

    def __init__(self, config: TenantConfig, item: ObjectConfig) -> None:
        super().__init__(config)
        self.item = item
        self.asset = entity_asset(config, item)

    @property
    def dag_id(self) -> str:
        return f"{self.group_id(self.item)}_consumer"

    @property
    def schedule(self) -> AssetOrTimeSchedule:
        cron = self.config.lakehouse_pipeline().catchupSchedule
        return AssetOrTimeSchedule(timetable=CronTriggerTimetable(cron, timezone="UTC"), assets=[self.asset])

    def define_tasks(self) -> None:
        config, item = self.config, self.item

        @task
        def load() -> int:
            return load_silver(config, item)

        with self.entity_group(item):
            load()


def build_aws_dags(config: TenantConfig) -> tuple[DAG, ...]:
    blueprints = [
        AwsExtractDag(config),
        AwsDbtBronzeDag(config),
        AwsDbtSilverDag(config),
        *(AwsConsumerDag(config, item) for item in config.objects),
    ]
    return tuple(blueprint.build() for blueprint in blueprints)
