"""The local DAG: one ``{tenant}_{entity}`` task group per entity, run end to end without a lake."""

from typing import TYPE_CHECKING, Any

from airflow.sdk import get_current_context, task

from pipeline.dag_blueprint import DagBlueprint, run_timestamp
from pipeline.extract import extract as extract_rows
from pipeline.gold import load as publish_gold
from pipeline.object_pipeline import transform_object

if TYPE_CHECKING:
    from pipeline.config import ObjectConfig
    from pipeline.extract import RawSnapshot


class LocalCustomerDag(DagBlueprint):
    @property
    def dag_id(self) -> str:
        return self.config.dag_id

    def define_tasks(self) -> None:
        for item in self.config.objects:
            with self.entity_group(item):
                self.define_entity(item)

    def define_entity(self, item: "ObjectConfig") -> None:
        config = self.config

        @task
        def extract() -> "RawSnapshot":
            day = run_timestamp(get_current_context()).date()
            return extract_rows(config, item, day)

        @task
        def transform(batch: "RawSnapshot") -> dict[str, Any]:
            day = run_timestamp(get_current_context()).date()
            silver = transform_object(batch["reference"], config, item, day)
            return {"silver": silver, "authoritative": batch["authoritative"]}

        @task
        def load(batch: dict[str, Any]) -> int:
            return publish_gold(batch["silver"], config, item, authoritative=batch["authoritative"])

        load(transform(extract()))
