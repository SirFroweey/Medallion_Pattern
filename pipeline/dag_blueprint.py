"""Airflow policy shared by the local and AWS DAG definitions."""

from abc import ABC, abstractmethod
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from airflow.sdk import DAG, TaskGroup

from pipeline.alerts import notify_failure

if TYPE_CHECKING:
    from pipeline.config import ObjectConfig, TenantConfig


def run_timestamp(context: Mapping[str, Any]) -> datetime:
    value = context.get("data_interval_end") or context.get("logical_date") or context["dag_run"].start_date
    return value.astimezone(UTC)


class DagBlueprint(ABC):
    def __init__(self, config: "TenantConfig") -> None:
        self.config = config

    def group_id(self, item: "ObjectConfig") -> str:
        """Every DAG names an entity's task group ``{tenant}_{entity}``."""
        return f"{self.config.tenant_id}_{item.object_id}"

    def entity_group(self, item: "ObjectConfig") -> TaskGroup:
        return TaskGroup(group_id=self.group_id(item))

    @property
    @abstractmethod
    def dag_id(self) -> str:
        """Stable Airflow DAG identifier."""

    @property
    def schedule(self) -> object:
        """An Airflow schedule: None (manual), a cron string, or assets."""
        return None

    @property
    def max_active_tasks(self) -> int:
        return self.config.resources.max_active_tasks

    @abstractmethod
    def define_tasks(self) -> None:
        """Declare task dependencies for this DAG."""

    def build(self) -> DAG:
        config = self.config
        defaults: dict[str, Any] = {"retries": 2, "retry_delay": timedelta(minutes=1)}
        if config.resources.task_pool:
            defaults["pool"] = config.resources.task_pool
        if config.aws is not None and config.aws.alertTopicArn:
            defaults["on_failure_callback"] = notify_failure(config.aws.alertTopicArn)
        with DAG(
            dag_id=self.dag_id,
            schedule=self.schedule,
            description=config.description,
            start_date=datetime(2024, 1, 1, tzinfo=UTC),
            catchup=False,
            max_active_runs=1,
            max_active_tasks=self.max_active_tasks,
            tags=["customer_orders", config.tenant_id],
            default_args=defaults,
        ) as dag:
            self.define_tasks()
        return dag
