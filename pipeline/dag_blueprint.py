"""Airflow policy shared by the local and AWS DAG definitions."""

from abc import ABC, abstractmethod
from datetime import UTC, datetime, timedelta

from airflow.sdk import DAG, TaskGroup

from pipeline.alerts import notify_failure


def run_timestamp(context):
    value = context.get("data_interval_end") or context.get("logical_date") or context["dag_run"].start_date
    return value.astimezone(UTC)


class DagBlueprint(ABC):
    def __init__(self, config):
        self.config = config

    def group_id(self, item):
        """Every DAG names an entity's task group ``{tenant}_{entity}``."""
        return f"{self.config.tenant_id}_{item.object_id}"

    def entity_group(self, item):
        return TaskGroup(group_id=self.group_id(item))

    @property
    @abstractmethod
    def dag_id(self):
        """Stable Airflow DAG identifier."""

    @property
    def schedule(self):
        return None

    @property
    def max_active_tasks(self):
        return self.config.resources.max_active_tasks

    @abstractmethod
    def define_tasks(self):
        """Declare task dependencies for this DAG."""

    def build(self):
        config = self.config
        defaults = {"retries": 2, "retry_delay": timedelta(minutes=1)}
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
