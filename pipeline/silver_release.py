"""Mark the Silver table version that passed its dbt tests, so consumers never read an untested or half-built one.

Every Iceberg commit creates a snapshot. After an entity's Silver build and tests succeed, the Silver DAG saves
the current snapshot as that entity's release. Consumers read the table as of that snapshot.
"""

from pydantic import BaseModel, ConfigDict, Field

from pipeline import aws_backend
from pipeline.config import ObjectConfig, TenantConfig
from pipeline.lake_store import LakeStore, silver_release_key
from pipeline.sources import render_query


class SilverRelease(BaseModel):
    """The Iceberg snapshot of Silver that passed its tests."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    snapshot_id: int = Field(gt=0)
    # ISO 8601 in UTC. Orders releases, so Gold can refuse one older than it already has.
    committed_at: str = Field(min_length=1)


def silver_table(config: TenantConfig) -> str:
    return f"{config.lakehouse_aws().tenant_schema(config.tenant_id)}.{config.athena_queries().silver_table}"


def publish_release(config: TenantConfig, item: ObjectConfig) -> SilverRelease:
    """Release the current Silver snapshot. Call only after the entity's Silver tests passed."""
    sql = render_query(
        config.read_sql(config.athena_queries().latest_snapshot),
        identifiers={"silver_snapshots": f"{silver_table(config)}$snapshots"},
    )
    timeout = config.lakehouse_pipeline().queryTimeoutSeconds
    rows = list(aws_backend.read_query(config.lakehouse_aws(), sql, timeout_seconds=timeout))
    if not rows:
        raise RuntimeError("Silver has no snapshot to release.")
    release = SilverRelease.model_validate(rows[0])
    with aws_backend.aws_client("s3") as client:
        LakeStore(client, config.lakehouse_aws().bucket).put_json(
            silver_release_key(config.tenant_id, item.object_id),
            release.model_dump(),
            immutable=False,
        )
    return release


def read_release(lake: LakeStore, config: TenantConfig, item: ObjectConfig) -> SilverRelease | None:
    saved = lake.get_json(silver_release_key(config.tenant_id, item.object_id))
    return None if saved is None else SilverRelease.model_validate(saved)
