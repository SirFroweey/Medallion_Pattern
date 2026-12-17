"""Tenant-selected SQL files by responsibility."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

SqlFile = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]+\.sql$")]
Dialect = Literal["postgresql", "sqlite"]


class SqlBindings(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ExtractQueries(SqlBindings):
    default_query: SqlFile = Field(alias="defaultQuery")
    filter_queries: dict[Dialect, SqlFile] = Field(alias="filterQueries")
    missing_order_id: SqlFile = Field(alias="missingOrderId")


class GoldQueries(SqlBindings):
    bootstrap: Annotated[list[SqlFile], Field(min_length=1)]
    lock_tenant: SqlFile = Field(alias="lockTenant")
    applied_batches: SqlFile = Field(alias="appliedBatches")
    last_sequence: SqlFile = Field(alias="lastSequence")
    create_stage: SqlFile = Field(alias="createStage")
    stage_rows: SqlFile = Field(alias="stageRows")
    delete_rows: SqlFile = Field(alias="deleteRows")
    delete_stale: SqlFile = Field(alias="deleteStale")
    merge_stage: SqlFile = Field(alias="mergeStage")
    record_batch: SqlFile = Field(alias="recordBatch")


class AthenaQueries(SqlBindings):
    """Silver reads on Athena: the snapshot to release, the runs in it, and the UNLOAD of their rows to S3."""

    silver_table: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,62}$")] = Field(alias="silverTable")
    latest_snapshot: SqlFile = Field(alias="latestSnapshot")
    silver_runs: SqlFile = Field(alias="silverRuns")
    unload_silver: SqlFile = Field(alias="unloadSilver")


class QueryConfig(SqlBindings):
    extract: ExtractQueries
    read_bronze: SqlFile = Field(alias="readBronze")
    read_silver: SqlFile = Field(alias="readSilver")
    athena: AthenaQueries | None = None
    gold: GoldQueries
