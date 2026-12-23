"""Read Silver summaries and share one transactional Gold publisher."""

import logging
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

import psycopg
from pydantic import BaseModel, ConfigDict

from pipeline.contracts import GoldCustomerRow, SilverCustomerRow
from pipeline.parquet import iter_parquet_batches
from pipeline.sources import render_extract_query, resolve_secret

if TYPE_CHECKING:
    from pipeline.config import ObjectConfig, ResourceConfig, TenantConfig

logger = logging.getLogger(__name__)
Batches = Iterable[list[dict[str, Any]]]


class GoldDelivery(BaseModel):
    """Silver runs to apply, with the rows each contributes, and the release they were read from."""

    model_config = ConfigDict(frozen=True, strict=True)

    runs: dict[str, int]
    sequence: str

    @property
    def row_count(self) -> int:
        return sum(self.runs.values())


def read_local_summary(
    silver_path: str | Path, query: str, filename: str, limits: "ResourceConfig"
) -> Iterator[list[dict[str, Any]]]:
    return iter_parquet_batches(Path(silver_path) / filename, query, limits)


def read_gold_sql(config: "TenantConfig", item: "ObjectConfig", filename: str) -> str:
    return render_extract_query(
        config.read_sql(filename),
        {
            "gold_table": f"gold.{item.gold_table}",
            "gold_ledger": f"gold.{item.gold_ledger}",
        },
    )


def bootstrap(connection: psycopg.Connection[Any], config: "TenantConfig", item: "ObjectConfig") -> None:
    with connection.transaction(), connection.cursor() as cursor:
        for filename in config.queries.gold.bootstrap:
            cursor.execute(read_gold_sql(config, item, filename))


def applied_run_ids(config: "TenantConfig", item: "ObjectConfig", run_ids: list[str]) -> set[str]:
    """Which of these Silver runs the entity's Gold ledger already records."""
    with psycopg.connect(resolve_secret(config.gold_db_secret_name)) as connection:
        bootstrap(connection, config, item)
        with connection.cursor() as cursor:
            cursor.execute(
                read_gold_sql(config, item, config.queries.gold.applied_batches), (config.tenant_id, run_ids)
            )
            return {row[0] for row in cursor.fetchall()}


def _newer_release_in_gold(
    cursor: psycopg.Cursor[Any], config: "TenantConfig", item: "ObjectConfig", delivery: GoldDelivery
) -> bool:
    cursor.execute(read_gold_sql(config, item, config.queries.gold.last_sequence), (config.tenant_id,))
    row = cursor.fetchone()
    latest = row[0] if row else None
    return latest is not None and latest > delivery.sequence


def _stage_batches(cursor: psycopg.Cursor[Any], config: "TenantConfig", item: "ObjectConfig", batches: Batches) -> int:
    """Stage live rows and delete tombstoned customers; returns how many Silver rows were read."""
    queries = config.queries.gold
    cursor.execute(read_gold_sql(config, item, queries.create_stage))
    insert_stage = read_gold_sql(config, item, queries.stage_rows)
    delete_rows = read_gold_sql(config, item, queries.delete_rows)
    seen = 0
    for batch in batches:
        rows = [SilverCustomerRow.model_validate(row) for row in batch]
        cursor.executemany(
            insert_stage,
            [
                GoldCustomerRow(tenant_id=config.tenant_id, **row.model_dump(exclude={"deleted"})).model_dump()
                for row in rows
                if not row.deleted
            ],
        )
        if deleted := [row.customer_id for row in rows if row.deleted]:
            cursor.execute(delete_rows, (config.tenant_id, deleted))
        seen += len(rows)
    return seen


def publish_snapshot(
    config: "TenantConfig",
    item: "ObjectConfig",
    batches: Batches,
    *,
    authoritative: bool,
    delivery: GoldDelivery | None = None,
) -> int:
    tenant_id = config.tenant_id
    queries = config.queries.gold
    with psycopg.connect(resolve_secret(config.gold_db_secret_name)) as connection:
        bootstrap(connection, config, item)
        with connection.transaction(), connection.cursor() as cursor:
            cursor.execute(read_gold_sql(config, item, queries.lock_tenant), (tenant_id,))
            if delivery is not None and _newer_release_in_gold(cursor, config, item, delivery):
                # A newer release is already in Gold, so these rows may be out of date.
                logger.info("Gold already has a newer Silver release; nothing was loaded.")
                return 0

            seen = _stage_batches(cursor, config, item, batches)
            if delivery is not None and seen != delivery.row_count:
                raise ValueError(f"Expected {delivery.row_count} Silver rows, found {seen}.")
            if authoritative:
                cursor.execute(read_gold_sql(config, item, queries.delete_stale), (tenant_id,))
            cursor.execute(read_gold_sql(config, item, queries.merge_stage))
            if delivery is not None:
                cursor.executemany(
                    read_gold_sql(config, item, queries.record_batch),
                    [(tenant_id, run_id, delivery.sequence, count) for run_id, count in delivery.runs.items()],
                )
    return seen


def load(silver_path: str | Path, config: "TenantConfig", item: "ObjectConfig", *, authoritative: bool = False) -> int:
    summary = read_local_summary(
        silver_path,
        config.read_sql(config.queries.read_silver),
        config.artifacts.silver_files[config.artifacts.summary],
        config.resources,
    )
    return publish_snapshot(config, item, summary, authoritative=authoritative)
