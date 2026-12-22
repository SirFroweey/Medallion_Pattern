"""Read Silver summaries and share one transactional Gold publisher."""

from dataclasses import dataclass
from pathlib import Path

import psycopg

from pipeline.contracts import GoldCustomerRow, SilverCustomerRow
from pipeline.parquet import iter_parquet_batches
from pipeline.sources import render_extract_query, resolve_secret


@dataclass(frozen=True)
class GoldDelivery:
    """Silver runs to apply, with the rows each contributes, and the release they were read from."""

    runs: dict[str, int]
    sequence: str

    @property
    def row_count(self):
        return sum(self.runs.values())


def read_local_summary(silver_path, query, filename, limits):
    return iter_parquet_batches(Path(silver_path) / filename, query, limits)


def read_gold_sql(config, item, filename):
    return render_extract_query(
        config.read_sql(filename),
        {
            "gold_table": f"gold.{item.gold_table}",
            "gold_ledger": f"gold.{item.gold_ledger}",
        },
    )


def bootstrap(connection, config, item):
    with connection.transaction(), connection.cursor() as cursor:
        for filename in config.queries.gold.bootstrap:
            cursor.execute(read_gold_sql(config, item, filename))


def applied_run_ids(config, item, run_ids):
    """Which of these Silver runs the entity's Gold ledger already records."""
    with psycopg.connect(resolve_secret(config.gold_db_secret_name)) as connection:
        bootstrap(connection, config, item)
        with connection.cursor() as cursor:
            cursor.execute(
                read_gold_sql(config, item, config.queries.gold.applied_batches), (config.tenant_id, run_ids)
            )
            return {row[0] for row in cursor.fetchall()}


def _newer_release_in_gold(cursor, config, item, delivery) -> bool:
    cursor.execute(read_gold_sql(config, item, config.queries.gold.last_sequence), (config.tenant_id,))
    row = cursor.fetchone()
    latest = row[0] if row else None
    return latest is not None and latest > delivery.sequence


def _stage_batches(cursor, config, item, batches) -> int:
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


def publish_snapshot(config, item, batches, *, authoritative, delivery=None):
    tenant_id = config.tenant_id
    queries = config.queries.gold
    with psycopg.connect(resolve_secret(config.gold_db_secret_name)) as connection:
        bootstrap(connection, config, item)
        with connection.transaction(), connection.cursor() as cursor:
            cursor.execute(read_gold_sql(config, item, queries.lock_tenant), (tenant_id,))
            if delivery is not None and _newer_release_in_gold(cursor, config, item, delivery):
                # A newer release is already in Gold, so these rows may be out of date.
                print("Gold already has a newer Silver release; nothing was loaded.")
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


def load(silver_path, config, item, *, authoritative=False):
    summary = read_local_summary(
        silver_path,
        config.read_sql(config.queries.read_silver),
        config.artifacts.silver_files[config.artifacts.summary],
        config.resources,
    )
    return publish_snapshot(config, item, summary, authoritative=authoritative)
