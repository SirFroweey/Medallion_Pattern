"""Silver -> Gold: load every released Silver run that PostgreSQL has not recorded yet.

The consumer does not trust its trigger to say what is new. It compares the Silver runs in the released snapshot
with the Gold ledger, so a missed or repeated trigger is harmless. The ledger is written in the same transaction
as the rows, so a retry either finds the runs applied or loads them again from scratch.
"""

import logging
from collections.abc import Iterable, Iterator
from itertools import islice
from typing import Any
from uuid import uuid4

from pipeline import aws_backend
from pipeline.config import ObjectConfig, TenantConfig
from pipeline.gold import GoldDelivery, applied_run_ids, publish_snapshot
from pipeline.lake_store import LakeStore, gold_export_prefix
from pipeline.silver_release import SilverRelease, read_release, silver_table
from pipeline.sources import render_query

# Bounds one export query and one transaction when a backlog builds up.
RUNS_PER_LOAD = 500

logger = logging.getLogger(__name__)


def chunks[T](items: Iterable[T], size: int) -> Iterator[list[T]]:
    remaining = iter(items)
    while chunk := list(islice(remaining, size)):
        yield chunk


def pending_runs(config: TenantConfig, item: ObjectConfig, release: SilverRelease) -> list[tuple[str, int]]:
    """Released Silver runs missing from the Gold ledger, oldest first, with their row counts."""
    sql = render_query(
        config.read_sql(config.athena_queries().silver_runs),
        identifiers={"silver_table": silver_table(config)},
        literals={"snapshot_id": release.snapshot_id, "object_id": item.object_id},
    )
    timeout = config.lakehouse_pipeline().queryTimeoutSeconds
    rows = aws_backend.read_query(config.lakehouse_aws(), sql, timeout_seconds=timeout)
    runs = {str(row["silver_run_id"]): int(str(row["row_count"])) for row in rows}
    if not runs:
        return []
    applied = applied_run_ids(config, item, list(runs))
    return [(run_id, count) for run_id, count in runs.items() if run_id not in applied]


def load_runs(
    lake: LakeStore, config: TenantConfig, item: ObjectConfig, release: SilverRelease, runs: dict[str, int]
) -> int:
    # UNLOAD needs an empty destination, so each attempt exports to its own prefix. The bucket expires them.
    prefix = gold_export_prefix(config.tenant_id, item.object_id, uuid4().hex)
    sql = render_query(
        config.read_sql(config.athena_queries().unload_silver),
        identifiers={"silver_table": silver_table(config)},
        literals={
            "snapshot_id": release.snapshot_id,
            "object_id": item.object_id,
            "silver_run_ids": list(runs),
            "destination": lake.uri(prefix),
        },
    )
    pipeline = config.lakehouse_pipeline()
    aws_backend.run_query(config.lakehouse_aws(), sql, timeout_seconds=pipeline.queryTimeoutSeconds)
    batches: Iterator[list[dict[str, Any]]] = chunks(lake.iter_gzip_json_lines(prefix), pipeline.batchSize)
    return publish_snapshot(
        config,
        item,
        batches,
        authoritative=False,
        delivery=GoldDelivery(runs=runs, sequence=release.committed_at),
    )


def load_silver(config: TenantConfig, item: ObjectConfig) -> int:
    """The consumer's load task. Returns the number of rows written to or removed from Gold."""
    with aws_backend.aws_client("s3") as client:
        lake = LakeStore(client, config.lakehouse_aws().bucket)
        release = read_release(lake, config, item)
        if release is None:
            logger.info("No Silver build has passed its tests yet.")
            return 0
        return sum(
            load_runs(lake, config, item, release, dict(chunk))
            for chunk in chunks(pending_runs(config, item, release), RUNS_PER_LOAD)
        )
