"""The lakehouse consumer's Silver to Gold loads: each released Silver run lands in Gold exactly once."""

import gzip
import io
import json
import re
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from pipeline.config import read_tenant_config
from pipeline.lakehouse_dbt import silver_run_id
from pipeline.silver_consumer import load_silver
from pipeline.silver_release import publish_release
from tests.samples import AWS_CONFIG, customer, run


class MemoryS3:
    """The S3 calls LakeStore makes, in memory."""

    class exceptions:
        class NoSuchKey(Exception):
            pass

        ClientError = NoSuchKey

    def __init__(self):
        self.objects = {}

    def put_object(self, *, Key, Body, **_):
        self.objects[Key] = Body

    def get_object(self, *, Key, **_):
        if Key not in self.objects:
            raise self.exceptions.NoSuchKey(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def get_paginator(self, _):
        return SimpleNamespace(
            paginate=lambda Bucket, Prefix: [
                {"Contents": [{"Key": key} for key in sorted(self.objects) if key.startswith(Prefix)]}
            ]
        )


class FakeSilver:
    """Stands in for Athena over an Iceberg table: every commit keeps an immutable snapshot."""

    def __init__(self, s3):
        self.s3 = s3
        self.snapshots = [{}]
        self.unloads = []

    def commit(self, run_id, *rows):
        self.snapshots.append({**self.snapshots[-1], **{row["customer_id"]: (run_id, row) for row in rows}})

    def read_query(self, config, sql, parameters=(), *, timeout_seconds):
        if "$snapshots" in sql:
            latest = len(self.snapshots) - 1
            return iter([{"snapshot_id": str(latest), "committed_at": f"2026-12-05T12:00:{latest:02d}.000Z"}])
        counts = {}
        for run_id, _ in self.as_of(sql).values():
            counts[run_id] = counts.get(run_id, 0) + 1
        return iter([{"silver_run_id": run_id, "row_count": str(count)} for run_id, count in counts.items()])

    def run_query(self, config, sql, parameters=(), *, timeout_seconds):
        run_ids = re.findall(r"'([0-9a-f]{32})'", sql)
        destination = re.search(r"TO 's3://[^/]+/([^']+)'", sql).group(1)
        rows = [row for run_id, row in self.as_of(sql).values() if run_id in run_ids]
        self.unloads.append(run_ids)
        self.s3.objects[f"{destination}part-0.gz"] = gzip.compress("\n".join(map(json.dumps, rows)).encode())
        return "query"

    def as_of(self, sql):
        return self.snapshots[int(re.search(r"FOR VERSION AS OF (\d+)", sql).group(1))]


class MemoryGold:
    """The Gold table and ledger, committed together."""

    def __init__(self):
        self.rows = {}
        self.ledger = {}
        self.fail = False

    def applied(self, config, item, run_ids):
        return {run_id for run_id in run_ids if run_id in self.ledger}

    def publish(self, config, item, batches, *, authoritative, delivery):
        rows = [row for batch in batches for row in batch]
        if self.fail:
            raise ConnectionError("PostgreSQL is down")
        assert len(rows) == delivery.row_count
        for row in rows:
            if row.get("deleted"):
                self.rows.pop(row["customer_id"], None)
            else:
                self.rows[row["customer_id"]] = row
        self.ledger.update(delivery.runs)
        return len(rows)


class Lakehouse:
    """The aws_demo tenant wired to in-memory S3, Athena and Gold."""

    def __init__(self):
        self.config = read_tenant_config(AWS_CONFIG)
        self.item = self.config.objects[0]
        self.s3 = MemoryS3()
        self.silver = FakeSilver(self.s3)
        self.gold = MemoryGold()

    def release(self):
        publish_release(self.config, self.item)

    def load(self):
        return load_silver(self.config, self.item)


@pytest.fixture
def lake():
    lake = Lakehouse()
    with (
        patch("pipeline.aws_backend.aws_client", side_effect=lambda _: nullcontext(lake.s3)),
        patch("pipeline.aws_backend.read_query", side_effect=lake.silver.read_query),
        patch("pipeline.aws_backend.run_query", side_effect=lake.silver.run_query),
        patch("pipeline.silver_consumer.applied_run_ids", side_effect=lake.gold.applied),
        patch("pipeline.silver_consumer.publish_snapshot", side_effect=lake.gold.publish),
    ):
        yield lake


def test_nothing_is_loaded_before_the_first_release(lake):
    lake.silver.commit(run(1), customer(1))
    assert lake.load() == 0
    assert lake.silver.unloads == []


def test_each_run_is_loaded_once(lake):
    lake.silver.commit(run(1), customer(1), customer(2))
    lake.release()
    assert [lake.load(), lake.load()] == [2, 0]
    lake.silver.commit(run(2), customer(2, 50))
    lake.release()
    assert lake.load() == 1
    assert lake.gold.rows[2]["total_spent"] == 50
    assert lake.silver.unloads == [[run(1)], [run(2)]]


def test_missed_triggers_are_caught_up_from_the_ledger(lake):
    for index in range(1, 4):
        lake.silver.commit(run(index), customer(index))
        lake.release()
    assert lake.load() == 3


def test_untested_silver_rows_are_not_loaded(lake):
    lake.silver.commit(run(1), customer(1))
    lake.release()
    lake.silver.commit(run(2), customer(1, 999), customer(2))
    assert lake.load() == 1
    assert lake.gold.rows == {1: customer(1)}
    lake.release()
    assert lake.load() == 2


def test_failed_load_is_retried_in_full(lake):
    lake.silver.commit(run(1), customer(1))
    lake.release()
    lake.gold.fail = True
    with pytest.raises(ConnectionError):
        lake.load()
    lake.gold.fail = False
    assert lake.load() == 1


def test_customer_deleted_in_silver_is_removed_from_gold_and_can_return(lake):
    for index, change in enumerate((customer(1), {**customer(1), "deleted": True}, customer(1, 5)), start=1):
        lake.silver.commit(run(index), change)
        lake.release()
        assert lake.load() == 1
        assert (1 in lake.gold.rows) == (index != 2)


def test_backlog_is_loaded_in_bounded_chunks(lake):
    for index in range(1, 6):
        lake.silver.commit(run(index), customer(index))
    lake.release()
    with patch("pipeline.silver_consumer.RUNS_PER_LOAD", 2):
        assert lake.load() == 5
    assert [len(run_ids) for run_ids in lake.silver.unloads] == [2, 2, 1]


def test_rows_changed_by_a_cleared_silver_run_are_loaded(lake):
    for attempt, spent in ((1, 10), (2, 20)):
        lake.silver.commit(silver_run_id("dag-run", attempt), customer(1, spent))
        lake.release()
        assert lake.load() == 1
    assert lake.gold.rows[1]["total_spent"] == 20
