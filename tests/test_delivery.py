import gzip
import io
import json
import re
import unittest
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock, patch

from pipeline.config import ROOT, TENANTS, read_tenant_config
from pipeline.gold import GoldDelivery, publish_snapshot, read_gold_sql
from pipeline.lakehouse_dbt import silver_run_id
from pipeline.silver_consumer import load_silver
from pipeline.silver_release import publish_release
from pipeline.sources import render_query

AWS_CONFIG = ROOT / "aws" / "tenants" / "aws_demo" / "config.json"


def run(value):
    return f"{value:032x}"


def customer(customer_id, spent=0):
    return {
        "customer_id": customer_id,
        "name": "A",
        "email": "a@example.com",
        "address": "A St",
        "total_spent": spent,
        "order_count": 1 if spent else 0,
    }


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


class ConsumerTests(unittest.TestCase):
    def setUp(self):
        self.config = read_tenant_config(AWS_CONFIG)
        self.item = self.config.objects[0]
        self.s3 = MemoryS3()
        self.silver = FakeSilver(self.s3)
        self.gold = MemoryGold()
        for active in (
            patch("pipeline.aws_backend.aws_client", side_effect=lambda _: nullcontext(self.s3)),
            patch("pipeline.aws_backend.read_query", side_effect=self.silver.read_query),
            patch("pipeline.aws_backend.run_query", side_effect=self.silver.run_query),
            patch("pipeline.silver_consumer.applied_run_ids", side_effect=self.gold.applied),
            patch("pipeline.silver_consumer.publish_snapshot", side_effect=self.gold.publish),
        ):
            active.start()
            self.addCleanup(active.stop)

    def release(self):
        publish_release(self.config, self.item)

    def load(self):
        return load_silver(self.config, self.item)

    def test_nothing_is_loaded_before_the_first_release(self):
        self.silver.commit(run(1), customer(1))
        self.assertEqual(self.load(), 0)
        self.assertEqual(self.silver.unloads, [])

    def test_each_run_is_loaded_once(self):
        self.silver.commit(run(1), customer(1), customer(2))
        self.release()
        self.assertEqual([self.load(), self.load()], [2, 0])
        self.silver.commit(run(2), customer(2, 50))
        self.release()
        self.assertEqual(self.load(), 1)
        self.assertEqual(self.gold.rows[2]["total_spent"], 50)
        self.assertEqual(self.silver.unloads, [[run(1)], [run(2)]])

    def test_missed_triggers_are_caught_up_from_the_ledger(self):
        for index in range(1, 4):
            self.silver.commit(run(index), customer(index))
            self.release()
        self.assertEqual(self.load(), 3)

    def test_untested_silver_rows_are_not_loaded(self):
        self.silver.commit(run(1), customer(1))
        self.release()
        self.silver.commit(run(2), customer(1, 999), customer(2))
        self.assertEqual(self.load(), 1)
        self.assertEqual(self.gold.rows, {1: customer(1)})
        self.release()
        self.assertEqual(self.load(), 2)

    def test_failed_load_is_retried_in_full(self):
        self.silver.commit(run(1), customer(1))
        self.release()
        self.gold.fail = True
        with self.assertRaises(ConnectionError):
            self.load()
        self.gold.fail = False
        self.assertEqual(self.load(), 1)

    def test_customer_deleted_in_silver_is_removed_from_gold_and_can_return(self):
        for index, change in enumerate((customer(1), {**customer(1), "deleted": True}, customer(1, 5)), start=1):
            self.silver.commit(run(index), change)
            self.release()
            self.assertEqual(self.load(), 1)
            self.assertEqual(1 in self.gold.rows, index != 2)

    def test_backlog_is_loaded_in_bounded_chunks(self):
        for index in range(1, 6):
            self.silver.commit(run(index), customer(index))
        self.release()
        with patch("pipeline.silver_consumer.RUNS_PER_LOAD", 2):
            self.assertEqual(self.load(), 5)
        self.assertEqual([len(run_ids) for run_ids in self.silver.unloads], [2, 2, 1])

    def test_rows_changed_by_a_cleared_silver_run_are_loaded(self):
        for attempt, spent in ((1, 10), (2, 20)):
            self.silver.commit(silver_run_id("dag-run", attempt), customer(1, spent))
            self.release()
            self.assertEqual(self.load(), 1)
        self.assertEqual(self.gold.rows[1]["total_spent"], 20)


class GoldTests(unittest.TestCase):
    def setUp(self):
        self.config = read_tenant_config(AWS_CONFIG)
        self.item = self.config.objects[0]
        self.cursor = Mock()
        self.cursor.fetchone.return_value = (None,)
        connection = SimpleNamespace(transaction=lambda: nullcontext(), cursor=lambda: nullcontext(self.cursor))
        for active in (
            patch("pipeline.gold.psycopg.connect", return_value=nullcontext(connection)),
            patch("pipeline.gold.resolve_secret", return_value="fixture"),
        ):
            active.start()
            self.addCleanup(active.stop)

    def publish(self, rows, *, authoritative=False, sequence="2"):
        self.cursor.execute.reset_mock()
        return publish_snapshot(
            self.config,
            self.item,
            [rows] if rows else [],
            authoritative=authoritative,
            delivery=GoldDelivery({run(1): 1}, sequence),
        )

    def executed(self, filename):
        sql = read_gold_sql(self.config, self.item, filename)
        return sql in [call.args[0] for call in self.cursor.execute.call_args_list]

    def test_only_a_verified_complete_snapshot_deletes_rows(self):
        sql = self.config.queries.gold
        self.assertEqual(self.publish([customer(1)]), 1)
        self.assertFalse(self.executed(sql.delete_stale))
        with self.assertRaises(ValueError):
            self.publish([], authoritative=True)
        self.assertFalse(self.executed(sql.merge_stage))
        self.publish([customer(1)], authoritative=True)
        self.assertTrue(self.executed(sql.delete_stale))

    def test_deleted_rows_are_removed_instead_of_staged(self):
        self.cursor.executemany.reset_mock()
        self.assertEqual(self.publish([{**customer(1), "deleted": True}]), 1)
        delete = read_gold_sql(self.config, self.item, self.config.queries.gold.delete_rows)
        self.cursor.execute.assert_any_call(delete, ("aws_demo", [1]))
        self.assertEqual(self.cursor.executemany.call_args_list[0].args[1], [])

    def test_older_release_never_overwrites_a_newer_one(self):
        self.cursor.fetchone.return_value = ("3",)
        self.assertEqual(self.publish([customer(1)], sequence="2"), 0)
        self.assertFalse(self.executed(self.config.queries.gold.merge_stage))
        self.assertEqual(self.publish([customer(1)], sequence="3"), 1)

    def test_every_object_has_an_isolated_gold_destination(self):
        config = read_tenant_config(TENANTS / "demo" / "config.json")
        first, second = config.objects
        self.assertNotEqual(first.gold_table, second.gold_table)
        self.assertNotEqual(first.gold_ledger, second.gold_ledger)
        template = config.queries.gold.merge_stage
        self.assertIn('"gold"."customer_summary"', read_gold_sql(config, first, template))
        self.assertIn('"gold"."customer_profiles"', read_gold_sql(config, second, template))

    def test_query_rendering_quotes_identifiers_and_values(self):
        sql = render_query(
            "SELECT * FROM {table} FOR VERSION AS OF {version} WHERE id IN ({ids}) AND x = {value}",
            identifiers={"table": "lake_t.silver_customers"},
            literals={"version": 12, "ids": ["a", "b"], "value": "it's"},
        )
        self.assertEqual(
            sql,
            """SELECT * FROM "lake_t"."silver_customers" FOR VERSION AS OF 12 WHERE id IN ('a', 'b') AND x = 'it''s'""",
        )
        with self.assertRaises(ValueError):
            render_query("SELECT {unknown}", literals={"value": "x"})
