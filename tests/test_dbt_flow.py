import os
import shutil
import sqlite3
import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import duckdb

from pipeline.bronze import materialize_bronze
from pipeline.config import TENANTS, read_tenant_config
from pipeline.extract import extract
from pipeline.gold import read_local_summary
from pipeline.object_pipeline import transform_object
from pipeline.sources import SqlDialect, client_cursor

seed = (TENANTS / "demo" / "sql" / "test_fixtures" / "sqlite_seed.sql").read_text(encoding="utf-8")


def connect(_):
    db = sqlite3.connect(":memory:")
    db.executescript(seed)
    return db


@unittest.skipUnless(os.environ.get("DBT_EXECUTABLE") or shutil.which("dbt"), "dbt executable required")
class DbtFlowTests(unittest.TestCase):
    def test_raw_sql_through_bronze_and_silver(self):
        config = read_tenant_config(TENANTS / "demo" / "config.json")
        item = config.object_config("customer_orders")
        day = date(2026, 12, 5)
        with (
            TemporaryDirectory(prefix="pipeline-dbt-test-") as root,
            patch("pipeline.extract.DATA", Path(root)),
            patch("pipeline.dbt_runner.DATA", Path(root)),
            patch.dict("pipeline.sources.SQL_DIALECTS", {"postgresql": SqlDialect(connect, client_cursor)}),
            patch.dict(os.environ, {"DEMO_SOURCE_DB_DSN": "fixture"}),
        ):
            raw = extract(config, item, day)
            self.assertTrue(raw["authoritative"])
            silver = transform_object(raw["reference"], config, item, day)
            batches = read_local_summary(
                silver,
                config.read_sql(config.queries.read_silver),
                config.artifacts.silver_files[config.artifacts.summary],
                config.resources,
            )
            summary = [row for batch in batches for row in batch]
            self.assertEqual(len(summary), 2)
            self.assertEqual(summary[0]["email"], "alex@example.com")
            self.assertEqual(summary[0]["order_count"], 2)
            self.assertEqual(summary[0]["total_spent"], 4000)

    def test_empty_newline_delimited_raw_has_no_synthetic_null_row(self):
        config = read_tenant_config(TENANTS / "demo" / "config.json")
        item = config.object_config("customer_orders")
        with TemporaryDirectory(prefix="pipeline-empty-raw-") as root, patch("pipeline.dbt_runner.DATA", Path(root)):
            raw = Path(root) / "raw.jsonl"
            raw.write_bytes(b"")
            bronze = materialize_bronze(str(raw), config, item, date(2026, 12, 5), input_format="newline_delimited")
            with duckdb.connect() as connection:
                self.assertEqual(
                    connection.execute(config.read_sql(config.queries.read_bronze), [str(bronze)]).fetchall(), []
                )
