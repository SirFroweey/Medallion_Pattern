"""Run the Athena lakehouse models on DuckDB to check their logic. Athena's own SQL dialect still needs a deployed run."""

import json
import os
import shutil
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import duckdb

from pipeline.config import ROOT, read_tenant_config
from pipeline.dbt_runner import run_dbt, run_workspace
from pipeline.lakehouse_dbt import LakehouseBatch, layer_variables

# Athena functions the models call, defined for DuckDB.
ATHENA_FUNCTIONS = """
CREATE MACRO json_extract_scalar(payload, path) AS json_extract_string(payload, path);
CREATE MACRO from_iso8601_timestamp(text) AS CAST(text AS TIMESTAMP);
CREATE TABLE raw_rows (
    payload VARCHAR, tenant_id VARCHAR, object_id VARCHAR,
    "year" VARCHAR, "month" VARCHAR, "day" VARCHAR, batch_id VARCHAR
);
"""


def row(customer_id, order_id=None, amount=None):
    return {
        "customer_id": customer_id,
        "name": "A",
        "email": "a@example.com",
        "address": "A St",
        "order_id": order_id,
        "amount": amount,
    }


@unittest.skipUnless(os.environ.get("DBT_EXECUTABLE") or shutil.which("dbt"), "dbt executable required")
class LakehouseModelTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory(prefix="pipeline-lakehouse-test-")
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        self.config = read_tenant_config(ROOT / "aws" / "tenants" / "aws_demo" / "config.json")
        self.item = self.config.objects[0]
        project = root / "project"
        shutil.copytree(self.config.dbt_project_dir(), project)
        settings = (project / "dbt_project.yml").read_text(encoding="utf-8")
        settings = settings.replace("== 'duckdb'", "== 'disabled'").replace("== 'athena'", "== 'duckdb'")
        (project / "dbt_project.yml").write_text(settings, encoding="utf-8")
        for active in (
            patch("pipeline.dbt_runner.DATA", root),
            patch("pipeline.config.TenantConfig.dbt_project_dir", return_value=project),
        ):
            active.start()
            self.addCleanup(active.stop)
        self.warehouse = root / "dbt" / "aws_demo" / "warehouse.duckdb"
        self.warehouse.parent.mkdir(parents=True)
        with duckdb.connect(str(self.warehouse)) as connection:
            connection.execute(ATHENA_FUNCTIONS)
        self.builds = 0

    def build(self, rows, *, complete):
        self.builds += 1
        batch = LakehouseBatch(batch_id=f"{self.builds:032x}", partition_day="2026-12-05")
        with duckdb.connect(str(self.warehouse)) as connection:
            for record in rows:
                connection.execute(
                    "INSERT INTO raw_rows VALUES (?, 'aws_demo', ?, '2026', '12', '05', ?)",
                    [json.dumps(record), self.item.object_id, batch.batch_id],
                )
        state, run_dir, _ = run_workspace("lakehouse", self.config, self.item, batch.partition_day)
        variables = layer_variables(
            self.config,
            self.item,
            "silver",
            batch,
            f"run-{self.builds}",
            complete_snapshot=complete,
        )
        run_dbt(self.config, state, run_dir, variables, ["--select", "tag:bronze", "tag:silver"])

    def query(self, sql):
        with duckdb.connect(str(self.warehouse), read_only=True) as connection:
            return connection.execute(sql).fetchall()

    def customers(self):
        rows = self.query(
            "SELECT customer_id, _deleted, total_spent, _silver_run_id FROM main_aws_demo.silver_customers ORDER BY 1"
        )
        return {customer_id: rest for customer_id, *rest in rows}

    def test_deletions_are_recorded_only_from_complete_snapshots(self):
        self.build([row(1, 10, 50), row(1, 10, 50), row(1, 11, 20), row(2, 20, 30), row(3)], complete=True)
        first = {1: [False, 70, "run-1"], 2: [False, 30, "run-1"], 3: [False, 0, "run-1"]}
        self.assertEqual(self.customers(), first)

        # A partial extract and an empty one say nothing about the rows they leave out.
        self.build([row(3)], complete=False)
        self.build([], complete=True)
        self.assertEqual(self.customers(), first)

        # Customer 2 and order 11 are gone. Customer 3 did not change, so it keeps its stamp.
        self.build([row(1, 10, 50), row(3)], complete=True)
        self.assertEqual(self.customers(), {1: [False, 50, "run-4"], 2: [True, 30, "run-4"], 3: [False, 0, "run-1"]})
        orders = "SELECT order_id, _deleted FROM main_aws_demo.silver_orders ORDER BY 1"
        self.assertEqual(self.query(orders), [(10, False), (11, True), (20, True)])

        # Customer 2 comes back.
        self.build([row(1, 10, 50), row(2, 20, 30), row(3)], complete=True)
        self.assertEqual(self.customers()[2], [False, 30, "run-5"])
        self.assertEqual(self.query(orders), [(10, False), (11, True), (20, False)])
