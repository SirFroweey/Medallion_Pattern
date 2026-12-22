"""Checks that need optional packages: real boto3 clients, and Airflow (Linux or macOS) for the AWS DAGs."""

import importlib.util
import json
import os
import subprocess
import unittest
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from pipeline import charts, lakehouse_dbt
from pipeline.alerts import notify_failure
from pipeline.aws_backend import aws_client
from pipeline.config import ROOT, read_tenant_config

CONFIG = read_tenant_config(ROOT / "aws" / "tenants" / "aws_demo" / "config.json")
BATCH = lakehouse_dbt.LakehouseBatch(batch_id="0" * 32, partition_day="2026-12-05")


def installed(*modules):
    return all(importlib.util.find_spec(module) for module in modules)


@unittest.skipUnless(installed("boto3"), "boto3 required")
class Boto3Tests(unittest.TestCase):
    def test_real_clients_open_in_a_with_block(self):
        with patch.dict(os.environ, {"AWS_DEFAULT_REGION": "us-east-1"}):
            for open_client in (lambda: aws_client("s3"), lambda: aws_client("athena"), charts.s3_client):
                with open_client() as client:
                    self.assertTrue(hasattr(client, "meta"))


class ChartTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory(prefix="pipeline-charts-test-")
        self.addCleanup(folder.cleanup)
        self.target = Path(folder.name)
        (self.target / "quality.yml").write_text("title: fixture", encoding="utf-8")
        self.client = Mock()
        active = patch("pipeline.charts.s3_client", return_value=nullcontext(self.client))
        active.start()
        self.addCleanup(active.stop)

    def test_board_is_stored_per_entity_and_layer(self):
        with patch("pipeline.charts.render_board", return_value=b"<html>"):
            key = charts.publish_board(CONFIG, CONFIG.objects[0], "silver", self.target)
        self.assertEqual(key, "tenant=aws_demo/charts/customer_orders_silver.html")
        self.assertEqual(self.client.put_object.call_args.kwargs["Body"], b"<html>")

    def test_chart_failure_does_not_fail_the_build(self):
        with patch("pipeline.charts.render_board", side_effect=FileNotFoundError("dct")):
            self.assertIsNone(charts.publish_board(CONFIG, CONFIG.objects[0], "silver", self.target))
        self.client.put_object.assert_not_called()

    def test_failed_dbt_tests_still_publish_the_board_and_fail_the_task(self):
        failure = subprocess.CalledProcessError(1, "dbt")
        with (
            patch("pipeline.lakehouse_dbt.run_workspace", return_value=(self.target, self.target, self.target)),
            patch("pipeline.lakehouse_dbt.run_dbt", side_effect=failure),
            patch("pipeline.lakehouse_dbt.publish_board") as publish,
            self.assertRaises(subprocess.CalledProcessError),
        ):
            lakehouse_dbt.build_layer(CONFIG, CONFIG.objects[0], "bronze", BATCH)
        publish.assert_called_once()

    @unittest.skipUnless(os.environ.get("DCT_EXECUTABLE"), "DCT_EXECUTABLE required")
    def test_real_board_renders_test_results(self):
        project = CONFIG.dbt_project_dir()
        (self.target / "quality.yml").write_bytes((project / "charts" / "quality.yml").read_bytes())
        (self.target / "dbt_charts.yml").write_bytes((project / "dbt_charts.yml").read_bytes())
        results = [
            {"unique_id": "test.customer_orders.first", "status": "pass", "failures": 0},
            {"unique_id": "test.customer_orders.second", "status": "fail", "failures": 2},
        ]
        (self.target / "run_results.json").write_text(json.dumps({"results": results}), encoding="utf-8")
        self.assertIn(b"test.customer_orders.second", charts.render_board(self.target))


class AlertTests(unittest.TestCase):
    def test_alert_names_the_task_but_not_the_error_text(self):
        client = Mock()
        task = Mock(dag_id="d" * 120, task_id="load", try_number=3, log_url="http://airflow/log")
        context = {"ti": task, "run_id": "run-1", "exception": ValueError("alex@example.com")}
        with patch("pipeline.alerts.aws_client", return_value=nullcontext(client)):
            notify_failure("topic")(context)
        sent = client.publish.call_args.kwargs
        self.assertEqual((sent["TopicArn"], len(sent["Subject"])), ("topic", 100))
        self.assertIn("Error: ValueError", sent["Message"])
        self.assertNotIn("alex@example.com", sent["Message"])


@unittest.skipUnless(installed("airflow", "fcntl"), "Airflow on Linux or macOS required")
class AwsDagTests(unittest.TestCase):
    def setUp(self):
        from pipeline.aws_dags import build_aws_dags

        self.dags = {dag.dag_id: dag for dag in build_aws_dags(CONFIG)}

    def test_every_layer_has_its_dag_and_hands_off_after_its_entities(self):
        self.assertEqual(
            set(self.dags),
            {
                "aws_demo_extract",
                "aws_demo_dbt_bronze",
                "aws_demo_dbt_silver",
                "aws_demo_customer_orders_consumer",
            },
        )
        for dag_id, task_id, trigger in (
            ("aws_demo_extract", "extract", "trigger_dbt_bronze"),
            ("aws_demo_dbt_bronze", "dbt_build", "trigger_dbt_silver"),
        ):
            task = self.dags[dag_id].get_task(f"aws_demo_customer_orders.{task_id}")
            self.assertEqual(task.downstream_task_ids, {trigger})

    def test_silver_is_released_only_after_its_build_and_tests_pass(self):
        build = self.dags["aws_demo_dbt_silver"].get_task("aws_demo_customer_orders.dbt_build")
        self.assertEqual([asset.name for asset in build.outlets], ["aws_demo_customer_orders"])
        context = {"run_id": "fixture", "ti": Mock(try_number=1)}
        with (
            patch("pipeline.aws_dags.get_current_context", return_value=context),
            patch("pipeline.aws_dags.build_layer", side_effect=[RuntimeError("dbt test failed"), None]),
            patch("pipeline.aws_dags.publish_release") as publish,
        ):
            with self.assertRaises(RuntimeError):
                build.python_callable(BATCH.model_dump(mode="json"))
            publish.assert_not_called()
            build.python_callable(BATCH.model_dump(mode="json"))
            publish.assert_called_once()

    def test_consumer_runs_on_its_asset_and_a_catch_up_cron_without_overlap(self):
        consumer = self.dags["aws_demo_customer_orders_consumer"]
        self.assertEqual(consumer.max_active_runs, 1)
        self.assertIn("aws_demo_customer_orders", repr(consumer.schedule))
        self.assertEqual(consumer.schedule.timetable.expression, CONFIG.aws.assetPipeline.catchupSchedule)

    def test_every_task_alerts_on_failure(self):
        for dag in self.dags.values():
            for task in dag.tasks:
                self.assertTrue(task.on_failure_callback, task.task_id)
