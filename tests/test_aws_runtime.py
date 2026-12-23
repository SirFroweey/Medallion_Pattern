"""Checks that need optional packages: real boto3 clients, and Airflow (Linux or macOS) for the AWS DAGs."""

import importlib.util
import json
import os
import subprocess
from contextlib import nullcontext
from unittest.mock import Mock, patch

import pytest

from pipeline import charts, lakehouse_dbt
from pipeline.alerts import notify_failure
from pipeline.aws_backend import aws_client
from pipeline.config import ROOT, read_tenant_config

CONFIG = read_tenant_config(ROOT / "aws" / "tenants" / "aws_demo" / "config.json")
BATCH = lakehouse_dbt.LakehouseBatch(batch_id="0" * 32, partition_day="2026-12-05")


def installed(*modules):
    return all(importlib.util.find_spec(module) for module in modules)


needs_boto3 = pytest.mark.skipif(not installed("boto3"), reason="boto3 required")
needs_airflow = pytest.mark.skipif(not installed("airflow", "fcntl"), reason="Airflow on Linux or macOS required")


@needs_boto3
@pytest.mark.parametrize(
    "open_client",
    [lambda: aws_client("s3"), lambda: aws_client("athena"), charts.s3_client],
    ids=["s3", "athena", "charts"],
)
def test_real_clients_open_in_a_with_block(open_client, monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with open_client() as client:
        assert hasattr(client, "meta")


@pytest.fixture
def target(tmp_path):
    """A dbt target directory with a board definition in it."""
    (tmp_path / "quality.yml").write_text("title: fixture", encoding="utf-8")
    return tmp_path


@pytest.fixture
def s3(monkeypatch):
    client = Mock()
    monkeypatch.setattr(charts, "s3_client", lambda: nullcontext(client))
    return client


def test_board_is_stored_per_entity_and_layer(target, s3):
    with patch("pipeline.charts.render_board", return_value=b"<html>"):
        key = charts.publish_board(CONFIG, CONFIG.objects[0], "silver", target)
    assert key == "tenant=aws_demo/charts/customer_orders_silver.html"
    assert s3.put_object.call_args.kwargs["Body"] == b"<html>"


def test_chart_failure_does_not_fail_the_build(target, s3):
    with patch("pipeline.charts.render_board", side_effect=FileNotFoundError("dct")):
        assert charts.publish_board(CONFIG, CONFIG.objects[0], "silver", target) is None
    s3.put_object.assert_not_called()


def test_failed_dbt_tests_still_publish_the_board_and_fail_the_task(target, s3):
    failure = subprocess.CalledProcessError(1, "dbt")
    with (
        patch("pipeline.lakehouse_dbt.run_workspace", return_value=(target, target, target)),
        patch("pipeline.lakehouse_dbt.run_dbt", side_effect=failure),
        patch("pipeline.lakehouse_dbt.publish_board") as publish,
        pytest.raises(subprocess.CalledProcessError),
    ):
        lakehouse_dbt.build_layer(CONFIG, CONFIG.objects[0], "bronze", BATCH)
    publish.assert_called_once()


@pytest.mark.skipif(not os.environ.get("DCT_EXECUTABLE"), reason="DCT_EXECUTABLE required")
def test_real_board_renders_test_results(target):
    project = CONFIG.dbt_project_dir()
    (target / "quality.yml").write_bytes((project / "charts" / "quality.yml").read_bytes())
    (target / "dbt_charts.yml").write_bytes((project / "dbt_charts.yml").read_bytes())
    results = [
        {"unique_id": "test.customer_orders.first", "status": "pass", "failures": 0},
        {"unique_id": "test.customer_orders.second", "status": "fail", "failures": 2},
    ]
    (target / "run_results.json").write_text(json.dumps({"results": results}), encoding="utf-8")
    assert b"test.customer_orders.second" in charts.render_board(target)


def test_alert_names_the_task_but_not_the_error_text():
    client = Mock()
    task = Mock(dag_id="d" * 120, task_id="load", try_number=3, log_url="http://airflow/log")
    context = {"ti": task, "run_id": "run-1", "exception": ValueError("alex@example.com")}
    with patch("pipeline.alerts.aws_client", return_value=nullcontext(client)):
        notify_failure("topic")(context)
    sent = client.publish.call_args.kwargs
    assert (sent["TopicArn"], len(sent["Subject"])) == ("topic", 100)
    assert "Error: ValueError" in sent["Message"]
    assert "alex@example.com" not in sent["Message"]


@pytest.fixture
def dags():
    from pipeline.aws_dags import build_aws_dags

    return {dag.dag_id: dag for dag in build_aws_dags(CONFIG)}


@needs_airflow
def test_every_layer_has_its_dag_and_hands_off_after_its_entities(dags):
    assert set(dags) == {
        "aws_demo_extract",
        "aws_demo_dbt_bronze",
        "aws_demo_dbt_silver",
        "aws_demo_customer_orders_consumer",
    }
    for dag_id, task_id, trigger in (
        ("aws_demo_extract", "extract", "trigger_dbt_bronze"),
        ("aws_demo_dbt_bronze", "dbt_build", "trigger_dbt_silver"),
    ):
        task = dags[dag_id].get_task(f"aws_demo_customer_orders.{task_id}")
        assert task.downstream_task_ids == {trigger}


@needs_airflow
def test_silver_is_released_only_after_its_build_and_tests_pass(dags):
    build = dags["aws_demo_dbt_silver"].get_task("aws_demo_customer_orders.dbt_build")
    assert [asset.name for asset in build.outlets] == ["aws_demo_customer_orders"]
    context = {"run_id": "fixture", "ti": Mock(try_number=1)}
    with (
        patch("pipeline.aws_dags.get_current_context", return_value=context),
        patch("pipeline.aws_dags.build_layer", side_effect=[RuntimeError("dbt test failed"), None]),
        patch("pipeline.aws_dags.publish_release") as publish,
    ):
        with pytest.raises(RuntimeError):
            build.python_callable(BATCH.model_dump(mode="json"))
        publish.assert_not_called()
        build.python_callable(BATCH.model_dump(mode="json"))
        publish.assert_called_once()


@needs_airflow
def test_consumer_runs_on_its_asset_and_a_catch_up_cron_without_overlap(dags):
    consumer = dags["aws_demo_customer_orders_consumer"]
    assert consumer.max_active_runs == 1
    assert "aws_demo_customer_orders" in repr(consumer.schedule)
    assert consumer.schedule.timetable.expression == CONFIG.aws.assetPipeline.catchupSchedule


@needs_airflow
def test_every_task_alerts_on_failure(dags):
    for dag in dags.values():
        for task in dag.tasks:
            assert task.on_failure_callback, task.task_id
