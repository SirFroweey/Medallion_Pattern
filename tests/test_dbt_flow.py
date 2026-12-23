"""The local SQL path end to end through dbt: Raw to Bronze to Silver, on the demo tenant's fixture database."""

import os
import shutil
import sqlite3
from datetime import date

import duckdb
import pytest

from pipeline import sources
from pipeline.bronze import materialize_bronze
from pipeline.config import TENANTS, read_tenant_config
from pipeline.extract import extract
from pipeline.gold import read_local_summary
from pipeline.object_pipeline import transform_object
from pipeline.sources import SqlDialect, client_cursor

pytestmark = pytest.mark.skipif(
    not (os.environ.get("DBT_EXECUTABLE") or shutil.which("dbt")), reason="dbt executable required"
)

seed = (TENANTS / "demo" / "sql" / "test_fixtures" / "sqlite_seed.sql").read_text(encoding="utf-8")


def connect(_):
    db = sqlite3.connect(":memory:")
    db.executescript(seed)
    return db


@pytest.fixture
def demo():
    config = read_tenant_config(TENANTS / "demo" / "config.json")
    return config, config.object_config("customer_orders")


def test_raw_sql_through_bronze_and_silver(demo, tmp_path, monkeypatch):
    config, item = demo
    day = date(2026, 12, 5)
    monkeypatch.setattr("pipeline.extract.DATA", tmp_path)
    monkeypatch.setattr("pipeline.dbt_runner.DATA", tmp_path)
    monkeypatch.setitem(sources.SQL_DIALECTS, "postgresql", SqlDialect(connect=connect, open_cursor=client_cursor))
    monkeypatch.setenv("DEMO_SOURCE_DB_DSN", "fixture")

    raw = extract(config, item, day)
    assert raw["authoritative"]
    silver = transform_object(raw["reference"], config, item, day)
    batches = read_local_summary(
        silver,
        config.read_sql(config.queries.read_silver),
        config.artifacts.silver_files[config.artifacts.summary],
        config.resources,
    )
    summary = [row for batch in batches for row in batch]
    assert len(summary) == 2
    assert summary[0]["email"] == "alex@example.com"
    assert summary[0]["order_count"] == 2
    assert summary[0]["total_spent"] == 4000


def test_empty_newline_delimited_raw_has_no_synthetic_null_row(demo, tmp_path, monkeypatch):
    config, item = demo
    monkeypatch.setattr("pipeline.dbt_runner.DATA", tmp_path)
    raw = tmp_path / "raw.jsonl"
    raw.write_bytes(b"")
    bronze = materialize_bronze(str(raw), config, item, date(2026, 12, 5), input_format="newline_delimited")
    with duckdb.connect() as connection:
        assert connection.execute(config.read_sql(config.queries.read_bronze), [str(bronze)]).fetchall() == []
