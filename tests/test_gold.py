"""The transactional Gold publisher and the SQL it renders."""

from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from pipeline.config import TENANTS, read_tenant_config
from pipeline.gold import GoldDelivery, publish_snapshot, read_gold_sql
from pipeline.sources import render_query
from tests.samples import AWS_CONFIG, customer, run


class GoldDatabase:
    """publish_snapshot against a mocked PostgreSQL cursor."""

    def __init__(self):
        self.config = read_tenant_config(AWS_CONFIG)
        self.item = self.config.objects[0]
        self.cursor = Mock()
        self.cursor.fetchone.return_value = (None,)

    def publish(self, rows, *, authoritative=False, sequence="2"):
        self.cursor.execute.reset_mock()
        return publish_snapshot(
            self.config,
            self.item,
            [rows] if rows else [],
            authoritative=authoritative,
            delivery=GoldDelivery(runs={run(1): 1}, sequence=sequence),
        )

    def executed(self, filename):
        sql = read_gold_sql(self.config, self.item, filename)
        return sql in [call.args[0] for call in self.cursor.execute.call_args_list]


@pytest.fixture
def gold():
    gold = GoldDatabase()
    connection = SimpleNamespace(transaction=lambda: nullcontext(), cursor=lambda: nullcontext(gold.cursor))
    with (
        patch("pipeline.gold.psycopg.connect", return_value=nullcontext(connection)),
        patch("pipeline.gold.resolve_secret", return_value="fixture"),
    ):
        yield gold


def test_only_a_verified_complete_snapshot_deletes_rows(gold):
    sql = gold.config.queries.gold
    assert gold.publish([customer(1)]) == 1
    assert not gold.executed(sql.delete_stale)
    with pytest.raises(ValueError):
        gold.publish([], authoritative=True)
    assert not gold.executed(sql.merge_stage)
    gold.publish([customer(1)], authoritative=True)
    assert gold.executed(sql.delete_stale)


def test_deleted_rows_are_removed_instead_of_staged(gold):
    gold.cursor.executemany.reset_mock()
    assert gold.publish([{**customer(1), "deleted": True}]) == 1
    delete = read_gold_sql(gold.config, gold.item, gold.config.queries.gold.delete_rows)
    gold.cursor.execute.assert_any_call(delete, ("aws_demo", [1]))
    assert gold.cursor.executemany.call_args_list[0].args[1] == []


def test_older_release_never_overwrites_a_newer_one(gold, caplog):
    gold.cursor.fetchone.return_value = ("3",)
    with caplog.at_level("INFO", logger="pipeline.gold"):
        assert gold.publish([customer(1)], sequence="2") == 0
    assert "newer Silver release" in caplog.text
    assert not gold.executed(gold.config.queries.gold.merge_stage)
    assert gold.publish([customer(1)], sequence="3") == 1


def test_every_object_has_an_isolated_gold_destination():
    config = read_tenant_config(TENANTS / "demo" / "config.json")
    first, second = config.objects
    assert first.gold_table != second.gold_table
    assert first.gold_ledger != second.gold_ledger
    template = config.queries.gold.merge_stage
    assert '"gold"."customer_summary"' in read_gold_sql(config, first, template)
    assert '"gold"."customer_profiles"' in read_gold_sql(config, second, template)


def test_query_rendering_quotes_identifiers_and_values():
    sql = render_query(
        "SELECT * FROM {table} FOR VERSION AS OF {version} WHERE id IN ({ids}) AND x = {value}",
        identifiers={"table": "lake_t.silver_customers"},
        literals={"version": 12, "ids": ["a", "b"], "value": "it's"},
    )
    assert (
        sql
        == """SELECT * FROM "lake_t"."silver_customers" FOR VERSION AS OF 12 WHERE id IN ('a', 'b') AND x = 'it''s'"""
    )
    with pytest.raises(ValueError):
        render_query("SELECT {unknown}", literals={"value": "x"})
