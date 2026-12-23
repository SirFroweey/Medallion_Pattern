"""Checks at the pipeline's edges: source cursors, raw JSON, provider redirects and gateway completeness."""

import io
import json
from datetime import UTC, date, datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError
from urllib.request import Request

import pytest
from adapters import ProviderRedirectHandler, http_json_rows

from pipeline.config import TENANTS, read_tenant_config
from pipeline.contracts import JoinedCustomerRow
from pipeline.serialization import raw_json
from pipeline.sources import SQL_DIALECTS, ApiSource, ApiSourceConfig
from pipeline.transforms import transform_for_tenant

VENDOR_REQUEST = ("https://vendor.example/orders", {"Authorization": "Bearer fixture"})
JOINED_ROW = {"customer_id": 1, "name": "A", "email": "a@example.com", "address": "A St", "order_id": 10, "amount": 50}


def test_postgresql_extract_uses_server_side_cursor():
    connection = MagicMock()
    SQL_DIALECTS["postgresql"].open_cursor(connection)
    assert connection.cursor.call_args.kwargs.get("name")


def test_raw_json_preserves_database_types():
    timestamp = datetime(2026, 12, 5, 12, tzinfo=UTC)
    actual = json.loads(raw_json({"date": date(2026, 12, 5), "timestamp": timestamp, "amount": Decimal("3.2100")}))
    assert actual == {"date": "2026-12-05", "timestamp": "2026-12-05T12:00:00+00:00", "amount": "3.2100"}


def test_authenticated_redirect_keeps_credentials_on_the_same_origin():
    request = Request(VENDOR_REQUEST[0], headers=VENDOR_REQUEST[1])
    same_origin = ProviderRedirectHandler().redirect_request(
        request, None, 302, "Found", {}, "https://vendor.example:443/new"
    )
    assert same_origin.get_header("Authorization") == "Bearer fixture"


@pytest.mark.parametrize("target", ["https://other.example/new", "http://vendor.example/new"])
def test_authenticated_redirect_to_another_origin_is_blocked(target):
    request = Request(VENDOR_REQUEST[0], headers=VENDOR_REQUEST[1])
    with pytest.raises(HTTPError):
        ProviderRedirectHandler().redirect_request(request, None, 302, "Found", {}, target)


def test_http_adapter_requires_complete_coverage_for_replacement():
    base = {"url": "https://vendor.example/orders", "rowsKey": "rows"}
    with (
        patch("adapters.read_json", return_value={"rows": [{"customer_id": 1}], "total": 2, "next": "page2"}),
        pytest.raises(ValueError),
    ):
        http_json_rows(base)
    with patch("adapters.read_json", return_value={"rows": [], "total": 0}):
        assert not http_json_rows(base).authoritative
        assert http_json_rows({**base, "completeSnapshot": True}).authoritative


@pytest.mark.parametrize(
    ("total", "authoritative", "message"),
    [(2, True, "before all rows"), (1, False, "complete source snapshot")],
)
def test_source_checks_gateway_completion_before_returning_raw(total, authoritative, message):
    config = ApiSourceConfig(type="api", apiSource="fixture", snapshotMode="full")
    payload = {"rows": [{"customer_id": 1}], "nextOffset": None, "snapshot": "fixture", "total": total}
    body = json.dumps({**payload, "authoritative": authoritative}).encode()
    with (
        patch("pipeline.sources.resolve_secret", return_value="http://gateway"),
        patch("pipeline.sources.urlopen", return_value=io.BytesIO(body)),
        pytest.raises(ValueError, match=message),
    ):
        list(ApiSource(config).read_batch().rows)


def test_order_without_amount_fails_validation():
    with pytest.raises(ValueError):
        JoinedCustomerRow.model_validate({**JOINED_ROW, "amount": None})


def test_conflicting_order_amounts_fail_the_transform():
    config = read_tenant_config(TENANTS / "demo" / "config.json")
    with pytest.raises(ValueError, match="Conflicting amounts"):
        transform_for_tenant([JOINED_ROW, {**JOINED_ROW, "amount": 100}], config)
