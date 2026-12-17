import io
import json
import sys
import unittest
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request
from unittest.mock import MagicMock, patch

from pipeline.config import TENANTS, read_tenant_config
from pipeline.contracts import JoinedCustomerRow
from pipeline.serialization import raw_json
from pipeline.sources import SQL_DIALECTS, ApiSource, ApiSourceConfig
from pipeline.transforms import transform_for_tenant

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "api-gateway"))
from adapters import ProviderRedirectHandler, http_json_rows


class BoundaryTests(unittest.TestCase):
    def test_postgresql_extract_uses_server_side_cursor(self):
        connection = MagicMock()
        SQL_DIALECTS["postgresql"].open_cursor(connection)
        self.assertTrue(connection.cursor.call_args.kwargs.get("name"))

    def test_raw_json_preserves_database_types(self):
        timestamp = datetime(2026, 12, 5, 12, tzinfo=timezone.utc)
        actual = json.loads(raw_json({"date": date(2026, 12, 5), "timestamp": timestamp, "amount": Decimal("3.2100")}))
        self.assertEqual(actual, {"date": "2026-12-05", "timestamp": "2026-12-05T12:00:00+00:00", "amount": "3.2100"})

    def test_authenticated_redirect_stays_on_origin(self):
        handler = ProviderRedirectHandler()
        request = Request("https://vendor.example/orders", headers={"Authorization": "Bearer fixture"})
        same_origin = handler.redirect_request(request, None, 302, "Found", {}, "https://vendor.example:443/new")
        self.assertEqual(same_origin.get_header("Authorization"), "Bearer fixture")
        for target in ("https://other.example/new", "http://vendor.example/new"):
            with self.subTest(target=target), self.assertRaises(HTTPError):
                handler.redirect_request(request, None, 302, "Found", {}, target)

    def test_http_adapter_requires_complete_coverage_for_replacement(self):
        base = {"url": "https://vendor.example/orders", "rowsKey": "rows"}
        with patch("adapters.read_json", return_value={"rows": [{"customer_id": 1}], "total": 2, "next": "page2"}):
            with self.assertRaises(ValueError):
                http_json_rows(base)
        with patch("adapters.read_json", return_value={"rows": [], "total": 0}):
            self.assertFalse(http_json_rows(base).authoritative)
            self.assertTrue(http_json_rows({**base, "completeSnapshot": True}).authoritative)

    def test_source_checks_gateway_completion_before_returning_raw(self):
        config = ApiSourceConfig(type="api", apiSource="fixture", snapshotMode="full")
        base = {"rows": [{"customer_id": 1}], "nextOffset": None, "snapshot": "fixture"}
        for total, authoritative, message in ((2, True, "before all rows"), (1, False, "complete source snapshot")):
            payload = {**base, "total": total, "authoritative": authoritative}
            with self.subTest(payload=payload), patch("pipeline.sources.resolve_secret", return_value="http://gateway"):
                with patch("pipeline.sources.urlopen", return_value=io.BytesIO(json.dumps(payload).encode())):
                    with self.assertRaisesRegex(ValueError, message):
                        list(ApiSource(config).read_batch().rows)

    def test_conflicting_orders_and_incomplete_pairs_fail_validation(self):
        row = {"customer_id": 1, "name": "A", "email": "a@example.com", "address": "A St", "order_id": 10, "amount": 50}
        with self.assertRaises(ValueError):
            JoinedCustomerRow.model_validate({**row, "amount": None})
        config = read_tenant_config(TENANTS / "demo" / "config.json")
        with self.assertRaisesRegex(ValueError, "Conflicting amounts"):
            transform_for_tenant([row, {**row, "amount": 100}], config)
