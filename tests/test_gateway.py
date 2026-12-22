"""Behavior of the source API gateway: the HTTP JSON adapter, DummyJSON paging and the /v1/rows endpoint."""

import json
import sys
import tempfile
import threading
import unittest
from functools import partial
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "api-gateway"))
from adapters import http_json_rows
from app import GatewayHandler
from dummyjson_adapter import read_pages
from snapshot_store import SnapshotStore

BASE = {"url": "https://vendor.example/orders", "rowsKey": "rows"}


def _adapter(payload, **config):
    with patch("adapters.read_json", return_value=payload) as read_json:
        batch = http_json_rows({**BASE, **config})
    return batch, read_json.call_args


class HttpJsonAdapterTests(unittest.TestCase):
    def test_counted_complete_snapshot_is_authoritative(self):
        batch, _ = _adapter({"rows": [{"id": 1}], "total": 1}, completeSnapshot=True)
        self.assertEqual((batch.rows, batch.authoritative), ([{"id": 1}], True))

    def test_uncounted_or_unflagged_responses_are_not_authoritative(self):
        self.assertFalse(_adapter({"rows": [{"id": 1}]})[0].authoritative)
        self.assertFalse(_adapter({"rows": [{"id": 1}], "total": 1})[0].authoritative)

    def test_bare_array_payload(self):
        with patch("adapters.read_json", return_value=[{"id": 1}]):
            batch = http_json_rows({"url": BASE["url"]})
        self.assertEqual((batch.rows, batch.authoritative), ([{"id": 1}], False))

    def test_account_and_credentials_reach_the_request(self):
        config = {"url": "https://vendor.example/{accountId}/orders", "accountId": "a/b", "apiSecretName": "TOKEN"}
        with patch.dict("os.environ", {"TOKEN": "fixture"}):
            _, call = _adapter({"rows": []}, **config)
        url, headers = call.args
        self.assertEqual(url, "https://vendor.example/a%2Fb/orders")
        self.assertEqual(headers["Authorization"], "Bearer fixture")

    def test_response_limit_is_passed_and_validated(self):
        _, call = _adapter({"rows": []}, maxResponseBytes=1024)
        self.assertEqual(call.kwargs["max_bytes"], 1024)
        for bad in (0, True, "1", 65 * 1024 * 1024):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                _adapter({"rows": []}, maxResponseBytes=bad)

    def test_contract_violations(self):
        cases = {
            "rows not a list": ({"rows": {}}, {}),
            "another page": ({"rows": [], "next": "p2"}, {}),
            "custom next key": ({"rows": [], "cursor": "c"}, {"nextPageKey": "cursor"}),
            "count mismatch": ({"rows": [{"id": 1}], "total": 2}, {}),
            "boolean count": ({"rows": [{"id": 1}], "total": True}, {}),
            "complete without count": ({"rows": [{"id": 1}]}, {"completeSnapshot": True}),
            "custom total key mismatch": ({"rows": [{"id": 1}], "count": 5}, {"totalKey": "count"}),
        }
        for name, (payload, config) in cases.items():
            with self.subTest(name), self.assertRaises(ValueError):
                _adapter(payload, **config)


def _dummy_pages(pages):
    responses = iter(pages)
    return lambda url, parse_float=float: next(responses)


class DummyJsonPagingTests(unittest.TestCase):
    def test_pages_until_total(self):
        pages = [{"users": [{"id": 1}], "total": 2, "skip": 0}, {"users": [{"id": 2}], "total": 2, "skip": 1}]
        self.assertEqual(read_pages("https://d.example", "users", "id", _dummy_pages(pages)), [{"id": 1}, {"id": 2}])

    def test_invalid_pages(self):
        first = {"users": [{"id": 1}], "total": 2, "skip": 0}
        cases = {
            "string total": [{"users": [], "total": "2", "skip": 0}],
            "wrong skip": [{"users": [{"id": 1}], "total": 2, "skip": 5}],
            "total changed": [first, {"users": [{"id": 2}], "total": 3, "skip": 1}],
            "duplicate id": [first, {"users": [{"id": 1}], "total": 2, "skip": 1}],
            "empty page": [first, {"users": [], "total": 2, "skip": 1}],
            "overshoot": [{"users": [{"id": 1}, {"id": 2}, {"id": 3}], "total": 2, "skip": 0}],
        }
        for name, pages in cases.items():
            with self.subTest(name), self.assertRaises(ValueError):
                read_pages("https://d.example", "users", "id", _dummy_pages(pages))


class QuietHandler(GatewayHandler):
    def log_message(self, format, *args):
        """Keep request logs out of the test output."""


class GatewayEndpointTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.folder = tempfile.TemporaryDirectory()
        integrations = {"fixture": {"adapter": "fixture", "file": "demo_rows.json"}}
        handler = partial(QuietHandler, integrations=integrations, snapshots=SnapshotStore(cls.folder.name))
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.folder.cleanup()

    def get(self, path):
        try:
            with urlopen(self.base + path, timeout=5) as response:
                return response.status, json.load(response)
        except HTTPError as error:
            return error.code, json.load(error)

    def test_status_codes(self):
        cases = {
            "/health": 200,
            "/nope": 404,
            "/v1/rows": 400,
            "/v1/rows?api-source=fixture&limit=0": 400,
            "/v1/rows?api-source=fixture&offset=-1": 400,
            "/v1/rows?api-source=fixture&offset=x": 400,
            "/v1/rows?api-source=unknown": 404,
            "/v1/rows?api-source=fixture": 200,
            "/v1/rows?api-source=fixture&snapshot=" + "0" * 32: 409,
        }
        for path, status in cases.items():
            with self.subTest(path):
                self.assertEqual(self.get(path)[0], status)

    def test_paging_through_a_snapshot(self):
        _, first = self.get("/v1/rows?api-source=fixture&limit=1")
        self.assertTrue(first["authoritative"])
        _, second = self.get(f"/v1/rows?api-source=fixture&limit=1&offset=1&snapshot={first['snapshot']}")
        self.assertEqual(second["snapshot"], first["snapshot"])
        self.assertEqual(second["total"], first["total"])

    def test_filtered_snapshot_is_not_authoritative(self):
        status, page = self.get("/v1/rows?api-source=fixture&customer_id=1")
        self.assertEqual(status, 200)
        self.assertFalse(page["authoritative"])
        self.assertTrue(all(row["customer_id"] == 1 for row in page["rows"]))


if __name__ == "__main__":
    unittest.main()
