"""Behavior of the source API gateway: the HTTP JSON adapter, DummyJSON paging and the /v1/rows endpoint."""

import json
import threading
from functools import partial
from http.server import ThreadingHTTPServer
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest
from adapters import http_json_rows
from app import GatewayHandler
from dummyjson_adapter import read_pages
from snapshot_store import SnapshotStore

BASE = {"url": "https://vendor.example/orders", "rowsKey": "rows"}
ACCOUNT_URL = {"url": "https://vendor.example/{accountId}/orders", "accountId": "a/b", "apiSecretName": "TOKEN"}


def _adapter(payload, **config):
    with patch("adapters.read_json", return_value=payload) as read_json:
        batch = http_json_rows({**BASE, **config})
    return batch, read_json.call_args


# HTTP JSON adapter


def test_counted_complete_snapshot_is_authoritative():
    batch, _ = _adapter({"rows": [{"id": 1}], "total": 1}, completeSnapshot=True)
    assert (batch.rows, batch.authoritative) == ([{"id": 1}], True)


@pytest.mark.parametrize("payload", [{"rows": [{"id": 1}]}, {"rows": [{"id": 1}], "total": 1}])
def test_uncounted_or_unflagged_responses_are_not_authoritative(payload):
    assert not _adapter(payload)[0].authoritative


def test_bare_array_payload():
    with patch("adapters.read_json", return_value=[{"id": 1}]):
        batch = http_json_rows({"url": BASE["url"]})
    assert (batch.rows, batch.authoritative) == ([{"id": 1}], False)


def test_account_id_is_escaped_into_the_url(monkeypatch):
    monkeypatch.setenv("TOKEN", "fixture")
    _, call = _adapter({"rows": []}, **ACCOUNT_URL)
    assert call.args[0] == "https://vendor.example/a%2Fb/orders"


def test_api_secret_becomes_a_bearer_token(monkeypatch):
    monkeypatch.setenv("TOKEN", "fixture")
    _, call = _adapter({"rows": []}, **ACCOUNT_URL)
    assert call.args[1]["Authorization"] == "Bearer fixture"


def test_response_limit_reaches_the_request():
    _, call = _adapter({"rows": []}, maxResponseBytes=1024)
    assert call.kwargs["max_bytes"] == 1024


@pytest.mark.parametrize("bad", [0, True, "1", 65 * 1024 * 1024])
def test_invalid_response_limits_are_rejected(bad):
    with pytest.raises(ValueError):
        _adapter({"rows": []}, maxResponseBytes=bad)


@pytest.mark.parametrize(
    ("payload", "config"),
    [
        pytest.param({"rows": {}}, {}, id="rows not a list"),
        pytest.param({"rows": [], "next": "p2"}, {}, id="another page"),
        pytest.param({"rows": [], "cursor": "c"}, {"nextPageKey": "cursor"}, id="custom next key"),
        pytest.param({"rows": [{"id": 1}], "total": 2}, {}, id="count mismatch"),
        pytest.param({"rows": [{"id": 1}], "total": True}, {}, id="boolean count"),
        pytest.param({"rows": [{"id": 1}]}, {"completeSnapshot": True}, id="complete without count"),
        pytest.param({"rows": [{"id": 1}], "count": 5}, {"totalKey": "count"}, id="custom total key mismatch"),
    ],
)
def test_contract_violations(payload, config):
    with pytest.raises(ValueError):
        _adapter(payload, **config)


# DummyJSON paging


def _dummy_pages(pages):
    responses = iter(pages)
    return lambda url, parse_float=float: next(responses)


FIRST_PAGE = {"users": [{"id": 1}], "total": 2, "skip": 0}


def test_pages_until_total():
    pages = [FIRST_PAGE, {"users": [{"id": 2}], "total": 2, "skip": 1}]
    assert read_pages("https://d.example", "users", "id", _dummy_pages(pages)) == [{"id": 1}, {"id": 2}]


@pytest.mark.parametrize(
    "pages",
    [
        pytest.param([{"users": [], "total": "2", "skip": 0}], id="string total"),
        pytest.param([{"users": [{"id": 1}], "total": 2, "skip": 5}], id="wrong skip"),
        pytest.param([FIRST_PAGE, {"users": [{"id": 2}], "total": 3, "skip": 1}], id="total changed"),
        pytest.param([FIRST_PAGE, {"users": [{"id": 1}], "total": 2, "skip": 1}], id="duplicate id"),
        pytest.param([FIRST_PAGE, {"users": [], "total": 2, "skip": 1}], id="empty page"),
        pytest.param([{"users": [{"id": 1}, {"id": 2}, {"id": 3}], "total": 2, "skip": 0}], id="overshoot"),
    ],
)
def test_invalid_pages(pages):
    with pytest.raises(ValueError):
        read_pages("https://d.example", "users", "id", _dummy_pages(pages))


# GET /v1/rows


class QuietHandler(GatewayHandler):
    def log_message(self, format, *args):
        """Keep request logs out of the test output."""


@pytest.fixture(scope="module")
def gateway(tmp_path_factory):
    """Base URL of a gateway serving the bundled fixture rows."""
    integrations = {"fixture": {"adapter": "fixture", "file": "demo_rows.json"}}
    snapshots = SnapshotStore(tmp_path_factory.mktemp("snapshots"))
    server = ThreadingHTTPServer(
        ("127.0.0.1", 0), partial(QuietHandler, integrations=integrations, snapshots=snapshots)
    )
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def _get(base, path):
    try:
        with urlopen(base + path, timeout=5) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


@pytest.mark.parametrize(
    ("path", "status"),
    [
        ("/health", 200),
        ("/nope", 404),
        ("/v1/rows", 400),
        ("/v1/rows?api-source=fixture&limit=0", 400),
        ("/v1/rows?api-source=fixture&offset=-1", 400),
        ("/v1/rows?api-source=fixture&offset=x", 400),
        ("/v1/rows?api-source=unknown", 404),
        ("/v1/rows?api-source=fixture", 200),
        ("/v1/rows?api-source=fixture&snapshot=" + "0" * 32, 409),
    ],
)
def test_status_codes(gateway, path, status):
    assert _get(gateway, path)[0] == status


def test_paging_through_a_snapshot(gateway):
    _, first = _get(gateway, "/v1/rows?api-source=fixture&limit=1")
    assert first["authoritative"]
    _, second = _get(gateway, f"/v1/rows?api-source=fixture&limit=1&offset=1&snapshot={first['snapshot']}")
    assert second["snapshot"] == first["snapshot"]
    assert second["total"] == first["total"]


def test_filtered_snapshot_is_not_authoritative(gateway):
    status, page = _get(gateway, "/v1/rows?api-source=fixture&customer_id=1")
    assert status == 200
    assert not page["authoritative"]
    assert all(row["customer_id"] == 1 for row in page["rows"])
