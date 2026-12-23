"""Behavior of ApiSource pagination against the source gateway contract."""

import io
import json
from unittest.mock import patch

import pytest

from pipeline.sources import ApiSource, ApiSourceConfig

PAGE_DEFAULTS = {"total": 3, "snapshot": "s1", "authoritative": True}


def _page(rows, next_offset, **fields):
    return {"rows": rows, "nextOffset": next_offset, **PAGE_DEFAULTS, **fields}


def _read(pages, snapshot_mode="full"):
    config = ApiSourceConfig(type="api", apiSource="fixture", snapshotMode=snapshot_mode)
    responses = [io.BytesIO(json.dumps(page).encode()) for page in pages]
    with (
        patch("pipeline.sources.resolve_secret", return_value="http://gateway"),
        patch("pipeline.sources.urlopen", side_effect=responses) as urlopen,
    ):
        rows = list(ApiSource(config).read_batch().rows)
    return rows, [call.args[0] for call in urlopen.call_args_list]


def test_pages_are_concatenated_in_order():
    rows, _ = _read([_page([{"id": 1}, {"id": 2}], 2), _page([{"id": 3}], None)])
    assert rows == [{"id": 1}, {"id": 2}, {"id": 3}]


def test_later_pages_are_pinned_to_the_first_snapshot():
    _, urls = _read([_page([{"id": 1}, {"id": 2}], 2), _page([{"id": 3}], None)])
    assert "snapshot=" not in urls[0]
    assert "snapshot=s1" in urls[1]
    assert "offset=2" in urls[1]


def test_extra_gateway_fields_are_ignored():
    rows, _ = _read([_page([{"id": 1}], None, total=1, served_by="gateway-2")])
    assert rows == [{"id": 1}]


def test_upsert_mode_accepts_an_unverified_snapshot():
    rows, _ = _read([_page([{"id": 1}], None, total=1, authoritative=False)], snapshot_mode="upsert")
    assert rows == [{"id": 1}]


FIRST = _page([{"id": 1}, {"id": 2}], 2)
CONTRACT_VIOLATIONS = {
    "rows not a list": [_page("nope", None)],
    "row not an object": [_page([1, 2, 3], None)],
    "missing snapshot": [_page([{"id": 1}], None, total=1, snapshot="")],
    "boolean total": [_page([{"id": 1}], None, total=True)],
    "negative total": [_page([], None, total=-1)],
    "string authoritative": [_page([{"id": 1}], None, total=1, authoritative="yes")],
    "missing nextOffset": [{k: v for k, v in _page([{"id": 1}], None).items() if k != "nextOffset"}],
    "snapshot changed": [FIRST, _page([{"id": 3}], None, snapshot="s2")],
    "total changed": [FIRST, _page([{"id": 3}], None, total=4)],
    "authority changed": [FIRST, _page([{"id": 3}], None, authoritative=False)],
    "nextOffset skips rows": [_page([{"id": 1}], 2)],
    "nextOffset past the end": [_page([{"id": 1}, {"id": 2}, {"id": 3}], 3)],
    "empty page with nextOffset": [_page([], 0)],
    "ended early": [_page([{"id": 1}], None)],
    "unverified full snapshot": [_page([{"id": 1}, {"id": 2}, {"id": 3}], None, authoritative=False)],
}


@pytest.mark.parametrize("pages", CONTRACT_VIOLATIONS.values(), ids=CONTRACT_VIOLATIONS.keys())
def test_contract_violations_are_rejected(pages):
    with pytest.raises(ValueError):
        _read(pages)


def test_contract_errors_do_not_echo_row_values():
    with pytest.raises(ValueError) as caught:
        _read([_page([{"id": 1}], None, total="secret-value")])
    assert "secret-value" not in str(caught.value)
