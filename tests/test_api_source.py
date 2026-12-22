"""Behavior of ApiSource pagination against the source gateway contract."""

import io
import json
import unittest
from unittest.mock import patch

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


class ApiSourceTests(unittest.TestCase):
    def test_pages_are_concatenated_in_order(self):
        rows, _ = _read([_page([{"id": 1}, {"id": 2}], 2), _page([{"id": 3}], None)])
        self.assertEqual(rows, [{"id": 1}, {"id": 2}, {"id": 3}])

    def test_later_pages_are_pinned_to_the_first_snapshot(self):
        _, urls = _read([_page([{"id": 1}, {"id": 2}], 2), _page([{"id": 3}], None)])
        self.assertNotIn("snapshot=", urls[0])
        self.assertIn("snapshot=s1", urls[1])
        self.assertIn("offset=2", urls[1])

    def test_extra_gateway_fields_are_ignored(self):
        rows, _ = _read([_page([{"id": 1}], None, total=1, served_by="gateway-2")])
        self.assertEqual(rows, [{"id": 1}])

    def test_upsert_mode_accepts_an_unverified_snapshot(self):
        rows, _ = _read([_page([{"id": 1}], None, total=1, authoritative=False)], snapshot_mode="upsert")
        self.assertEqual(rows, [{"id": 1}])

    def test_contract_violations_are_rejected(self):
        first = _page([{"id": 1}, {"id": 2}], 2)
        cases = {
            "rows not a list": [_page("nope", None)],
            "row not an object": [_page([1, 2, 3], None)],
            "missing snapshot": [_page([{"id": 1}], None, total=1, snapshot="")],
            "boolean total": [_page([{"id": 1}], None, total=True)],
            "negative total": [_page([], None, total=-1)],
            "string authoritative": [_page([{"id": 1}], None, total=1, authoritative="yes")],
            "missing nextOffset": [{k: v for k, v in _page([{"id": 1}], None).items() if k != "nextOffset"}],
            "snapshot changed": [first, _page([{"id": 3}], None, snapshot="s2")],
            "total changed": [first, _page([{"id": 3}], None, total=4)],
            "authority changed": [first, _page([{"id": 3}], None, authoritative=False)],
            "nextOffset skips rows": [_page([{"id": 1}], 2)],
            "nextOffset past the end": [_page([{"id": 1}, {"id": 2}, {"id": 3}], 3)],
            "empty page with nextOffset": [_page([], 0)],
            "ended early": [_page([{"id": 1}], None)],
            "unverified full snapshot": [_page([{"id": 1}, {"id": 2}, {"id": 3}], None, authoritative=False)],
        }
        for name, pages in cases.items():
            with self.subTest(name), self.assertRaises(ValueError):
                _read(pages)

    def test_contract_errors_do_not_echo_row_values(self):
        with self.assertRaises(ValueError) as caught:
            _read([_page([{"id": 1}], None, total="secret-value")])
        self.assertNotIn("secret-value", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
