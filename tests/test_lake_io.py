"""Lake I/O helpers: multipart part copying, gzip JSON-lines reads and the write-once Raw snapshot."""

import gzip
import io
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from pipeline import multipart, raw_extract
from pipeline.lake_store import ArtifactConflict, LakeStore


def test_copy_is_exact_and_short_sources_fail():
    target = io.BytesIO()
    multipart._copy_exactly(io.BytesIO(b"abcdef"), target, 4)
    assert target.getvalue() == b"abcd"
    with pytest.raises(OSError):
        multipart._copy_exactly(io.BytesIO(b"ab"), io.BytesIO(), 4)


def test_parts_are_numbered_and_keep_checksum_evidence():
    client = MagicMock()
    client.upload_part.side_effect = [
        {"ETag": "e1", "ChecksumSHA256": "c1", "Other": "x"},
        {"ETag": "e2", "ChecksumSHA256": "c2"},
    ]
    parts = multipart.upload_parts(client, "bucket", "key", "upload", io.BytesIO(b"12345"), 5, 3)
    assert parts == [
        {"PartNumber": 1, "ETag": "e1", "ChecksumSHA256": "c1"},
        {"PartNumber": 2, "ETag": "e2", "ChecksumSHA256": "c2"},
    ]


def test_blank_lines_are_skipped():
    body = io.BytesIO(gzip.compress(b'{"a": 1}\n\n{"a": 2}\n'))
    client = MagicMock()
    client.get_object.return_value = {"Body": body}
    lake = LakeStore(client, "bucket")
    with patch.object(LakeStore, "list_objects", return_value=[{"Key": "unload/0.gz"}]):
        assert list(lake.iter_gzip_json_lines("unload/")) == [{"a": 1}, {"a": 2}]


def _rows():
    yield {"customer_id": 1}


@pytest.fixture
def lake(monkeypatch):
    """A mock lake, with the source build replaced by one that yields a single authoritative row."""
    source = MagicMock()
    source.read_batch.return_value = SimpleNamespace(rows=_rows(), authoritative=True)
    monkeypatch.setattr(raw_extract, "build_source", lambda *args: source)
    return MagicMock()


def write(lake):
    item = SimpleNamespace(source=None, bronze_columns=None)
    config = SimpleNamespace(read_sql=None, queries=SimpleNamespace(extract=None))
    raw_extract._write_raw_snapshot(lake, "raw/key", config, item)


def test_records_are_written_with_their_provenance(lake):
    lake.head.return_value = {"Metadata": {}}
    write(lake)
    metadata = lake.put_records.call_args.kwargs["metadata"]
    assert metadata["authoritative"] == "true"
    assert "captured-at" in metadata


def test_a_concurrent_commit_is_accepted(lake):
    lake.put_records.side_effect = ArtifactConflict("taken")
    lake.head.return_value = {"Metadata": {}}
    write(lake)


def test_a_conflict_without_a_committed_snapshot_is_raised(lake):
    lake.put_records.side_effect = ArtifactConflict("taken")
    lake.head.return_value = None
    with pytest.raises(ArtifactConflict):
        write(lake)


def test_an_uncommitted_write_is_an_error(lake):
    lake.head.return_value = None
    with pytest.raises(RuntimeError):
        write(lake)
