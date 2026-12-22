"""Lake I/O helpers: multipart part copying, gzip JSON-lines reads and the write-once Raw snapshot."""

import gzip
import io
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from pipeline import multipart, raw_extract
from pipeline.lake_store import ArtifactConflict, LakeStore


class MultipartTests(unittest.TestCase):
    def test_copy_is_exact_and_short_sources_fail(self):
        target = io.BytesIO()
        multipart._copy_exactly(io.BytesIO(b"abcdef"), target, 4)
        self.assertEqual(target.getvalue(), b"abcd")
        with self.assertRaises(OSError):
            multipart._copy_exactly(io.BytesIO(b"ab"), io.BytesIO(), 4)

    def test_parts_are_numbered_and_keep_checksum_evidence(self):
        client = MagicMock()
        client.upload_part.side_effect = [
            {"ETag": "e1", "ChecksumSHA256": "c1", "Other": "x"},
            {"ETag": "e2", "ChecksumSHA256": "c2"},
        ]
        parts = multipart.upload_parts(client, "bucket", "key", "upload", io.BytesIO(b"12345"), 5, 3)
        self.assertEqual(parts, [
            {"PartNumber": 1, "ETag": "e1", "ChecksumSHA256": "c1"},
            {"PartNumber": 2, "ETag": "e2", "ChecksumSHA256": "c2"},
        ])  # fmt: skip


class GzipLinesTests(unittest.TestCase):
    def test_blank_lines_are_skipped(self):
        body = io.BytesIO(gzip.compress(b'{"a": 1}\n\n{"a": 2}\n'))
        client = MagicMock()
        client.get_object.return_value = {"Body": body}
        lake = LakeStore(client, "bucket")
        with patch.object(LakeStore, "list_objects", return_value=[{"Key": "unload/0.gz"}]):
            self.assertEqual(list(lake.iter_gzip_json_lines("unload/")), [{"a": 1}, {"a": 2}])


def _rows():
    yield {"customer_id": 1}


class RawSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.lake = MagicMock()
        self.item = SimpleNamespace(source=None, bronze_columns=None)
        self.config = SimpleNamespace(read_sql=None, queries=SimpleNamespace(extract=None))
        source = MagicMock()
        source.read_batch.return_value = SimpleNamespace(rows=_rows(), authoritative=True)
        patcher = patch("pipeline.raw_extract.build_source", return_value=source)
        patcher.start()
        self.addCleanup(patcher.stop)

    def write(self):
        raw_extract._write_raw_snapshot(self.lake, "raw/key", self.config, self.item)

    def test_records_are_written_with_their_provenance(self):
        self.lake.head.return_value = {"Metadata": {}}
        self.write()
        _, kwargs = self.lake.put_records.call_args
        self.assertEqual(kwargs["metadata"]["authoritative"], "true")
        self.assertIn("captured-at", kwargs["metadata"])

    def test_a_concurrent_commit_is_accepted(self):
        self.lake.put_records.side_effect = ArtifactConflict("taken")
        self.lake.head.return_value = {"Metadata": {}}
        self.write()

    def test_a_conflict_without_a_committed_snapshot_is_raised(self):
        self.lake.put_records.side_effect = ArtifactConflict("taken")
        self.lake.head.return_value = None
        with self.assertRaises(ArtifactConflict):
            self.write()

    def test_an_uncommitted_write_is_an_error(self):
        self.lake.head.return_value = None
        with self.assertRaises(RuntimeError):
            self.write()


if __name__ == "__main__":
    unittest.main()
