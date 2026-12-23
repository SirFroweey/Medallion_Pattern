"""S3 object keys, I/O and conditional writes."""

import gzip
import json
from collections.abc import Iterable, Iterator
from contextlib import closing
from datetime import date
from hashlib import file_digest, sha256
from pathlib import Path
from tempfile import SpooledTemporaryFile
from typing import IO, Any

from pipeline.multipart import SPOOL_LIMIT, put_multipart
from pipeline.serialization import json_line


def date_partitions(day: date) -> list[str]:
    return [f"{day.year:04d}", f"{day.month:02d}", f"{day.day:02d}"]


def partition_prefix(tenant_id: str, layer: str, object_id: str, day: date, batch_id: str) -> str:
    year, month, date = date_partitions(day)
    return f"tenant={tenant_id}/{layer}/{object_id}/year={year}/month={month}/day={date}/batch={batch_id}"


def charts_prefix(tenant_id: str) -> str:
    """Where each dbt layer's latest rendered quality board is kept."""
    return f"tenant={tenant_id}/charts/"


def silver_release_key(tenant_id: str, object_id: str) -> str:
    """Points at the entity's last Silver snapshot that passed its tests; also the entity asset's URI."""
    return f"tenant={tenant_id}/control/silver-release/{object_id}.json"


def gold_export_prefix(tenant_id: str, object_id: str, export_id: str) -> str:
    """Temporary UNLOAD files for a Gold load. aws/template.json expires everything under gold-exports/."""
    return f"gold-exports/tenant={tenant_id}/{object_id}/{export_id}/"


class ArtifactConflict(RuntimeError):
    """An immutable object already exists with different content, or is missing when it should exist."""


class LakeStore:
    """One bucket of the lake. Immutable writes are conditional, so a retry never overwrites a different object."""

    def __init__(self, client: Any, bucket: str) -> None:
        self.client = client
        self.bucket = bucket

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"

    def head(self, key: str) -> dict[str, Any] | None:
        try:
            return self.client.head_object(Bucket=self.bucket, Key=key)
        except self.client.exceptions.ClientError as error:
            if error.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
                raise
            return None

    def get_json(self, key: str) -> Any:
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
        except self.client.exceptions.NoSuchKey:
            return None
        with closing(response["Body"]) as stream:
            return json.load(stream)

    def checksum(self, key: str) -> str:
        head = self.head(key)
        if head is None:
            raise ArtifactConflict(f"Expected immutable object is missing: {key}")
        known_hash = head.get("Metadata", {}).get("sha256")
        if known_hash is not None:
            return known_hash
        # Objects written before checksums were recorded can still be verified.
        response = self.client.get_object(Bucket=self.bucket, Key=key)
        digest = sha256()
        with closing(response["Body"]) as body:
            for chunk in body.iter_chunks():
                digest.update(chunk)
        return digest.hexdigest()

    def put(
        self,
        key: str,
        body: bytes,
        content_type: str,
        *,
        digest: str,
        metadata: dict[str, str] | None = None,
        immutable: bool = True,
    ) -> None:
        options: dict[str, str] = {"IfNoneMatch": "*"} if immutable else {}
        try:
            self.client.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=body,
                ContentType=content_type,
                Metadata={**(metadata or {}), "sha256": digest},
                **options,
            )
        except self.client.exceptions.ClientError as error:
            if not immutable or error.response["Error"]["Code"] not in {"PreconditionFailed", "412"}:
                raise
            if self.checksum(key) != digest:
                raise ArtifactConflict(f"Immutable object differs on retry: {key}") from error

    def put_json(self, key: str, value: Any, *, immutable: bool = True) -> None:
        body = json_line(value).encode("utf-8")
        self.put(key, body, "application/json", digest=sha256(body).hexdigest(), immutable=immutable)

    def put_file(
        self, key: str, stream: IO[bytes], content_type: str, *, digest: str, metadata: dict[str, str] | None = None
    ) -> None:
        size = stream.seek(0, 2)
        stream.seek(0)
        if size <= SPOOL_LIMIT:
            self.put(key, stream.read(), content_type, digest=digest, metadata=metadata)
            return
        try:
            put_multipart(
                self.client,
                self.bucket,
                key,
                stream,
                size,
                content_type,
                {**(metadata or {}), "sha256": digest},
            )
        except self.client.exceptions.ClientError as error:
            code = error.response["Error"]["Code"]
            if code not in {"PreconditionFailed", "412"}:
                raise
            if self.checksum(key) != digest:
                raise ArtifactConflict(f"Immutable object differs on retry: {key}") from error

    def put_records(self, key: str, records: Iterable[Any], *, metadata: dict[str, str] | None = None) -> str:
        digest = sha256()
        with SpooledTemporaryFile(max_size=SPOOL_LIMIT, mode="w+b") as stream:
            for record in records:
                row = json_line(record).encode("utf-8")
                stream.write(row)
                digest.update(row)
            checksum = digest.hexdigest()
            self.put_file(key, stream, "application/x-ndjson", digest=checksum, metadata=metadata)
        return checksum

    def put_parquet(self, key: str, path: Path | str) -> None:
        with Path(path).open("rb") as stream:
            digest = file_digest(stream, "sha256").hexdigest()
            self.put_file(key, stream, "application/vnd.apache.parquet", digest=digest)

    def list_objects(self, prefix: str) -> Iterator[dict[str, Any]]:
        pager = self.client.get_paginator("list_objects_v2")
        for page in pager.paginate(Bucket=self.bucket, Prefix=prefix):
            yield from page.get("Contents", [])

    def iter_gzip_json_lines(self, prefix: str) -> Iterator[Any]:
        """Stream rows from gzip JSON-lines files under a prefix, such as an Athena UNLOAD export."""
        for entry in self.list_objects(prefix):
            response = self.client.get_object(Bucket=self.bucket, Key=entry["Key"])
            with closing(response["Body"]) as body, gzip.GzipFile(fileobj=body) as stream:
                yield from (json.loads(line) for line in stream if line.strip())
