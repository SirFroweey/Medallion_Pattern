"""S3 object keys, I/O and conditional writes."""

import gzip
import json
from contextlib import closing
from hashlib import file_digest, sha256
from pathlib import Path
from tempfile import SpooledTemporaryFile

from pipeline.multipart import SPOOL_LIMIT, put_multipart
from pipeline.serialization import json_line


def date_partitions(day):
    return [f"{day.year:04d}", f"{day.month:02d}", f"{day.day:02d}"]


def partition_prefix(tenant_id, layer, object_id, day, batch_id):
    year, month, date = date_partitions(day)
    return f"tenant={tenant_id}/{layer}/{object_id}/year={year}/month={month}/day={date}/batch={batch_id}"


def charts_prefix(tenant_id):
    """Where each dbt layer's latest rendered quality board is kept."""
    return f"tenant={tenant_id}/charts/"


def silver_release_key(tenant_id, object_id):
    """Points at the entity's last Silver snapshot that passed its tests; also the entity asset's URI."""
    return f"tenant={tenant_id}/control/silver-release/{object_id}.json"


def gold_export_prefix(tenant_id, object_id, export_id):
    """Temporary UNLOAD files for a Gold load. aws/template.json expires everything under gold-exports/."""
    return f"gold-exports/tenant={tenant_id}/{object_id}/{export_id}/"


class ArtifactConflict(RuntimeError):
    pass


class LakeStore:
    def __init__(self, client, bucket):
        self.client = client
        self.bucket = bucket

    def uri(self, key):
        return f"s3://{self.bucket}/{key}"

    def head(self, key):
        try:
            return self.client.head_object(Bucket=self.bucket, Key=key)
        except self.client.exceptions.ClientError as error:
            if error.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
                raise
            return None

    def get_json(self, key):
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
        except self.client.exceptions.NoSuchKey:
            return None
        with closing(response["Body"]) as stream:
            return json.load(stream)

    def checksum(self, key):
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

    def put(self, key, body, content_type, *, digest, metadata=None, immutable=True):
        options = {"IfNoneMatch": "*"} if immutable else {}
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

    def put_json(self, key, value, *, immutable=True):
        body = json_line(value).encode("utf-8")
        self.put(key, body, "application/json", digest=sha256(body).hexdigest(), immutable=immutable)

    def put_file(self, key, stream, content_type, *, digest, metadata=None):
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

    def put_records(self, key, records, *, metadata=None):
        digest = sha256()
        with SpooledTemporaryFile(max_size=SPOOL_LIMIT, mode="w+b") as stream:
            for record in records:
                row = json_line(record).encode("utf-8")
                stream.write(row)
                digest.update(row)
            checksum = digest.hexdigest()
            self.put_file(key, stream, "application/x-ndjson", digest=checksum, metadata=metadata)
        return checksum

    def put_parquet(self, key, path):
        with Path(path).open("rb") as stream:
            digest = file_digest(stream, "sha256").hexdigest()
            self.put_file(key, stream, "application/vnd.apache.parquet", digest=digest)

    def list_objects(self, prefix):
        pager = self.client.get_paginator("list_objects_v2")
        for page in pager.paginate(Bucket=self.bucket, Prefix=prefix):
            yield from page.get("Contents", [])

    def iter_gzip_json_lines(self, prefix):
        """Stream rows from gzip JSON-lines files under a prefix, such as an Athena UNLOAD export."""
        for entry in self.list_objects(prefix):
            response = self.client.get_object(Bucket=self.bucket, Key=entry["Key"])
            with closing(response["Body"]) as body, gzip.GzipFile(fileobj=body) as stream:
                for line in stream:
                    if line.strip():
                        yield json.loads(line)
