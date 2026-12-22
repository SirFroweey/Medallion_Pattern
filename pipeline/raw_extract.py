"""Source system -> Raw: land one entity's extracted rows in the lake as newline-delimited JSON."""

from contextlib import closing
from datetime import UTC, datetime
from hashlib import sha256

from pipeline.aws_backend import aws_client
from pipeline.lake_store import ArtifactConflict, LakeStore, partition_prefix
from pipeline.sources import build_source

RAW_FILE = "rows.jsonl"


def batch_id(run_id):
    return sha256(run_id.encode("utf-8")).hexdigest()[:32]


def raw_key(tenant_id, object_id, partition_day, extraction_id):
    return f"{partition_prefix(tenant_id, 'raw', object_id, partition_day, extraction_id)}/{RAW_FILE}"


def landed_complete(config, object_id, partition_day, extraction_id):
    """Whether this batch was a complete copy of the source when it was extracted, whatever the config says now."""
    key = raw_key(config.tenant_id, object_id, partition_day, extraction_id)
    with aws_client("s3") as client:
        head = LakeStore(client, config.aws.bucket).head(key)
    if head is None:
        raise RuntimeError(f"Raw batch is missing: {key}")
    return head.get("Metadata", {}).get("authoritative") == "true"


def land_raw(config, object_id, partition_day, extraction_id):
    """Write the source rows once per extraction; a retry reuses the committed snapshot."""
    item = config.object_config(object_id)
    key = raw_key(config.tenant_id, object_id, partition_day, extraction_id)
    with aws_client("s3") as client:
        lake = LakeStore(client, config.aws.bucket)
        if lake.head(key) is None:
            captured_at = datetime.now(UTC).isoformat(timespec="microseconds")
            source = build_source(item.source, config.read_sql, item.bronze_columns, config.queries.extract)
            batch = source.read_batch()
            try:
                with closing(batch.rows):
                    lake.put_records(
                        key,
                        batch.rows,
                        metadata={
                            "captured-at": captured_at,
                            "authoritative": str(batch.authoritative).lower(),
                        },
                    )
            except ArtifactConflict:
                # A concurrent attempt may already have committed the canonical Raw snapshot.
                if lake.head(key) is None:
                    raise
            if lake.head(key) is None:
                raise RuntimeError("Raw snapshot was not committed.")
    return {"object_id": object_id, "raw_key": key}
