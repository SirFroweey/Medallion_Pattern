"""Acquire source rows and preserve a local or S3 Raw snapshot."""

from contextlib import closing
from datetime import date
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TypedDict

from pipeline import aws_backend
from pipeline.config import DATA, ObjectConfig, TenantConfig
from pipeline.serialization import write_json_array
from pipeline.sources import build_source


class RawSnapshot(TypedDict):
    """Where the Raw rows were kept, and whether they are a complete copy of the source."""

    reference: str
    authoritative: bool


def extract(config: TenantConfig, item: ObjectConfig, partition_day: date) -> RawSnapshot:
    source = build_source(item.source, config.read_sql, item.bronze_columns, config.queries.extract)
    batch = source.read_batch()
    raw = DATA / "raw" / config.tenant_id / item.object_id / partition_day.isoformat() / "source_rows.json"
    raw.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=raw.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            with closing(batch.rows):
                write_json_array(stream, batch.rows)
            stream.close()
            temporary.replace(raw)
        finally:
            stream.close()
            temporary.unlink(missing_ok=True)
    reference = str(raw)
    if config.aws is not None:
        reference = aws_backend.upload_partition_file(
            config.aws, config.tenant_id, partition_day, f"raw/{item.object_id}", raw
        )
    return {"reference": reference, "authoritative": batch.authoritative}
