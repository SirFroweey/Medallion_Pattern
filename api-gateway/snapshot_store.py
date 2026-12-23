"""Persist normalized pages on a volume shared by gateway replicas."""

import json
import re
import shutil
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from struct import Struct
from typing import Any
from uuid import uuid4

OFFSET = Struct(">Q")
SNAPSHOT_ID = re.compile(r"[0-9a-f]{32}")


class SnapshotExpired(Exception):
    """The snapshot is unknown, expired or belongs to another query scope."""


class SnapshotStore:
    def __init__(self, root: str | Path, ttl_seconds: int = 120) -> None:
        self.root = Path(root)
        self.ttl_seconds = ttl_seconds
        self.root.mkdir(parents=True, exist_ok=True)

    def create(self, rows: Iterable[dict[str, Any]], scope: Mapping[str, Any], *, authoritative: bool = False) -> str:
        self.remove_expired()
        snapshot = uuid4().hex
        batch_dir = self.root / snapshot
        batch_dir.mkdir()
        total = 0
        try:
            with (batch_dir / "rows.jsonl").open("wb") as data, (batch_dir / "index").open("wb") as index:
                for row in rows:
                    index.write(OFFSET.pack(data.tell()))
                    data.write(json.dumps(row).encode("utf-8") + b"\n")
                    total += 1
            metadata = {
                "scope": scope,
                "authoritative": authoritative,
                "total": total,
                "expires": datetime.now(UTC).timestamp() + self.ttl_seconds,
            }
            (batch_dir / "metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
        except Exception:
            shutil.rmtree(batch_dir)
            raise
        return snapshot

    def read_page(self, snapshot: str, scope: Mapping[str, Any], offset: int, limit: int) -> dict[str, Any]:
        if not SNAPSHOT_ID.fullmatch(snapshot):
            raise SnapshotExpired
        batch_dir = self.root / snapshot
        try:
            metadata = json.loads((batch_dir / "metadata.json").read_text(encoding="utf-8"))
            if metadata["scope"] != scope or metadata["expires"] <= datetime.now(UTC).timestamp():
                raise SnapshotExpired
            total = metadata["total"]
            stop = min(offset + limit, total)
            rows: list[Any] = []
            if offset < stop:
                with (batch_dir / "index").open("rb") as index, (batch_dir / "rows.jsonl").open("rb") as data:
                    index.seek(offset * OFFSET.size)
                    data.seek(OFFSET.unpack(index.read(OFFSET.size))[0])
                    rows = [json.loads(data.readline()) for _ in range(offset, stop)]
        except FileNotFoundError as error:
            raise SnapshotExpired from error
        return {
            "snapshot": snapshot,
            "rows": rows,
            "total": total,
            "nextOffset": stop if stop < total else None,
            "authoritative": metadata.get("authoritative", False),
        }

    def remove_expired(self) -> None:
        now = datetime.now(UTC).timestamp()
        for batch_dir in self.root.iterdir():
            if not SNAPSHOT_ID.fullmatch(batch_dir.name) or not batch_dir.is_dir():
                continue
            try:
                metadata = json.loads((batch_dir / "metadata.json").read_text(encoding="utf-8"))
                if metadata["expires"] <= now:
                    shutil.rmtree(batch_dir, ignore_errors=True)
            except (FileNotFoundError, json.JSONDecodeError):
                # A replica may still be writing this batch, or already removing it.
                continue
