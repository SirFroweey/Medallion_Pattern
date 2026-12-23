"""Read Parquet through DuckDB in bounded batches with configurable spill."""

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb

from pipeline.config import ResourceConfig


def iter_parquet_batches(path: Path, query: str, limits: ResourceConfig) -> Iterator[list[dict[str, Any]]]:
    spill = path.parent / "spill"
    spill.mkdir(exist_ok=True)
    settings: dict[str, str | bool | int | float | list[str]] = {
        "memory_limit": limits.duckdb_memory,
        "threads": limits.duckdb_threads,
        "temp_directory": str(spill),
    }
    with duckdb.connect(config=settings) as connection:
        result = connection.execute(query, [str(path)])
        columns = [column[0] for column in result.description]
        while rows := result.fetchmany(limits.batch_rows):
            yield [dict(zip(columns, row, strict=True)) for row in rows]


def iter_parquet_rows(path: Path, query: str, limits: ResourceConfig) -> Iterator[dict[str, Any]]:
    for batch in iter_parquet_batches(path, query, limits):
        yield from batch
