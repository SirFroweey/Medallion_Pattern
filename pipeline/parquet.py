"""Read Parquet through DuckDB in bounded batches with configurable spill."""

import duckdb


def iter_parquet_batches(path, query, limits):
    spill = path.parent / "spill"
    spill.mkdir(exist_ok=True)
    settings = {
        "memory_limit": limits.duckdb_memory,
        "threads": limits.duckdb_threads,
        "temp_directory": str(spill),
    }
    with duckdb.connect(config=settings) as connection:
        result = connection.execute(query, [str(path)])
        columns = [column[0] for column in result.description]
        while rows := result.fetchmany(limits.batch_rows):
            yield [dict(zip(columns, row, strict=True)) for row in rows]


def iter_parquet_rows(path, query, limits):
    for batch in iter_parquet_batches(path, query, limits):
        yield from batch
