"""Read SQL sources or call the internal source API gateway."""

import json
import os
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from string import Formatter
from typing import Annotated, Any, Literal, Protocol
from urllib.parse import urlencode
from urllib.request import urlopen

import psycopg
from pydantic import BaseModel, ConfigDict, Field, model_validator

from pipeline.contracts import BigInt

SecretName = Annotated[str, Field(pattern=r"^[A-Z_][A-Z0-9_]*$")]
Identifier = Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")]
IdentifierPath = Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$")]


class SourceFilters(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)

    customer_id: BigInt | None = Field(default=None, alias="customerId")
    order_id: BigInt | None = Field(default=None, alias="orderId")


class SourceOptions(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    filters: SourceFilters = Field(default_factory=SourceFilters)
    snapshotMode: Literal["upsert", "full"] = "upsert"

    @model_validator(mode="after")
    def validate_snapshot_scope(self):
        if self.snapshotMode == "full" and self.filters.model_dump(exclude_none=True):
            raise ValueError("Filtered extracts must use upsert mode.")
        return self


class SqlSourceConfig(SourceOptions):
    type: Literal["sql"]
    dialect: Literal["postgresql", "sqlite"]
    dbSecretName: SecretName
    queryFile: Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]+\.sql$")]
    identifiers: dict[Identifier, IdentifierPath] = Field(default_factory=dict)
    fetchSize: int = Field(1000, ge=1, le=100000)


class ApiSourceConfig(SourceOptions):
    type: Literal["api"]
    apiSource: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,62}$")]


SourceConfig = Annotated[SqlSourceConfig | ApiSourceConfig, Field(discriminator="type")]


def resolve_secret(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Set environment variable {name} for this connection.")
    return value


@dataclass(frozen=True)
class SourceBatch:
    rows: Iterator[dict[str, Any]]
    authoritative: bool


class SourceAdapter(Protocol):
    def read_batch(self) -> SourceBatch:
        """Return source rows and whether they may replace the Gold snapshot."""


def connect_sqlite(database: str):
    uri = f"{Path(database).resolve().as_uri()}?mode=ro"
    return sqlite3.connect(uri, uri=True)


def client_cursor(connection):
    return connection.cursor()


def server_side_cursor(connection):
    """Keep the result set on the server so fetchmany pulls one page at a time."""
    return connection.cursor(name="pipeline_extract")


@dataclass(frozen=True)
class SqlDialect:
    connect: Callable[[str], Any]
    open_cursor: Callable[[Any], Any]


SQL_DIALECTS = {
    "postgresql": SqlDialect(psycopg.connect, server_side_cursor),
    "sqlite": SqlDialect(connect_sqlite, client_cursor),
}


class SqlSource:
    def __init__(self, config: SqlSourceConfig, query: str, parameters=None):
        self.config = config
        self.query = query
        self.parameters = parameters

    def read_batch(self) -> SourceBatch:
        return SourceBatch(self.iter_rows(), self.config.snapshotMode == "full")

    def iter_rows(self) -> Iterator[dict[str, Any]]:
        dialect = SQL_DIALECTS[self.config.dialect]
        with closing(dialect.connect(resolve_secret(self.config.dbSecretName))) as connection:
            with closing(dialect.open_cursor(connection)) as cursor:
                if self.parameters is None:
                    cursor.execute(self.query)
                else:
                    cursor.execute(self.query, self.parameters)
                columns = [column[0] for column in cursor.description]
                while records := cursor.fetchmany(self.config.fetchSize):
                    for row in records:
                        yield dict(zip(columns, row, strict=True))


class ApiSource:
    def __init__(self, config: ApiSourceConfig):
        self.config = config

    def read_batch(self) -> SourceBatch:
        return SourceBatch(self.iter_rows(), self.config.snapshotMode == "full")

    def iter_rows(self) -> Iterator[dict[str, Any]]:
        base_url = resolve_secret("SOURCE_API_GATEWAY_URL").rstrip("/")
        params = {"api-source": self.config.apiSource, **self.config.filters.model_dump(exclude_none=True)}
        offset = 0
        expected_total = None
        complete = None
        while True:
            query = urlencode({**params, "offset": offset})
            with urlopen(f"{base_url}/v1/rows?{query}", timeout=120) as response:
                payload = json.load(response)

            batch = payload.get("rows") if isinstance(payload, dict) else None
            if not isinstance(batch, list) or any(not isinstance(row, dict) for row in batch):
                raise ValueError("The source gateway must return a rows array of objects.")
            snapshot = payload.get("snapshot")
            if not isinstance(snapshot, str) or not snapshot or params.get("snapshot", snapshot) != snapshot:
                raise ValueError("The source gateway returned an invalid snapshot.")
            total = payload.get("total")
            authoritative = payload.get("authoritative", False)
            if type(total) is not int or total < 0 or type(authoritative) is not bool:
                raise ValueError("The source gateway returned invalid snapshot metadata.")
            if expected_total is None:
                expected_total, complete = total, authoritative
            if total != expected_total or authoritative != complete:
                raise ValueError("The source gateway changed metadata during pagination.")
            if "nextOffset" not in payload:
                raise ValueError("The source gateway response is missing nextOffset.")
            next_offset = payload["nextOffset"]
            if next_offset is None:
                if offset + len(batch) != expected_total:
                    raise ValueError("The gateway snapshot ended before all rows arrived.")
                if self.config.snapshotMode == "full" and not complete:
                    raise ValueError("The API gateway did not verify a complete source snapshot.")
                yield from batch
                return
            if (
                type(next_offset) is not int
                or not batch
                or next_offset != offset + len(batch)
                or next_offset >= expected_total
            ):
                raise ValueError("The source gateway returned an invalid nextOffset.")
            yield from batch
            params["snapshot"] = snapshot
            offset = next_offset


def quote_identifier(path):
    return ".".join('"' + segment.replace('"', '""') + '"' for segment in path.split("."))


def sql_literal(value):
    if type(value) is int:
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def render_query(query, *, identifiers=None, literals=None):
    """Fill {placeholders} in tenant SQL: identifiers are quoted, literals (or lists of them) escaped."""
    identifiers, literals = identifiers or {}, literals or {}
    if not identifiers and not literals:
        return query
    result = []
    for text, field, format_spec, conversion in Formatter().parse(query):
        result.append(text)
        if field is None:
            continue
        if format_spec or conversion:
            raise ValueError(f"Invalid SQL placeholder {field!r}.")
        if field in identifiers:
            result.append(quote_identifier(identifiers[field]))
        elif field in literals:
            value = literals[field]
            values = value if isinstance(value, (list, tuple)) else [value]
            if not values:
                raise ValueError(f"SQL placeholder {field!r} needs at least one value.")
            result.append(", ".join(sql_literal(item) for item in values))
        else:
            raise ValueError(f"Unknown SQL placeholder {field!r}.")
    return "".join(result)


def render_extract_query(query, identifiers):
    return render_query(query, identifiers=identifiers)


def build_source(config: SourceConfig, read_sql, bronze_columns, queries) -> SourceAdapter:
    if isinstance(config, SqlSourceConfig):
        query = render_extract_query(read_sql(config.queryFile), config.identifiers)
        if not config.filters.model_dump(exclude_none=True):
            return SqlSource(config, query)
        wrapper = read_sql(queries.filter_queries[config.dialect])
        filtered_query = wrapper.format(
            source_query=query.strip().removesuffix(";"),
            customer_column=quote_identifier(bronze_columns.customer_id),
            order_column=quote_identifier(bronze_columns.order_id)
            if bronze_columns.order_id
            else read_sql(queries.missing_order_id).strip(),
        )
        return SqlSource(config, filtered_query, config.filters.model_dump())
    return ApiSource(config)
