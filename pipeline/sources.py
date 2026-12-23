"""Read SQL sources or call the internal source API gateway."""

import json
import os
import sqlite3
from collections.abc import Callable, Generator
from contextlib import closing
from pathlib import Path
from string import Formatter
from typing import Annotated, Any, Literal, Protocol, Self
from urllib.parse import urlencode
from urllib.request import urlopen

import psycopg
from pydantic import BaseModel, ConfigDict, Field, SkipValidation, ValidationError, model_validator

from pipeline.constants import GATEWAY_TIMEOUT_SECONDS
from pipeline.contracts import BigInt
from pipeline.query_config import ExtractQueries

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
    def validate_snapshot_scope(self) -> Self:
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


class SourceBatch(BaseModel):
    """Rows streamed from a source, and whether they may replace the Gold snapshot."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    # Not validated: the generator is consumed lazily, once, by whoever loads the rows.
    rows: SkipValidation[Generator[dict[str, Any]]]
    authoritative: bool


class KeyColumns(Protocol):
    """The Bronze key column names a filtered extract needs (`pipeline.config.BronzeColumns` provides them)."""

    @property
    def customer_id(self) -> str: ...

    @property
    def order_id(self) -> str | None: ...


class SourceAdapter(Protocol):
    def read_batch(self) -> SourceBatch:
        """Return source rows and whether they may replace the Gold snapshot."""


def connect_sqlite(database: str) -> sqlite3.Connection:
    uri = f"{Path(database).resolve().as_uri()}?mode=ro"
    return sqlite3.connect(uri, uri=True)


def client_cursor(connection: Any) -> Any:
    return connection.cursor()


def server_side_cursor(connection: Any) -> Any:
    """Keep the result set on the server so fetchmany pulls one page at a time."""
    return connection.cursor(name="pipeline_extract")


class SqlDialect(BaseModel):
    """How to open a read-only connection and a cursor for one database engine (DB-API, so `Any`)."""

    model_config = ConfigDict(frozen=True)

    connect: Callable[[str], Any]
    open_cursor: Callable[[Any], Any]


SQL_DIALECTS = {
    "postgresql": SqlDialect(connect=psycopg.connect, open_cursor=server_side_cursor),
    "sqlite": SqlDialect(connect=connect_sqlite, open_cursor=client_cursor),
}


class SqlSource:
    def __init__(self, config: SqlSourceConfig, query: str, parameters: dict[str, Any] | None = None) -> None:
        self.config = config
        self.query = query
        self.parameters = parameters

    def read_batch(self) -> SourceBatch:
        return SourceBatch(rows=self.iter_rows(), authoritative=self.config.snapshotMode == "full")

    def iter_rows(self) -> Generator[dict[str, Any]]:
        dialect = SQL_DIALECTS[self.config.dialect]
        with (
            closing(dialect.connect(resolve_secret(self.config.dbSecretName))) as connection,
            closing(dialect.open_cursor(connection)) as cursor,
        ):
            if self.parameters is None:
                cursor.execute(self.query)
            else:
                cursor.execute(self.query, self.parameters)
            columns = [column[0] for column in cursor.description]
            while records := cursor.fetchmany(self.config.fetchSize):
                yield from (dict(zip(columns, row, strict=True)) for row in records)


class ApiSource:
    def __init__(self, config: ApiSourceConfig) -> None:
        self.config = config

    def read_batch(self) -> SourceBatch:
        return SourceBatch(rows=self.iter_rows(), authoritative=self.config.snapshotMode == "full")

    def iter_rows(self) -> Generator[dict[str, Any]]:
        """Read every page of one gateway snapshot. Later pages are pinned to the first page's snapshot."""
        base_url = resolve_secret("SOURCE_API_GATEWAY_URL").rstrip("/")
        params = {"api-source": self.config.apiSource, **self.config.filters.model_dump(exclude_none=True)}
        offset, first = 0, None
        while True:
            page = _fetch_page(base_url, {**params, "offset": offset})
            first = first or page
            page.check_consistent_with(first)
            if page.next_offset is None:
                page.check_final(offset, require_complete=self.config.snapshotMode == "full")
                yield from page.rows
                return
            page.check_next_offset(offset)
            yield from page.rows
            params["snapshot"] = page.snapshot
            offset = page.next_offset


class GatewayPage(BaseModel):
    """One page of the source gateway's /v1/rows contract. Strict: no coercion, so `true` is not a count."""

    model_config = ConfigDict(strict=True, frozen=True, hide_input_in_errors=True)

    rows: list[dict[str, Any]]
    snapshot: str = Field(min_length=1)
    total: int = Field(ge=0)
    authoritative: bool = False
    next_offset: int | None = Field(alias="nextOffset")

    def check_consistent_with(self, first: "GatewayPage") -> None:
        if self.snapshot != first.snapshot:
            raise ValueError("The source gateway returned an invalid snapshot.")
        if (self.total, self.authoritative) != (first.total, first.authoritative):
            raise ValueError("The source gateway changed metadata during pagination.")

    def check_final(self, offset: int, *, require_complete: bool) -> None:
        if offset + len(self.rows) != self.total:
            raise ValueError("The gateway snapshot ended before all rows arrived.")
        if require_complete and not self.authoritative:
            raise ValueError("The API gateway did not verify a complete source snapshot.")

    def check_next_offset(self, offset: int) -> None:
        expected = offset + len(self.rows)
        if not self.rows or self.next_offset != expected or expected >= self.total:
            raise ValueError("The source gateway returned an invalid nextOffset.")


def _fetch_page(base_url: str, params: dict[str, Any]) -> GatewayPage:
    with urlopen(f"{base_url}/v1/rows?{urlencode(params)}", timeout=GATEWAY_TIMEOUT_SECONDS) as response:
        payload = json.load(response)
    try:
        return GatewayPage.model_validate(payload)
    except ValidationError as error:
        raise ValueError(f"The source gateway broke its page contract: {error}") from error


def quote_identifier(path: str) -> str:
    return ".".join('"' + segment.replace('"', '""') + '"' for segment in path.split("."))


def sql_literal(value: object) -> str:
    if type(value) is int:
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def render_query(
    query: str, *, identifiers: dict[str, str] | None = None, literals: dict[str, Any] | None = None
) -> str:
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
        result.append(_render_placeholder(field, identifiers, literals))
    return "".join(result)


def _render_placeholder(field: str, identifiers: dict[str, str], literals: dict[str, Any]) -> str:
    if field in identifiers:
        return quote_identifier(identifiers[field])
    if field not in literals:
        raise ValueError(f"Unknown SQL placeholder {field!r}.")
    value = literals[field]
    values = value if isinstance(value, (list, tuple)) else [value]
    if not values:
        raise ValueError(f"SQL placeholder {field!r} needs at least one value.")
    return ", ".join(sql_literal(item) for item in values)


def render_extract_query(query: str, identifiers: dict[str, str]) -> str:
    return render_query(query, identifiers=identifiers)


def build_source(
    config: SourceConfig,
    read_sql: Callable[[str], str],
    bronze_columns: KeyColumns,
    queries: ExtractQueries,
) -> SourceAdapter:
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
