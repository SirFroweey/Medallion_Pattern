"""Parse and apply filters shared by gateway integrations."""

from collections.abc import Iterable, Iterator
from typing import Any, overload

Query = dict[str, list[str]]


def query_value(query: Query, name: str) -> str | None:
    values = query.get(name)
    if values is None:
        return None
    if len(values) != 1 or not values[0]:
        raise ValueError(f"Supply exactly one value for {name}.")
    return values[0]


@overload
def query_int(query: Query, name: str, default: int) -> int: ...
@overload
def query_int(query: Query, name: str, default: None = None) -> int | None: ...
def query_int(query: Query, name: str, default: int | None = None) -> int | None:
    value = query_value(query, name)
    return default if value is None else int(value)


def filter_rows(
    rows: Iterable[dict[str, Any]], *, customer_id: int | None, order_id: int | None
) -> Iterator[dict[str, Any]]:
    return (
        row
        for row in rows
        if (customer_id is None or row["customer_id"] == customer_id)
        and (order_id is None or row["order_id"] == order_id)
    )
