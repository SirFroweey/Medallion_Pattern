"""Validate and normalize joined customer and order rows."""

from collections.abc import Iterable, Iterator, Mapping
from itertools import groupby, islice
from typing import TYPE_CHECKING, Any, cast

import pandas as pd

from pipeline.contracts import Customer, JoinedCustomerRow

if TYPE_CHECKING:
    from pipeline.config import TenantConfig

Row = dict[str, Any]


def transform_customers(joined_rows: Iterable[Row]) -> list[Row]:
    """Build one record per customer, including distinct orders and totals."""
    # Sample input with a duplicate caused by an order with two line items:
    # [
    #     {"customer_id": 1, "name": "Alex", "email": "alex@example.com",
    #      "order_id": 101, "amount": 2500, "address": "10 Pine St"},
    #     {"customer_id": 1, "name": "Alex", "email": "alex@example.com",
    #      "order_id": 101, "amount": 2500, "address": "10 Pine St"},
    # ]
    records: dict[Any, list[dict[str, Any]]] = {}
    for row in joined_rows:
        pk = row["customer_id"]
        if pk not in records:
            records[pk] = []
        records[pk].append(row)

    output: list[Row] = []
    for pk, rows in records.items():
        primary_row = rows[0]
        record: Row = {
            "customer_id": pk,
            "name": primary_row["name"],
            "email": primary_row["email"],
            "address": primary_row["address"],
            "orders": [],
        }

        seen_order_ids = set()
        for row in rows:
            order_id = row["order_id"]
            amount = row["amount"]
            if order_id is None or amount is None or order_id in seen_order_ids:
                continue
            seen_order_ids.add(order_id)
            record["orders"].append({"order_id": order_id, "amount": amount})

        record["total_spent"] = sum(order["amount"] for order in record["orders"])
        record["order_count"] = len(record["orders"])
        output.append(record)

    return output


def transform_customers_pandas(joined_rows: list[Row]) -> list[Row]:
    """Produce the legacy record shape using pandas to organize the join."""
    parent_fields = ["customer_id", "name", "email", "address"]
    child_fields = ["order_id", "amount"]
    # Object dtype preserves exact integer IDs and amounts alongside SQL nulls.
    frame = pd.DataFrame(joined_rows, columns=parent_fields + child_fields, dtype=object)
    parents = frame[parent_fields].drop_duplicates("customer_id", keep="first")
    orders = (
        frame[["customer_id", *child_fields]]
        .dropna(subset=child_fields)
        .drop_duplicates(["customer_id", "order_id"], keep="first")
    )
    orders_by_customer = {
        customer_id: group[child_fields].to_dict("records")
        for customer_id, group in orders.groupby("customer_id", sort=False)
    }

    # The frame was built from string column names, so the records are keyed by str.
    output = cast(list[Row], parents.to_dict("records"))
    for record in output:
        customer_orders = orders_by_customer.get(record["customer_id"], [])
        record["orders"] = customer_orders
        record["total_spent"] = sum(order["amount"] for order in customer_orders)
        record["order_count"] = len(customer_orders)
    return output


def transform_for_tenant(
    joined_rows: Iterable[Mapping[str, Any]], config: "TenantConfig", engine: str | None = None
) -> list[Customer]:
    rows = [JoinedCustomerRow.model_validate(row).model_dump() for row in joined_rows]
    _check_consistent(rows)
    transform = (
        transform_customers
        if engine == "python" or (engine is None and config.metadata.legacy)
        else transform_customers_pandas
    )
    return [Customer.model_validate(record) for record in transform(rows)]


def _check_consistent(rows: list[Row]) -> None:
    """Duplicated join rows must agree: one set of customer fields per customer, one amount per order."""
    parents: dict[Any, tuple[Any, Any, Any]] = {}
    orders: dict[tuple[Any, Any], Any] = {}
    for row in rows:
        customer_id = row["customer_id"]
        parent = (row["name"], row["email"], row["address"])
        if parents.setdefault(customer_id, parent) != parent:
            raise ValueError(f"Conflicting source fields for customer {customer_id}.")
        if row["order_id"] is None:
            continue
        if orders.setdefault((customer_id, row["order_id"]), row["amount"]) != row["amount"]:
            raise ValueError(f"Conflicting amounts for order {row['order_id']} in customer {customer_id}.")


def transform_batches(rows: Iterable[Row], config: "TenantConfig", engine: str | None) -> Iterator[Customer]:
    """Keep each customer intact across source pages."""
    limit = config.resources.batch_rows
    batch: list[dict[str, Any]] = []
    previous = None
    for customer_id, group in groupby(rows, key=lambda row: row["customer_id"]):
        if type(customer_id) is not int or (previous is not None and customer_id <= previous):
            raise ValueError("Bronze rows must be ordered by customer_id for Python or pandas.")
        previous = customer_id
        grouped = list(islice(group, limit + 1))
        if len(grouped) > limit:
            raise ValueError(f"Customer {customer_id} exceeds the Python transform batch limit. Use the dbt engine.")
        if len(batch) + len(grouped) > limit:
            yield from transform_for_tenant(batch, config, engine)
            batch = []
        batch.extend(grouped)
    if batch:
        yield from transform_for_tenant(batch, config, engine)
