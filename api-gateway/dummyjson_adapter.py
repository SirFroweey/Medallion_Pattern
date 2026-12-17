"""Map DummyJSON users and carts to the gateway's customer-order contract."""

from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP
from urllib.parse import urlencode


def read_pages(base_url, resource, fields, read_json, *, parse_float=float):
    rows = []
    identifiers = set()
    expected_total = None
    while True:
        query = urlencode({"limit": 100, "skip": len(rows), "select": fields})
        payload = read_json(f"{base_url}/{resource}?{query}", parse_float=parse_float)
        batch = payload[resource]
        total = payload["total"]
        if type(total) is not int or payload.get("skip") != len(rows):
            raise ValueError(f"DummyJSON {resource} returned an invalid page.")
        if expected_total is None:
            expected_total = total
        ids = {row["id"] for row in batch}
        if total != expected_total or len(ids) != len(batch) or identifiers & ids:
            raise ValueError(f"DummyJSON {resource} changed during pagination.")
        rows.extend(batch)
        identifiers.update(ids)
        if len(rows) == total:
            return rows
        if not batch or len(rows) > total:
            raise ValueError(f"DummyJSON {resource} returned an inconsistent total.")


def fetch_customer_orders(base_url, read_json):
    base_url = base_url.rstrip("/")
    users = read_pages(base_url, "users", "id,firstName,lastName,email,address", read_json)
    carts = read_pages(base_url, "carts", "id,userId,discountedTotal", read_json, parse_float=Decimal)

    user_ids = {user["id"] for user in users}
    orders_by_customer = defaultdict(list)
    for cart in carts:
        if cart["userId"] not in user_ids:
            raise ValueError("A cart references a user outside the fetched snapshot.")
        cents = (Decimal(cart["discountedTotal"]) * 100).to_integral_value(rounding=ROUND_HALF_UP)
        orders_by_customer[cart["userId"]].append({"order_id": cart["id"], "amount": int(cents)})

    rows = []
    for user in users:
        address = user["address"]
        customer = {
            "customer_id": user["id"],
            "name": f"{user['firstName']} {user['lastName']}",
            "email": user["email"],
            "address": f"{address['address']}, {address['city']}, {address['state']} {address['postalCode']}",
        }
        orders = orders_by_customer[user["id"]] or [{"order_id": None, "amount": None}]
        rows.extend({**customer, **order} for order in orders)
    return rows
