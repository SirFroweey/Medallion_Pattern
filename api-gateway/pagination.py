"""Parse and apply filters shared by gateway integrations."""


def query_value(query, name, default=None):
    values = query.get(name)
    if values is None:
        return default
    if len(values) != 1 or not values[0]:
        raise ValueError(f"Supply exactly one value for {name}.")
    return values[0]


def query_int(query, name, default=None):
    value = query_value(query, name, default)
    return None if value is None else int(value)


def filter_rows(rows, *, customer_id, order_id):
    return (
        row
        for row in rows
        if (customer_id is None or row["customer_id"] == customer_id)
        and (order_id is None or row["order_id"] == order_id)
    )
