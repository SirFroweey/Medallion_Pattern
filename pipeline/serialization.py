"""Serialize database values at the Raw boundary without losing precision."""

import json
from base64 import b64encode
from datetime import date, time, timedelta
from decimal import Decimal
from uuid import UUID


def encode_sql_value(value):
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, (Decimal, UUID, timedelta)):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"$binary": b64encode(value).decode("ascii")}
    raise TypeError(f"Unsupported Raw value type: {type(value).__name__}")


def raw_json(value, *, indent=None):
    return json.dumps(
        value,
        default=encode_sql_value,
        indent=indent,
        sort_keys=True,
        ensure_ascii=False,
        allow_nan=False,
    )


def json_line(record):
    return raw_json(record) + "\n"


def write_json_array(stream, values):
    stream.write("[")
    separator = ""
    for value in values:
        stream.write(separator)
        stream.write(raw_json(value))
        separator = ",\n"
    stream.write("]\n")
