"""Serialize database values at the Raw boundary without losing precision."""

import json
from base64 import b64encode
from collections.abc import Iterable
from datetime import date, time, timedelta
from decimal import Decimal
from typing import Any, Protocol
from uuid import UUID


class TextSink(Protocol):
    """Anything text can be written to: an open file, a temporary file, a StringIO."""

    def write(self, text: str, /) -> object: ...


def encode_sql_value(value: object) -> str | dict[str, str]:
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, (Decimal, UUID, timedelta)):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"$binary": b64encode(value).decode("ascii")}
    raise TypeError(f"Unsupported Raw value type: {type(value).__name__}")


def raw_json(value: Any, *, indent: int | None = None) -> str:
    return json.dumps(
        value,
        default=encode_sql_value,
        indent=indent,
        sort_keys=True,
        ensure_ascii=False,
        allow_nan=False,
    )


def json_line(record: Any) -> str:
    return raw_json(record) + "\n"


def write_json_array(stream: TextSink, values: Iterable[Any]) -> None:
    stream.write("[")
    separator = ""
    for value in values:
        stream.write(separator)
        stream.write(raw_json(value))
        separator = ",\n"
    stream.write("]\n")
