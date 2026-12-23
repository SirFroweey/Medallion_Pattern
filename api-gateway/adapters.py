"""Provider adapters return rows plus evidence about snapshot completeness."""

import json
import os
from collections.abc import Callable
from http.client import HTTPMessage
from pathlib import Path
from typing import IO, Any, NamedTuple
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from constants import (
    ALLOWED_SCHEMES,
    DEFAULT_MAX_RESPONSE_BYTES,
    DEFAULT_PORTS,
    MAX_RESPONSE_BYTES_LIMIT,
    NEXT_PAGE_KEYS,
    PROVIDER_TIMEOUT_SECONDS,
)
from dummyjson_adapter import fetch_customer_orders

Row = dict[str, Any]
# Integration settings: a provider entry from providers.json merged with one integrations/*.json file.
IntegrationConfig = dict[str, Any]


class ProviderBatch(NamedTuple):
    rows: list[Row]
    authoritative: bool = False


def origin(url: str) -> tuple[str, str | None, int | None]:
    parts = urlsplit(url)
    port = parts.port or DEFAULT_PORTS.get(parts.scheme)
    return parts.scheme, parts.hostname, port


class ProviderRedirectHandler(HTTPRedirectHandler):
    def redirect_request(
        self, req: Request, fp: IO[bytes], code: int, msg: str, headers: HTTPMessage, newurl: str
    ) -> Request | None:
        if urlsplit(newurl).scheme not in ALLOWED_SCHEMES:
            raise HTTPError(req.full_url, code, "Unsupported provider redirect", headers, fp)
        if req.has_header("Authorization") and origin(req.full_url) != origin(newurl):
            raise HTTPError(req.full_url, code, "Cross-origin redirect blocked for authenticated request", headers, fp)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


HTTP = build_opener(ProviderRedirectHandler())


def fixture_rows(config: IntegrationConfig) -> ProviderBatch:
    filename = Path(__file__).with_name(config["file"])
    return ProviderBatch(json.loads(filename.read_text(encoding="utf-8")), authoritative=True)


def read_json(
    url: str,
    headers: dict[str, str] | None = None,
    *,
    parse_float: Callable[[str], Any] = float,
    max_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
) -> Any:
    if urlsplit(url).scheme not in ALLOWED_SCHEMES:
        raise ValueError("Provider URL must use HTTP or HTTPS.")
    request = Request(url, headers=headers or {"Accept": "application/json"})
    with HTTP.open(request, timeout=PROVIDER_TIMEOUT_SECONDS) as response:
        data = response.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise ValueError("Provider response exceeds its configured byte limit; use a paginated adapter.")
    return json.loads(data, parse_float=parse_float)


def http_json_rows(config: IntegrationConfig) -> ProviderBatch:
    """One-request provider: the whole result must arrive in a single response."""
    payload = read_json(_provider_url(config), _request_headers(config), max_bytes=_max_response_bytes(config))
    rows = payload[config["rowsKey"]] if "rowsKey" in config else payload
    if not isinstance(rows, list):
        raise ValueError("The HTTP provider must return a JSON array.")
    if not isinstance(payload, dict):
        return ProviderBatch(rows)
    _reject_another_page(payload, config)
    return ProviderBatch(rows, authoritative=_verified_complete(payload, rows, config))


def _request_headers(config: IntegrationConfig) -> dict[str, str]:
    headers = {"Accept": "application/json"}
    if secret_name := config.get("apiSecretName"):
        headers["Authorization"] = f"Bearer {os.environ[secret_name]}"
    return headers


def _provider_url(config: IntegrationConfig) -> str:
    url: str = config["url"]
    if "{accountId}" in url:
        url = url.replace("{accountId}", quote(config["accountId"], safe=""))
    return url


def _max_response_bytes(config: IntegrationConfig) -> int:
    max_bytes = config.get("maxResponseBytes", DEFAULT_MAX_RESPONSE_BYTES)
    if type(max_bytes) is not int or not 1 <= max_bytes <= MAX_RESPONSE_BYTES_LIMIT:
        raise ValueError("Provider maxResponseBytes must be an integer up to 64 MiB.")
    return int(max_bytes)


def _reject_another_page(payload: dict[str, Any], config: IntegrationConfig) -> None:
    next_keys = NEXT_PAGE_KEYS | ({config["nextPageKey"]} if config.get("nextPageKey") else set())
    if any(payload.get(key) for key in next_keys):
        raise ValueError("The response has another page. Configure a paginated provider adapter.")


def _verified_complete(payload: dict[str, Any], rows: list[Row], config: IntegrationConfig) -> bool:
    """Authoritative only when the config claims a complete snapshot and the provider's count proves it."""
    total = payload.get(config.get("totalKey", "total"))
    if total is not None and (type(total) is not int or total != len(rows)):
        raise ValueError("The HTTP response count does not match the returned rows.")
    if config.get("completeSnapshot") and type(total) is not int:
        raise ValueError("An authoritative HTTP snapshot requires a verified total count.")
    return bool(config.get("completeSnapshot") and total == len(rows))


def dummyjson_rows(config: IntegrationConfig) -> ProviderBatch:
    # Offset pagination does not give this adapter a provider snapshot ID.
    return ProviderBatch(fetch_customer_orders(config["baseUrl"], read_json))


ADAPTERS: dict[str, Callable[[IntegrationConfig], ProviderBatch]] = {
    "dummyjson": dummyjson_rows,
    "fixture": fixture_rows,
    "http-json": http_json_rows,
}


def fetch_rows(config: IntegrationConfig) -> ProviderBatch:
    batch = ADAPTERS[config["adapter"]](config)
    rows = batch.rows
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError("Integration must return a JSON array of row objects.")
    if field_map := config.get("fieldMap"):
        rows = [{field: row[source_field] for field, source_field in field_map.items()} for row in rows]
    return ProviderBatch(rows, batch.authoritative)
