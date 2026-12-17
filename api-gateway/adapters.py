"""Provider adapters return rows plus evidence about snapshot completeness."""

from dataclasses import dataclass
import json
import os
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from dummyjson_adapter import fetch_customer_orders


@dataclass(frozen=True)
class ProviderBatch:
    rows: list[dict]
    authoritative: bool = False


def origin(url):
    parts = urlsplit(url)
    port = parts.port or {"http": 80, "https": 443}.get(parts.scheme)
    return parts.scheme, parts.hostname, port


class ProviderRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if urlsplit(newurl).scheme not in {"http", "https"}:
            raise HTTPError(req.full_url, code, "Unsupported provider redirect", headers, fp)
        if req.has_header("Authorization") and origin(req.full_url) != origin(newurl):
            raise HTTPError(req.full_url, code, "Cross-origin redirect blocked for authenticated request", headers, fp)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


HTTP = build_opener(ProviderRedirectHandler())


def fixture_rows(config):
    filename = Path(__file__).with_name(config["file"])
    return ProviderBatch(json.loads(filename.read_text(encoding="utf-8")), authoritative=True)


def read_json(url, headers=None, *, parse_float=float, max_bytes=16 * 1024 * 1024):
    if urlsplit(url).scheme not in {"http", "https"}:
        raise ValueError("Provider URL must use HTTP or HTTPS.")
    request = Request(url, headers=headers or {"Accept": "application/json"})
    with HTTP.open(request, timeout=20) as response:
        data = response.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise ValueError("Provider response exceeds its configured byte limit; use a paginated adapter.")
    return json.loads(data, parse_float=parse_float)


def http_json_rows(config):
    headers = {"Accept": "application/json"}
    if secret_name := config.get("apiSecretName"):
        headers["Authorization"] = f"Bearer {os.environ[secret_name]}"

    url = config["url"]
    if "{accountId}" in url:
        url = url.replace("{accountId}", quote(config["accountId"], safe=""))
    max_bytes = config.get("maxResponseBytes", 16 * 1024 * 1024)
    if type(max_bytes) is not int or not 1 <= max_bytes <= 64 * 1024 * 1024:
        raise ValueError("Provider maxResponseBytes must be an integer up to 64 MiB.")
    payload = read_json(url, headers, max_bytes=max_bytes)

    rows = payload[config["rowsKey"]] if "rowsKey" in config else payload
    if not isinstance(rows, list):
        raise ValueError("The HTTP provider must return a JSON array.")
    if not isinstance(payload, dict):
        return ProviderBatch(rows)

    total_key = config.get("totalKey", "total")
    next_keys = {"next", "nextOffset", "next_page"}
    if config.get("nextPageKey"):
        next_keys.add(config["nextPageKey"])
    if any(payload.get(key) for key in next_keys):
        raise ValueError("The response has another page. Configure a paginated provider adapter.")
    total = payload.get(total_key)
    if total is not None and (type(total) is not int or total != len(rows)):
        raise ValueError("The HTTP response count does not match the returned rows.")
    if config.get("completeSnapshot") and type(total) is not int:
        raise ValueError("An authoritative HTTP snapshot requires a verified total count.")
    return ProviderBatch(rows, authoritative=bool(config.get("completeSnapshot") and total == len(rows)))


def dummyjson_rows(config):
    # Offset pagination does not give this adapter a provider snapshot ID.
    return ProviderBatch(fetch_customer_orders(config["baseUrl"], read_json))


ADAPTERS = {
    "dummyjson": dummyjson_rows,
    "fixture": fixture_rows,
    "http-json": http_json_rows,
}


def fetch_rows(config):
    batch = ADAPTERS[config["adapter"]](config)
    rows = batch.rows
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError("Integration must return a JSON array of row objects.")
    if field_map := config.get("fieldMap"):
        rows = [{field: row[source_field] for field, source_field in field_map.items()} for row in rows]
    return ProviderBatch(rows, batch.authoritative)
