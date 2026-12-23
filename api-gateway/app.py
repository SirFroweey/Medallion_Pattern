"""Internal HTTP interface for configured upstream API integrations."""

import json
import os
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, NamedTuple
from urllib.parse import parse_qs, urlsplit

from adapters import ADAPTERS, IntegrationConfig, fetch_rows
from constants import PAGE_LIMIT_MAX
from pagination import filter_rows, query_int, query_value
from snapshot_store import SnapshotExpired, SnapshotStore

Scope = dict[str, str | int | None]


def load_integrations(root: Path) -> dict[str, IntegrationConfig]:
    providers = json.loads((root / "providers.json").read_text(encoding="utf-8"))
    integrations: dict[str, IntegrationConfig] = {}
    for path in sorted((root / "integrations").glob("*.json")):
        instance = json.loads(path.read_text(encoding="utf-8"))
        provider_name = instance.pop("provider")
        if provider_name not in providers:
            raise ValueError(f"{path.name}: unknown provider {provider_name!r}.")
        if set(instance) - {"accountId", "apiSecretName"}:
            raise ValueError(f"{path.name}: an integration may only set accountId and apiSecretName.")
        provider = providers[provider_name]
        if provider["adapter"] not in ADAPTERS:
            raise ValueError(f"{path.name}: provider {provider_name!r} uses an unknown adapter.")
        if "{accountId}" in provider.get("url", "") and not instance.get("accountId"):
            raise ValueError(f"{path.name}: provider {provider_name!r} requires accountId.")
        integrations[path.stem] = {**provider, **instance}
    return integrations


class RowsQuery(NamedTuple):
    """Validated query string of GET /v1/rows."""

    selector: str
    snapshot: str | None
    offset: int
    limit: int
    customer_id: int | None
    order_id: int | None

    @classmethod
    def parse(cls, raw_query: str) -> "RowsQuery":
        query = parse_qs(raw_query, keep_blank_values=True)
        selector = query_value(query, "api-source")
        if selector is None:
            raise ValueError("Supply exactly one api-source.")
        parsed = cls(
            selector=selector,
            snapshot=query_value(query, "snapshot"),
            offset=query_int(query, "offset", 0),
            limit=query_int(query, "limit", PAGE_LIMIT_MAX),
            customer_id=query_int(query, "customer_id"),
            order_id=query_int(query, "order_id"),
        )
        if parsed.offset < 0 or not 1 <= parsed.limit <= PAGE_LIMIT_MAX:
            raise ValueError("Use offset >= 0 and a limit from 1 through 100.")
        return parsed


class GatewayHandler(BaseHTTPRequestHandler):
    def __init__(
        self, *args: Any, integrations: dict[str, IntegrationConfig], snapshots: SnapshotStore, **kwargs: Any
    ) -> None:
        self.integrations = integrations
        self.snapshots = snapshots
        super().__init__(*args, **kwargs)

    def do_GET(self) -> None:
        request = urlsplit(self.path)
        if request.path == "/health":
            return self.send_json(200, {"status": "ok"})
        if request.path != "/v1/rows":
            return self.send_json(404, {"error": "Unknown endpoint."})
        try:
            rows_query = RowsQuery.parse(request.query)
        except ValueError as error:
            return self.send_json(400, {"error": str(error)})
        if rows_query.selector not in self.integrations:
            return self.send_json(404, {"error": "Unknown api-source."})
        return self.serve_page(rows_query)

    def serve_page(self, rows_query: RowsQuery) -> None:
        """First page: fetch from the provider and freeze a snapshot. Later pages: read the same snapshot."""
        scope: Scope = {
            "api-source": rows_query.selector,
            "customer_id": rows_query.customer_id,
            "order_id": rows_query.order_id,
        }
        try:
            snapshot = rows_query.snapshot
            if snapshot is None:
                snapshot = self.create_snapshot(rows_query, scope)
            page = self.snapshots.read_page(snapshot, scope, rows_query.offset, rows_query.limit)
        except SnapshotExpired:
            return self.send_json(409, {"error": "Snapshot expired. Restart from the first page."})
        except (ArithmeticError, OSError, KeyError, TypeError, ValueError) as error:
            self.log_error("Integration failed (%s)", type(error).__name__)
            return self.send_json(502, {"error": "Integration failed to return rows."})
        return self.send_json(200, page)

    def create_snapshot(self, rows_query: RowsQuery, scope: Scope) -> str:
        batch = fetch_rows(self.integrations[rows_query.selector])
        filtered = filter_rows(batch.rows, customer_id=rows_query.customer_id, order_id=rows_query.order_id)
        complete = batch.authoritative and rows_query.customer_id is None and rows_query.order_id is None
        return self.snapshots.create(filtered, scope, authoritative=complete)

    def send_json(self, status: int, body: dict[str, Any]) -> None:
        payload = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


if __name__ == "__main__":
    integrations = load_integrations(Path(__file__).resolve().parent)
    snapshots = SnapshotStore(os.environ.get("SOURCE_API_SNAPSHOT_DIR", "/app/snapshots"))
    handler = partial(GatewayHandler, integrations=integrations, snapshots=snapshots)
    with ThreadingHTTPServer(("0.0.0.0", 8000), handler) as server:
        server.serve_forever()
