"""Internal HTTP interface for configured upstream API integrations."""

import json
import os
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from adapters import ADAPTERS, fetch_rows
from pagination import filter_rows, query_int, query_value
from snapshot_store import SnapshotExpired, SnapshotStore


def load_integrations(root):
    providers = json.loads((root / "providers.json").read_text(encoding="utf-8"))
    integrations = {}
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


class GatewayHandler(BaseHTTPRequestHandler):
    def __init__(self, *args, integrations, snapshots, **kwargs):
        self.integrations = integrations
        self.snapshots = snapshots
        super().__init__(*args, **kwargs)

    def do_GET(self):
        request = urlsplit(self.path)
        if request.path == "/health":
            return self.send_json(200, {"status": "ok"})
        if request.path != "/v1/rows":
            return self.send_json(404, {"error": "Unknown endpoint."})

        try:
            query = parse_qs(request.query, keep_blank_values=True)
            selector = query_value(query, "api-source")
            if selector is None:
                raise ValueError("Supply exactly one api-source.")
            snapshot = query_value(query, "snapshot")
            offset = query_int(query, "offset", 0)
            limit = query_int(query, "limit", 100)
            customer_id = query_int(query, "customer_id")
            order_id = query_int(query, "order_id")
            if offset < 0 or not 1 <= limit <= 100:
                raise ValueError("Use offset >= 0 and a limit from 1 through 100.")
        except ValueError as error:
            return self.send_json(400, {"error": str(error)})

        if selector not in self.integrations:
            return self.send_json(404, {"error": "Unknown api-source."})

        try:
            scope = {"api-source": selector, "customer_id": customer_id, "order_id": order_id}
            if snapshot is None:
                batch = fetch_rows(self.integrations[selector])
                filtered = filter_rows(batch.rows, customer_id=customer_id, order_id=order_id)
                complete = batch.authoritative and customer_id is None and order_id is None
                snapshot = self.snapshots.create(filtered, scope, authoritative=complete)
            page = self.snapshots.read_page(snapshot, scope, offset, limit)
        except SnapshotExpired:
            return self.send_json(409, {"error": "Snapshot expired. Restart from the first page."})
        except (ArithmeticError, OSError, KeyError, TypeError, ValueError) as error:
            self.log_error("Integration failed (%s)", type(error).__name__)
            return self.send_json(502, {"error": "Integration failed to return rows."})
        return self.send_json(200, page)

    def send_json(self, status, body):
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
