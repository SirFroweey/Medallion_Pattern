"""Pipeline-wide constants. Tunables that differ per tenant belong in tenants/*/config.json instead."""

GATEWAY_TIMEOUT_SECONDS = 120

# Tenant configuration.
TENANT_ID_REGEX = r"[a-z][a-z0-9_]{0,62}"
DEFAULT_TEMPLATE_TENANT = "demo"
TEMPLATE_SECTIONS = ("queries", "artifacts")
# Gold destination of configs written before each object named its own table and ledger.
LEGACY_GOLD = {"goldTable": "customer_summary", "goldLedger": "applied_batches"}
