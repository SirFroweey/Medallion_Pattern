---
name: onboard-sql-tenant
description: Add or update an Airflow tenant that reads directly from a SQL database using the repository's configurable source adapter. Use for PostgreSQL or SQLite tenant enrollment and reusable SQL query configuration.
---

# Onboard a SQL tenant

Read [the tenant configuration guide](../../../README.md) and use `tenants/demo/config.json` as the template. Confirm the tenant ID, SQL dialect, source connection environment variable name, query filename, and gold database environment variable name.

- Set `sqlTemplateTenant` to reuse another tenant’s SQL. If the source schema differs, add a dialect-appropriate query under `tenants/<tenant-id>/sql/` that aliases columns to the `JoinedCustomerRow` contract in `pipeline/contracts.py`. Return integer cents and null child fields for customers without orders.
- Create `tenants/<tenant-id>/config.json` with an `objects` entry whose `source` sets `type: "sql"`, `dialect`, `dbSecretName`, and `queryFile`. Use `source.identifiers` for trusted table or column placeholders and object-level `bronzeColumns` for input aliases. Keep connection strings in the pipeline and Airflow environments. For SQLite, use a mounted database path. Preserve any requested transform flag or DAG suffix. Use `source.filters.customerId` or `source.filters.orderId` within that object when the tenant needs a filtered snapshot.
- Verify that the config resolves to an existing query and that representative rows include a duplicate order and a customer without orders. Use fixture data or an in-memory database when available. Report the generated DAG IDs (one local DAG, or for an `aws.assetPipeline` tenant `<tenant>_extract`, `<tenant>_dbt_bronze`, `<tenant>_dbt_silver` and one `<tenant>_<entity>_consumer` per object) and any remaining credential or activation steps. Connect to external databases or enable a deployed DAG only when requested.
