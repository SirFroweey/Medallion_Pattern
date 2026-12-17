---
name: onboard-api-tenant
description: Add or update an Airflow tenant that reads from an existing vendor through this repository's API gateway. Use for API integration enrollment and tenant-specific account or credential references.
---

# Onboard an API tenant

Read [the gateway guide](../../../api-gateway/README.md) and use `tenants/api_demo/config.json` as the tenant template. Confirm the tenant ID, provider name, vendor account (if required), gateway credential environment variable name, and gold database environment variable name.

- Reuse the provider in `api-gateway/providers.json`. Create `api-gateway/integrations/<integration-id>.json` with the provider name and the tenant's account and token reference as needed. The filename is the gateway selector.
- Create `tenants/<tenant-id>/config.json` with an `objects` entry whose `source.type` is `"api"` and whose `source.apiSource` is that selector. Keep API credential references in the gateway config and credential values in the gateway environment. Preserve any requested transform flag or DAG suffix. Use `source.filters.customerId` or `source.filters.orderId` within that object when the tenant needs a filtered snapshot.
- If the provider is new, check whether the existing HTTP JSON adapter can handle its endpoint, envelope, and field mapping. Add a provider entry and create an adapter only when provider behavior requires one. Keep provider-specific logic in the gateway.
- Verify that the selector resolves to the expected provider, credentials are referenced by name, and fixture or mocked responses match `JoinedCustomerRow` in `pipeline/contracts.py`. Report the generated DAG IDs (one local DAG, or for an `aws.assetPipeline` tenant `<tenant>_extract`, `<tenant>_dbt_bronze`, `<tenant>_dbt_silver` and one `<tenant>_<entity>_consumer` per object) and any remaining credential or activation steps. Start services or enable a deployed DAG only when requested.
