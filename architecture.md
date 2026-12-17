# Customer Orders Pipeline Architecture

## Scope and deployment

The pipeline moves customer and order data from a SQL database or an API into a PostgreSQL serving table per tenant and entity. It runs in two forms that share the same contracts, dbt logic and Gold publisher:

- **Local (free, Docker Compose).** One Airflow DAG per tenant runs extract → transform → load against local files, DuckDB and a seeded PostgreSQL. It needs no cloud account, so any engineer can clone and run it.
- **Lakehouse (AWS).** S3 holds Raw files, dbt builds Bronze and Silver as Iceberg tables through Athena, the Glue Data Catalog registers every table, and a consumer per entity loads tested Silver rows into PostgreSQL (Gold). A tenant uses this path when its config sets `aws.assetPipeline`.

The repository defines one customer-order contract family. A new vendor can reuse its adapters, Bronze mapping and dbt models without editing Airflow. A different entity family needs its own contract, models and serving schema.

## Lakehouse layers and DAGs

Each tenant gets four kinds of DAG, one per hop between layers. Every DAG groups an entity's tasks under a TaskGroup named `<tenant>_<entity>`.

| DAG | Hop | Starts | Tasks per `<tenant>_<entity>` group | Hands off by |
| --- | --- | --- | --- | --- |
| `<tenant>_extract` | source → Raw (S3) | `extractSchedule` cron | `extract` | triggering `<tenant>_dbt_bronze` once every entity's extract succeeded |
| `<tenant>_dbt_bronze` | Raw → Bronze | triggered | `dbt_build` (Bronze models and tests) | triggering `<tenant>_dbt_silver` once every entity passed |
| `<tenant>_dbt_silver` | Bronze → Silver | triggered | `dbt_build` (Silver models, snapshot and tests, then release) | updating the `<tenant>_<entity>` asset once that entity's tests pass |
| `<tenant>_<entity>_consumer` | Silver → Gold | the `<tenant>_<entity>` asset, or the `catchupSchedule` cron | `load` | writing PostgreSQL |

```
<tenant>_extract ──trigger──▶ <tenant>_dbt_bronze ──trigger──▶ <tenant>_dbt_silver
   (cron)                                                           │ asset per entity, after its tests pass
                                                                    ▼
                       catch-up cron ──────────▶ <tenant>_<entity>_consumer ──▶ PostgreSQL
```

### Why the hand-offs differ

- **Extract → Bronze → Silver use `TriggerDagRunOperator`.** This is an ordered chain for one batch, and the trigger passes that batch (`batch_id`, `partition_day`) to the next DAG in its run conf. The trigger runs only when every entity's task succeeded, so Bronze never builds from a half-landed extract, and Silver never builds from Bronze that failed its tests. A retried trigger finds the run it already started (`<dag_id>__<run_id>`) instead of starting a second one. The trade-off is that an upstream DAG names its downstream DAG; the DAG factory derives both names from the same config, so they cannot drift.
- **Consumers run on assets.** An entity's asset is updated only after its Silver models and tests succeed, so a failed build never starts a load. One consumer per entity lets each entity load and retry independently, at the cost of more DAGs in the Airflow UI.
- **Consumers also run on a catch-up cron.** If a trigger is lost, the next cron run finds and loads what is missing. With nothing new, it costs one small Athena query.

### Layers

| Layer | Where | Contents | Why it exists |
| --- | --- | --- | --- |
| Raw | S3 `tenant=<t>/raw/<entity>/year=/month=/day=/batch=/rows.jsonl`, Glue table `raw_rows` | Source rows exactly as extracted, one JSON object per line | Replays and backfills never call the source again. SQL dates and timestamps are ISO strings, decimals exact strings, binary tagged base64. |
| Bronze | Iceberg `bronze_rows` in the tenant's Glue database | The batch typed and cleaned with the entity's configured column aliases, plus `object_id`, `batch_id`, `partition_day` | One typed, queryable shape for every source. Rebuilding a batch replaces its rows. |
| Silver | Iceberg `silver_orders`, `silver_customers`, snapshot `silver_customer_history` | Current orders and customer summaries per entity, plus `_ingested_at` and `_silver_run_id` on rows that changed, and `_deleted` on rows removed at the source | Tested, deduplicated business entities. The audit columns let the consumer find new data. |
| Gold | PostgreSQL table per entity | Serving rows, plus a ledger of applied Silver runs | What applications query. |

All Bronze and Silver logic is in dbt (`tenants/<tenant>/sql/`). The local and Athena targets share their SQL through macros (`sql/macros/`); only the parts each engine does differently are separate: reading files and exporting Parquet on DuckDB, versus reading the Raw table and merging Iceberg tables on Athena. `dbt_project.yml` enables `models/local` for the DuckDB target and `models/lakehouse` for the Athena target.

## How the consumer finds new Silver data

Every Silver dbt run stamps the rows it inserts or changes with its `_silver_run_id` and `_ingested_at`. Unchanged rows are left alone, so their stamps stay old. Each attempt of a run gets its own ID, so rows changed by clearing and rerunning a Silver build are loaded too.

When an entity's Silver tests pass, the Silver DAG saves the table's current Iceberg snapshot ID as the entity's **release**. The consumer's `load` task then:

1. Reads the release, and queries Silver `FOR VERSION AS OF` that snapshot. A Silver build that is still running, or that failed its tests, is never visible to it.
2. Lists the Silver runs in the snapshot (`athena_silver_runs.sql`) and drops those already in the Gold ledger.
3. Exports the remaining runs' rows with `UNLOAD` (`athena_unload_silver.sql`), up to 500 runs at a time, and streams the files into PostgreSQL in batches.
4. Merges the rows and records the run IDs in the ledger in one transaction.

The ledger is the only record of what has been loaded, and the trigger only says when to look. A missed, repeated or late trigger therefore cannot lose or duplicate data.

There is no separate producer DAG, because PostgreSQL is the only destination. If several systems need the same rows, or another team needs a stable file contract, add a producer that publishes releases as files. Bronze and Silver would not change.

### Deletions

Raw records whether each batch was a complete copy of the source. If it was, the Silver models mark the rows missing from it as `_deleted` and stamp them with the run ID, like any other change. The consumer removes those customers from Gold in the same transaction as its upserts. A customer who returns is unmarked and loaded again. Anything else that reads Silver should filter on `NOT _deleted`.

## Contracts and validation

- **Source → Bronze.** Configured column aliases map each source into the Bronze contract (`bronze_fields` macro). dbt tests fail the batch on missing required fields, half-null order pairs, negative amounts, or conflicting customer details for one ID. A failed test fails `dbt_build`, so the next layer is never triggered.
- **Silver.** dbt checks key columns, order uniqueness, and that each customer's totals in the batch match the batch's orders.
- **Silver → Gold.** The consumer validates every row against the Pydantic Gold contract, and the number of rows it received against the count Athena reported for those runs. A mismatch rolls back the whole load.
- **Run inputs.** The batch passed between DAGs is validated (`LakehouseBatch`: 32-hex batch ID, ISO date) before dbt sees it. Tenant and entity IDs are pattern-validated in config. Tenant SQL placeholders are filled with quoted identifiers and escaped literals (`render_query`).

## DAG definitions in code

Every DAG inherits from `DagBlueprint` (`pipeline/dag_blueprint.py`). The base class owns the shared policy: start date, no catchup, one active run, retries, the tenant's task pool and concurrency, tags, and the `<tenant>_<entity>` group naming. A subclass supplies `dag_id`, `schedule`, and `define_tasks()`.

| Blueprint | Module |
| --- | --- |
| `LocalCustomerDag` | `pipeline/local_dags.py` |
| `AwsExtractDag`, `AwsDbtBronzeDag`, `AwsDbtSilverDag` (both from `AwsDbtLayerDag`), `AwsConsumerDag` | `pipeline/aws_dags.py` |

`dags/customer_orders.py` is the only file Airflow parses. It builds each tenant's DAGs from its config and fails on a duplicate DAG ID. Onboarding a tenant or entity needs only config. Tasks pass small references (batch IDs, S3 keys) through XCom and conf, never record data.

## Tenancy and isolation

- Each tenant's Bronze and Silver tables live in their own Glue database, `<athenaDatabase>_<tenant>` (dbt's `generate_schema_name` macro and `AwsConfig.tenant_schema` build the same name). Two tenants' dbt runs never write the same table.
- Within a tenant, entities share the Silver tables, keyed and partitioned by `object_id`. The dbt DAGs build one entity at a time (`max_active_tasks = 1`), because concurrent Iceberg commits and dbt's temporary tables would collide on a shared table.
- Each entity has its own Silver release, asset, consumer DAG, Gold table and ledger.
- Source credentials are referenced by environment variable name in config, never stored. API credentials stay in the gateway.

## Ordering, completeness and recovery

- **Retries are safe at every step.**
  - Raw writes are conditional, so a retried extract reuses the committed file.
  - A Bronze rebuild deletes that batch's rows before appending.
  - Silver merges only rows that changed.
  - Each `UNLOAD` attempt writes to its own prefix, which the bucket expires after seven days.
  - The Gold ledger is written in the same transaction as the merge, so a run is either fully loaded and recorded, or neither.
- **Ordering.** Runs of one consumer never overlap, and each load carries its release's commit time. Gold refuses a release older than the newest it has applied, so older values cannot overwrite newer ones.
- **A batch moves forward only when every entity succeeds.** Extract → Bronze and Bronze → Silver hand off only when every entity succeeded. Silver → Gold is per entity: one entity's failed load does not block another's.

- **Failures are reported.** A task that fails after its retries publishes to the tenant's SNS topic, when `aws.alertTopicArn` is set.

## Trade-offs and known limits

- **Deletions need complete snapshots.** A row missing from a partial or filtered extract may still exist at the source, so only `snapshotMode: "full"` sources produce deletions. An empty complete batch is also ignored, because a source that suddenly returns nothing is more likely broken than empty. To clear an entity that really is empty, delete its rows by hand. The local path does apply an empty complete snapshot.
- **Silver keeps current state only.** Silver merges the latest values. History is in `silver_customer_history` (dbt snapshot) and in Raw, not in Silver.
- **Releases depend on Iceberg snapshots.** If `VACUUM` or a full refresh removes a released snapshot before it is loaded, the consumer fails until the next successful Silver build releases a new one. Nothing is lost, because the ledger still shows what is missing.
- **A later passing build releases the whole table.** If a batch fails its Silver tests and is never fixed, its rows are held back only until the entity's next build passes. The tests for nulls and duplicate orders cover all of the entity's rows, but the totals check covers only the customers in the current batch.
- **Athena cost.** Athena charges per data scanned (10 MB minimum per query). Each Silver build makes one small snapshot query per entity, and each consumer run one small query to list Silver runs, plus an `UNLOAD` only when there is new data. Bronze and Silver are partitioned by entity (and Bronze by day), and dbt tests filter to the entity or batch, to keep scans small. The sample workgroup caps every query at 100 MB.
- **Python and pandas transforms are local only.** The lakehouse builds Silver in dbt on Athena. Config validation rejects a lakehouse tenant whose entities select another engine.
- **Local DuckDB state.** The local path keeps dbt state in DuckDB files. Distributed local workers would need shared storage for it.

## Verification

- `python -m unittest discover -s tests` runs:
  - the Silver release and consumer (missed triggers, untested rows, retries, backlogs) against an in-memory Athena, S3 and Gold,
  - the Gold publisher with mocked PostgreSQL,
  - the source boundaries.
- With dbt installed, `tests/test_dbt_flow.py` runs the local models end to end, and `tests/test_lakehouse_models.py` runs the lakehouse models on DuckDB to check their logic, including deletions.
- `dbt parse --target aws` checks the lakehouse project offline.
- A deployed check is still needed for S3, Glue, Athena/Iceberg, the DAG triggers and asset delivery. See [the AWS runbook](aws/README.md).

## Upgrading an existing deployment

This version has no producer DAG, and `producerSchedule`, `lookbackHours` and `maxRunsPerScan` are no longer accepted in tenant configs.
1. Let consumers finish any pending deliveries, then remove those settings and deploy.
2. The first consumer run loads every current Silver row once, because the ledger has no Silver run IDs yet. Gold absorbs them as upserts.
3. Silver tables built before the `_deleted` column existed must be rebuilt. Drop `silver_orders`, `silver_customers` and `silver_customer_history` (which loses the old history), and the next Silver build creates them again.
4. Objects under `tenant=<t>/delivery/`, `control/delivery-ready/`, `control/producer-scan/` and `control/producer-checkpoint/` are no longer used and can be deleted.
