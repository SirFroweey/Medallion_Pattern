# AWS lakehouse deployment

This profile runs the lakehouse pipeline:
- Raw lands in S3.
- dbt builds Bronze and Silver as Iceberg tables through Athena, registered in the Glue Data Catalog.
- A consumer per entity loads tested Silver rows into the PostgreSQL connection named by the tenant config (Gold).

See [architecture.md](../architecture.md) for the design and trade-offs.

## Set up

1. Deploy `aws/template.json` as a CloudFormation stack, in the console or with the AWS CLI. `AlertEmail` and `AlertWebhookUrl` are optional; see [Failure alerts](#failure-alerts).

   ```sh
   aws cloudformation deploy --stack-name customer-orders --template-file aws/template.json \
     --capabilities CAPABILITY_IAM --parameter-overrides AlertEmail=you@example.com
   aws cloudformation describe-stacks --stack-name customer-orders --query "Stacks[0].Outputs"
   ```

   It creates:
   - a private S3 bucket,
   - a Glue database (`DatabaseName`, by default `customer_orders_lake`) with the `raw_rows` table,
   - an Athena engine v3 workgroup with a 100 MiB per-query scan cutoff,
   - an IAM policy with the permissions the pipeline needs, limited to these resources,
   - an SNS topic for failure alerts. AWS emails `AlertEmail` a link that must be clicked before alerts arrive.

   dbt creates the Bronze and Silver tables itself, in one Glue database per tenant named `<AthenaDatabase>_<tenant>`.
2. Copy `aws/tenants/aws_demo/config.json` to `tenants/aws_demo/config.json`, and fill in the stack outputs under `aws`. `aws.assetPipeline` turns on the lakehouse DAGs:

   | Setting | Default | Meaning |
   | --- | --- | --- |
   | `extractSchedule` | `45 * * * *` | Cron for `<tenant>_extract` |
   | `catchupSchedule` | `0 */6 * * *` | Cron on which each consumer also runs, in case a trigger was lost |
   | `batchSize` | 1000 | Rows per Gold load batch |
   | `queryTimeoutSeconds` | 900 | Longest an Athena query may run |
3. Attach the policy in the `PipelinePolicyArn` output to the IAM role or user the pipeline runs as. The stack does not create a role, a user or access keys. Set `AWS_DEFAULT_REGION` to the stack region, and give the AWS Compose profile that identity's credentials. If Lake Formation manages permissions in your account, grant the identity access there too.

   Supply the source and Gold credentials named in the tenant config separately.
4. Build and start Airflow with the AWS extras, which include the dbt Athena adapter:

   ```sh
   docker compose -f compose.yaml -f compose.aws.yaml --profile airflow up --build -d airflow
   ```
5. In Airflow, enable `aws_demo_extract`, `aws_demo_dbt_bronze`, `aws_demo_dbt_silver`, and one `aws_demo_<entity>_consumer` per entity (here, `aws_demo_customer_orders_consumer`). To avoid waiting for the cron on a first run, trigger `aws_demo_extract`. Each later DAG starts when the one before it succeeds.

## What each DAG does

Every DAG has one `<tenant>_<entity>` task group per entity.

- **`<tenant>_extract`** (cron): `plan_batch` names the extraction batch. Each group's `extract` writes the entity's source rows to `tenant=<t>/raw/<entity>/year=/month=/day=/batch=/rows.jsonl`. When every entity succeeds, `trigger_dbt_bronze` starts the Bronze DAG with the batch.
- **`<tenant>_dbt_bronze`** (triggered): each group's `dbt_build` runs the Bronze models and tests for that entity's batch, one entity at a time. When every entity passes, `trigger_dbt_silver` starts the Silver DAG with the same batch.
- **`<tenant>_dbt_silver`** (triggered): each group's `dbt_build` merges the batch into `silver_orders` and `silver_customers`, updates the `silver_customer_history` snapshot, and runs the Silver tests. Changed rows get this run's `_silver_run_id` and `_ingested_at`. When the tests pass, the task saves the table's Iceberg snapshot as the entity's release (`control/silver-release/<entity>.json`) and updates the `<tenant>_<entity>` asset.
- **`<tenant>_<entity>_consumer`** (on its asset, and on `catchupSchedule`): `load` lists the Silver runs in the released snapshot, skips those already in the Gold ledger, exports the rest with Athena `UNLOAD`, and upserts them into the entity's Gold table. The ledger is updated in the same transaction.

## Failure alerts

When a task fails after its retries, it publishes the DAG, task, run, error type and log link to the SNS topic in `aws.alertTopicArn`. The error text stays in the Airflow log, because it can contain source data. Remove `alertTopicArn` from the tenant config to turn alerts off.

To page whoever is on call with incident.io:

1. In incident.io, add an **AWS SNS** alert source and copy its endpoint.
2. Deploy the stack again with that endpoint. Settings you leave out keep their current values.

   ```sh
   aws cloudformation deploy --stack-name customer-orders --template-file aws/template.json \
     --capabilities CAPABILITY_IAM --parameter-overrides "AlertWebhookUrl=<endpoint from incident.io>"
   ```

   incident.io confirms the subscription itself.
3. In incident.io, route the source to your on-call schedule. To test it, publish a message to the topic from the SNS console.

The SNS subject becomes the alert title, and the message becomes its description. Each failed task opens its own alert. Alerts don't resolve themselves when a later run succeeds, so close them in incident.io.

Alerts come from Airflow, so they can't report that Airflow itself is down or that a DAG is paused.

## Quality boards

After every Bronze or Silver build, including one whose tests fail, the dbt task renders the test results to a single HTML file with the open-source dbt Charts CLI. It runs inside the Airflow container, with no hosted service. The latest board per entity and layer is kept at `tenant=<t>/charts/<entity>_<layer>.html`.

Download the boards with AWS credentials that can list and read the bucket, then open them in a browser:

```sh
pip install boto3
make charts TENANT=aws_demo
```

They land in `data/charts/aws_demo/`. Without `make`, run `python -m pipeline.charts --tenant aws_demo`. A chart that fails to render is logged and does not fail the dbt task.

## Querying the lake

- **Raw:** the `raw_rows` table uses partition projection. Filter on all of `tenant_id`, `object_id`, `"year"`, `"month"`, `"day"` and `batch_id`. Read a field with `json_extract_scalar(payload, '$.customer_id')`.
- **Bronze and Silver:** query `<AthenaDatabase>_<tenant>.bronze_rows`, `.silver_orders`, `.silver_customers` and `.silver_customer_history`. Filter on `object_id` (and `partition_day` for Bronze) to keep scans small. Add `NOT _deleted` on `silver_orders` and `silver_customers` to leave out rows that were deleted at the source.

## Limits

- **Deletions:** only sources with `snapshotMode: "full"` can show that a row was deleted. For other sources, removed rows stay in Silver and Gold. A batch with no rows never deletes anything.
- **Transform engine:** Silver is built by dbt; the Python and pandas transform engines apply to the local path only.

## Costs and cleanup

This deployment can incur charges:
- Athena bills per data scanned, with a 10 MB minimum per query. The workgroup caps each query at 100 MiB, and Athena results expire after seven days.
- Each Silver build costs a small snapshot query per entity, and each consumer run a small query to list Silver runs. An `UNLOAD` runs only when there is something to load. Its files expire after seven days.

CloudFormation retains the lake bucket. Remove its objects (including `warehouse/`), the bucket, and the per-tenant Glue databases separately when you no longer need them.
