# Architecture in plain English

1. **Get the data.** A tenant’s JSON file tells Airflow which database or API integration to use. A separate service handles API credentials and paging. SQL and API sources can both filter by customer or order. We save the raw rows and hand Airflow the file location.
2. **Clean and check it.** In bronze, dbt gives columns their expected names and types. For silver, plain Python or pandas groups the rows and counts each order once. Pydantic checks the fields. dbt writes the cleaned Parquet files and checks that the order totals add up.
3. **Publish it.** DuckDB reads the cleaned files locally. The optional AWS setup uses S3, Glue, and Athena for that job. PostgreSQL stores the summary for each tenant.
4. **See what passed.** dbt Charts reads the dbt test results directly. The `dct` tool renders it locally.

Each tenant can list several objects in its config and share SQL or an API adapter with other tenants. dbt keeps the last known amount per order and can show when a customer’s details changed. For an API that tracks when a record changed, one-day windows make failures easier to retry. The synthetic API demo sends its current data as a snapshot.

In AWS, each step is its own workflow, and each one handles every entity (for example, customers) in its own group:

1. **Extract** copies the source data into S3 (Raw). When every entity has landed, it starts Bronze.
2. **dbt Bronze** cleans and types the data into a table Athena can query. When every entity passes its checks, it starts Silver.
3. **dbt Silver** merges the batch into tidy customer and order tables, and marks the rows that changed with the run that changed them. If the checks pass, it records that exact version of the table as safe to load.
4. **Consumer**, one per entity, starts when that happens. It asks Athena which runs PostgreSQL hasn't loaded yet, and loads only their rows. The rows and the note that they were loaded are saved together, so a retry never applies them twice. It also checks every six hours, in case a start signal was lost.

When a batch is a complete copy of the source, customers missing from it are marked as deleted in Silver, and the consumer removes them from PostgreSQL. A partial batch, or one with no rows at all, never deletes anything.
