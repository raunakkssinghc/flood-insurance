# Florida monthly backfill

The `florida_monthly` DAG publishes Florida's monthly claim payments and month-end policy exposure from a loaded 2023 FEMA release. The [Databricks batch](../databricks/README.md) loads the Silver source tables. The backfill reads those tables and writes a single row per release and month to `workspace.flood_insurance.monthly_fl23`.

Airflow supplies a UTC calendar month as a start-inclusive, end-exclusive interval. Claim counts and net payments follow that interval. A term is active when its effective date is on or before the last day of the month and its termination date is after that day. The result retains both the number of active terms and the sum of `policyCount`.

## Set up

1. Load the source release with the Florida batch. The DAG defaults to the profiled release `23ebe790d5401656`.
2. Import [monthly_backfill.py](../databricks/monthly_backfill.py) into Databricks as a Python notebook. Replace the notebook path in [databricks_job.json](databricks_job.json) with its workspace path. Create the job using the Jobs 2.2 create endpoint or use the same settings in the workspace UI. Select serverless compute for the notebook task. The job identity needs read access to both Silver tables and permission to create or merge into the monthly table.
3. Set these keys in the repository's ignored `.env`. Use the Databricks job ID returned at creation. If you are using the workspace from the February verification, its existing job ID is `1048034721804460`.

   ```dotenv
   DATABRICKS_HOST=<workspace hostname>
   DATABRICKS_TOKEN=<workspace access token>
   DATABRICKS_MONTHLY_JOB_ID=<job ID>
   ```

4. Start the local standalone Airflow instance from the project root with Docker Desktop running. Wait for its database initialization and DAG processor before checking the import.

   ```sh
   docker compose --env-file .env -f airflow/compose.yml up --build -d
   docker compose --env-file .env -f airflow/compose.yml exec airflow airflow dags list-import-errors
   ```

## Run a backfill

Preview the logical dates Airflow generates for the 12 months of 2023. The CLI bounds refer to the first day of each month and include both dates.

```sh
docker compose --env-file .env -f airflow/compose.yml exec airflow airflow backfill create --dag-id florida_monthly --from-date 2023-01-01 --to-date 2023-12-01 --dry-run
```

Unpause the DAG and run just February. The run covers February 1 through the start of March 1.

```sh
docker compose --env-file .env -f airflow/compose.yml exec airflow airflow dags unpause florida_monthly
docker compose --env-file .env -f airflow/compose.yml exec airflow airflow backfill create --dag-id florida_monthly --from-date 2023-02-01 --to-date 2023-02-01 --max-active-runs 1 --reprocess-behavior none
docker compose --env-file .env -f airflow/compose.yml exec airflow airflow dags list-runs --dag-id florida_monthly
```

On the first backfill for an interval, pass `--dag-run-conf '{"snapshot":"<loaded release key>"}'` to use a different loaded release. In Airflow 3.1.7, `--reprocess-behavior failed` and `completed` can clear an existing run with its original configuration. To backfill a different release for the same dates in this local setup, use a fresh Airflow instance.

Airflow retries use the same Databricks submission token for a given run, clear count, and source snapshot. Databricks handles retries within that job run. Reprocessing the whole DAG changes the clear count and submits a fresh job run. Delta matches the result on snapshot and month start and updates the existing row only when values change.

In Databricks, inspect the completed task's notebook output for the persisted row and merge counts. Reconcile the row against [monthly claims](../docs/profile/florida-2023/monthly_claims.csv) and [monthly exposure](../docs/profile/florida-2023/monthly_exposure.csv) for the profiled release.

## Verification

Airflow 3.1.7 imported the DAG with no errors and previewed exactly 12 monthly intervals for 2023. The February backfill completed both tasks on the first attempt, and Databricks job run `98653042726015` inserted one row and read it back from Delta. Every value matched the checked-in February references, including 34 claims, $8,272.19 paid for buildings, $526.02 paid for contents, 1,085,766 active terms, and 1,711,121 policies in force.

The same notebook query, run locally against the staged Parquet files, matched the CSVs for all 12 months. February's coverage included 4,885 terms that began on February 28 and excluded 5,212 terms that ended that day. February was the only cloud backfill executed for this check. [Verification output](february-2023-verification.json)
