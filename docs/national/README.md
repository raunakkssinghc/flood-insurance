# Nationwide NFIP load

The input is the full OpenFEMA v3 claims and policy release. The source tables retain every published year. The reporting run below uses calendar year 2023 and includes terms already in force on January 1.

## Stage a release

Create the managed volume `workspace.flood_insurance.raw` and set `DATABRICKS_HOST` and `DATABRICKS_TOKEN` in the local `.env`. From the repository root:

```sh
uv run --locked python scripts/download.py
uv run --locked python scripts/stage_national.py
```

Staging splits each input by FEMA record ID, uploads the Parquet files and writes `manifest.json` under the snapshot directory. A retry reuses completed uploads. The release key comes from the two original file ETags.

## Bronze and Silver

Import [national_load.py](../../databricks/national_load.py) as a Databricks notebook. Run it once for each row below. These counts belong to release `23ebe790d5401656`; use the staged manifest for another release.

| dataset | expected_rows |
| --- | ---: |
| claims | 2731064 |
| policies | 74778941 |

Set the `snapshot` widget to the release key. Bronze retains the source columns. Silver stores the reporting fields with one Delta merge per ID range. Each range is verified using row count, distinct ID count and a checksum over the projected values. On retry, ranges whose signatures already match are skipped. Record IDs are scoped to a release.

Save the notebook results as `docs/national/claims_load.json` and `docs/national/policies_load.json`. Run `uv run --locked python scripts/check_national.py` to reconcile the ranges against the original local Parquet files.

## State-month reporting

[SQL Server](sqlserver.md) and [the Spark benchmark](../../bench/national/README.md) use different implementations of the same month-end exposure rule. Store both active contract rows and insured units. A contract contributes its full building and contents coverage once per active month-end.

Import [national_months.py](../../databricks/national_months.py) as a notebook. Set its workspace path in the [Databricks job definition](../../airflow/national-reporting-job.json), create the job and add its ID to the local environment as `DATABRICKS_NATIONAL_JOB_ID`. Airflow submits one reporting year:

```sh
docker compose --env-file .env -f airflow/national-compose.yml up -d
docker compose --env-file .env -f airflow/national-compose.yml exec airflow airflow dags unpause national_reporting
docker compose --env-file .env -f airflow/national-compose.yml exec airflow airflow dags trigger national_reporting
```

The job publishes the year to `workspace.flood_insurance.gold_us_state_month` and reads the rows back. Check its notebook result with `uv run --locked python scripts/verify_national_gold.py <result.json>`. The verifier checks the full set of state-month keys and all eight measures against the local references.

The 2023 run published [684 state-month rows](state_month_2023.csv). All eight measures matched their references for every row, including the twelve Florida rows from the pilot. The [verification record](gold_verification.json) records the reconciliation and orchestration results.
