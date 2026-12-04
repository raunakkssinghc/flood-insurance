# Nationwide SQL Server reporting for 2023

The national runner reads the OpenFEMA Parquet release already downloaded for the Florida profile. It publishes one payout row and one policy exposure row for every observed state group and 2023 month in the `nfip_national` schema of `FloodInsurance`.

DuckDB stages claims by state and loss date. It groups eligible policy terms by state and effective/termination dates, clipping dates to the ends of the 2023 reporting window where doing so preserves every month-end result. SQL Server bulk-loads those aggregates into columnstore tables. The release key comes from both raw-file ETags.

Payouts use the three net payment components and follow date of loss. Exposure counts active term rows and sums `policyCount` and contract coverage. A term is active at month-end when its effective date is on or before that day and its termination date is later. An empty month has a zero row count and null sums. State labels are trimmed before grouping. Null and empty labels map to `UNKNOWN`. Other labels retain their case and internal characters. Byte keys preserve those distinctions through SQL Server staging.

## Run locally

Start in the project root. Download the raw Parquet files as described in the [project README](../../README.md). Configure the existing SQL Server container using the [Florida SQL Server instructions](../../sql/server/README.md), then run the national pipeline.

```sh
docker compose --env-file data/sqlserver.env -p flood-insurance -f sql/server/compose.yml up -d
uv run --locked python sql/national/run.py
```

The runner stages a release into its own temporary CSV directory on the mounted SQL Server input path. An import committed for the same release can be rerun without adding duplicate input aggregates. Each call to `nfip_national.refresh_month` requires a loaded release and replaces only one 2023 month in both marts within one transaction.

The runner checks every state-month against a DuckDB range join directly over the raw Parquet, reconciles the profiled Florida snapshot with its checked-in CSVs, and refreshes February again to confirm the other results remain equal. It also tests rejection of an unloaded release and an out-of-scope month. [Verification results](sqlserver-verification.json)

The verified release produced 684 rows per mart across 57 state groups. The load reduced 21,694 claims to 2,412 daily groups and 7,366,755 eligible policy terms to 35,564 date-window groups. A second import preserved both the aggregate input counts and the monthly results.
