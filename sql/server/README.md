# Florida reporting marts

SQL Server Developer stores claim and policy rows in separate clustered columnstore tables. The smaller reporting tables share state and calendar-month dimensions. Each row belongs to a specific FEMA release.

`nfip.refresh_month` replaces the claim payout and policy exposure figures for one state and month in one transaction. A term qualifies when its effective date is on or before month-end and its termination date is later. Coverage is summed per contract; the insured-unit count comes from `policyCount`. Payments follow date of loss.

## Run locally

Start in the project root. The [Florida staging step](../../databricks/README.md) supplies the input used for the Databricks batch. The local loader projects the same fields from that staged Parquet.

1. Run `uv run --locked python scripts/stage_florida.py` if the two Florida files are absent.
2. Create `data/sqlserver.env` with a strong password in `FLOOD_SQL_PASSWORD`. Keep it for the lifetime of the database volume. Create the `data/sqlserver` directory for CSV input.
3. Start the container and wait for SQL Server to accept connections:

```sh
docker compose --env-file data/sqlserver.env -p flood-insurance -f sql/server/compose.yml up -d
uv run --locked python scripts/sqlserver_marts.py
```

The runner executes `schema.sql` and `import.sql`, refreshes the 12 months of 2023, and compares the stored values with the [DuckDB reference](../../docs/profile/florida-2023). It replays February and repeats the full-year comparison. The final transaction tests effective and termination dates on month-end, a condo contract covering three units, and a corrected January payment. It rolls back its fixtures.

The database is reachable inside its container. To stop it while keeping the database:

```sh
docker compose --env-file data/sqlserver.env -p flood-insurance -f sql/server/compose.yml stop
```
