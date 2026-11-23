# Running the Florida batch

Run from the project root after downloading the FEMA v3 Parquet files.

```sh
uv run --locked python scripts/stage_florida.py
```

Staging selects all columns for Florida claims with a 2023 loss date, and all Florida policy terms that overlap 2023. The local output is `data/stage/florida_2023/<snapshot>/`. Its final directory name comes from the ETags of both source files.

1. In the Databricks volume `workspace.flood_insurance.raw`, create `florida_2023/<snapshot>/` and upload both staged Parquet files. Use a new directory for a new release.
2. Import `databricks/florida_batch.py` as a Python notebook. Give it the `snapshot` parameter printed in the staging path and run it with serverless compute.
3. Run the notebook a second time with the same parameter. Save the two notebook exit values as JSON and compare them with the corresponding local profile:

```sh
uv run python scripts/verify_batch.py load.json replay.json
```

The batch creates a Bronze Delta table per dataset and release, retaining the published columns. Silver keeps the fields used by the monthly calculations. Each merge matches on release and FEMA record ID; it updates a row only if a selected value differs. Both directions of the source-to-Silver comparison must be empty before the notebook calculates monthly totals. Times in the JSON include input validation, table writes and row comparisons. They are not exposure-query benchmarks.

A newer release gets its own Bronze tables and Silver rows. Select a single release for reporting. Deletion detection and tracking one claim across releases require more evidence about the published IDs.
