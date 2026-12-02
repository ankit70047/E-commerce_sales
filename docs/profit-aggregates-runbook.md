# Profit Aggregates Notebook Runbook

## Purpose and output

[`notebooks/profit_aggregates.ipynb`](../notebooks/profit_aggregates.ipynb) is
the final, read-only reporting step. It queries the existing
`workspace.gold.gold_sales_master` table and displays all four aggregate
results in the notebook:

1. Profit by year
2. Profit by year and product category
3. Profit by customer
4. Profit by customer and year

Each query currently selects the maximum `_run_id` in the table so the reports
cover one pipeline run rather than combining rows from multiple runs. The year
reports group by the `year` column; the notebook does not currently have a
calendar-date input or date-range filter.

## Before you run

- Have access to the Databricks workspace and permission to read
  `workspace.gold.gold_sales_master`.
- Ensure the E-commerce Sales pipeline has completed successfully and written
  its Gold table. The reporting notebook does not ingest source files or build
  the Gold table itself.
- Use a local Python environment and notebook kernel with Databricks Connect
  available, or the Databricks extension's supported environment for the
  selected workspace.
- Make sure your Databricks CLI authentication profile named `dev` is
  authenticated and points to the intended workspace. Do not put tokens or
  other credentials in project files.

## Workspace and run configuration

1. Open the project in VS Code and inspect the workspace host in the root
   [`databricks.yml`](../databricks.yml). Change `workspace.host` if deploying
   or working against a different Databricks workspace.
2. The notebook creates its session with
   `DatabricksSession.builder.serverless().profile("dev")`. Configure the
   local Databricks CLI profile named `dev` separately (for example, in the
   user's Databricks CLI configuration) and confirm its host matches the
   intended workspace. Editing `databricks.yml` does not automatically change
   the host used by this profile-based Databricks Connect session.
3. The notebook's catalog and table are currently hard-coded as
   `workspace.gold.gold_sales_master` in the four SQL cells. If the pipeline
   writes to a different catalog or Gold table, update the table reference in
   all four cells to match the pipeline output.
4. There is no date parameter to set before running. The notebook chooses
   rows using `MAX(_run_id)` and reports by the `year` already present in the
   table. To report a different run, change the `_run_id` condition consistently
   in all four SQL cells. To report a calendar-date range instead, the SQL
   would need an explicit filter on the relevant date column in each report;
   verify that it matches the intended business definition before using it.

## Run the notebook

1. Open
   [`notebooks/profit_aggregates.ipynb`](../notebooks/profit_aggregates.ipynb).
2. Select the Python environment/kernel configured for Databricks Connect and
   the authenticated `dev` profile.
3. Run the notebook cells from top to bottom. The connection cell creates a
   serverless Databricks session; then each SQL cell queries and displays one
   aggregate.
4. Confirm all four query cells complete successfully and their result tables
   appear beneath the cells. Each cell requests up to 10,000 rows without
   truncating displayed values.
5. Save the notebook after execution if you want the displayed results
   preserved in the local notebook file. The notebook source is in the
   `notebooks` folder at `profit_aggregates.ipynb`; its output cells are the
   final aggregate results for the selected run.

## Troubleshooting

- **Authentication or connection failure:** verify the `dev` profile is
  authenticated, its host is correct, and the selected environment supports
  Databricks Connect and serverless compute.
- **Table not found:** confirm the pipeline completed its Gold stage and that
  the table reference in the notebook matches the catalog and schema used by
  that run.
- **Permission denied:** request the required workspace and Unity Catalog
  privileges for the Gold table.
- **No rows or unexpected run:** check that the pipeline wrote rows to
  `gold_sales_master` and review its `_run_id` values. The notebook uses the
  maximum `_run_id`, not a separately supplied run date.
- **Too many rows for display:** the current `.show(10000, truncate=False)`
  display limit is 10,000 rows per report. Adjust only if a larger result is
  needed and can be safely displayed.

This notebook does not write or modify Databricks tables.
