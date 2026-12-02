# Databricks Deployment Runbook

## What this deploys

This runbook deploys the E-commerce Sales pipeline as a Databricks Asset Bundle
job. The job runs Bronze, Silver, and Gold in sequence using
`src/ecommerce_sales/main.py`. The Bronze, Gold, and other operational
notebooks are not part of this workflow. The remaining
[`notebooks/profit_aggregates.ipynb`](../notebooks/profit_aggregates.ipynb) is a
separate, read-only report notebook for inspecting the Gold results after a
successful pipeline run.

## Prerequisites

- Python 3.10, 3.11, or 3.12 and [`uv`](https://docs.astral.sh/uv/).
- Databricks CLI installed and available in PowerShell (`databricks -v`).
- Access to the target Databricks workspace and an authenticated CLI profile.
- A Unity Catalog catalog and schemas where the job identity can create and
  write tables.
- The source files available to the job in a Unity Catalog Volume or another
  supported location accessible from Databricks.

## 1. Prepare and test locally

From the repository root in PowerShell:

```powershell
uv sync --extra test
uv run pytest -q
```

`uv sync` installs the locked project and test dependencies for local
development. It does not install the Databricks CLI or connect to a workspace.
The deployment job uses the runtime dependencies declared in
`resources/jobs/ecommerce_sales.yml`; Databricks Runtime provides PySpark.

## 2. Set the workspace host

Edit `workspace.host` in the root [`databricks.yml`](../databricks.yml) to the
URL of the workspace where you intend to deploy. For example:

```yaml
workspace:
  host: https://<your-workspace-host>
```

The bundle has `dev` and `prod` deployment targets. Start with `dev`; a bundle
target is not the same thing as a Databricks CLI authentication profile.
Never add access tokens, passwords, or other credentials to `databricks.yml` or
the repository.

## 3. Authenticate a Databricks CLI profile

Create or update a local profile for the target workspace. For example:

```powershell
databricks auth login --host https://<your-workspace-host> --profile dev
databricks auth describe --profile dev
```

Complete the authentication flow and verify that the displayed host is the
workspace configured above. Credentials belong in the local Databricks CLI
configuration, not in project files. Use the same profile when validating,
deploying, and running the bundle.

## 4. Set job input and catalog parameters

Review the defaults in
[`resources/jobs/ecommerce_sales.yml`](../resources/jobs/ecommerce_sales.yml)
before deployment:

- `customers_path`, `products_path`, and `order_lines_path` must point to the
  three input files accessible by the job.
- `catalog` must be a catalog in which the job identity has the required
  privileges.
- `bronze_schema`, `silver_schema`, and `gold_schema` must match the intended
  schemas.

The current defaults use `/Volumes/workspace/default/ecommerce_sales` and the
`workspace` catalog. Change them if the target workspace uses different
locations. Alternatively, override the job parameters when starting a run.
Confirm the input filenames and Volume grants before running; local files under
the repository's `data/` directory are not automatically available to a
Databricks job.

## 5. Validate and deploy to development

From the repository root:

```powershell
databricks bundle validate -t dev --profile dev
databricks bundle deploy -t dev --profile dev
```

Resolve any validation errors before deployment. Bundle deployment creates or
updates the job defined in `resources/jobs/ecommerce_sales.yml` in the selected
workspace. The job runs the checked-in Python source and installs the runtime
dependencies declared in that job resource; building a local wheel with
`uv build` is not required for this bundle deployment.

## 6. Run and verify the pipeline

Start the deployed job:

```powershell
databricks bundle run ecommerce_sales -t dev --profile dev
```

Monitor the run in the Databricks CLI output or the workspace Jobs page. Confirm
that Bronze, Silver, and Gold complete successfully in order. The job uses its
Databricks job run ID as the pipeline `_run_id`; a new job run is a new
pipeline run.

Verify that the expected tables exist in the configured catalog and schemas:

- Bronze raw tables: `customers_raw`, `products_raw`, and `order_lines_raw`
- Silver tables: `customer`, `product`, `order_line`, and `quarantine`
- Gold tables: `gold_sales_master` and `gold_profit_aggregation`

Inspect the job logs and run-scoped row counts if a stage fails. Resolve source
schema, file-access, catalog-permission, or data-quality errors before
re-running. Do not treat a partially completed run as a successful Gold
publication.

## 7. View final profit aggregates

After a successful Gold stage, open
[`notebooks/profit_aggregates.ipynb`](../notebooks/profit_aggregates.ipynb)
and follow the separate
[profit aggregates notebook runbook](profit-aggregates-runbook.md). That
notebook displays profit by year, year/category, customer, and customer/year.
It reads the Gold table; it does not deploy or run the pipeline.

## Production promotion

Do not deploy to `prod` until the release blockers and operational requirements
in [`production-readiness.md`](production-readiness.md) are resolved and the
production host, input locations, catalog, permissions, job identity, and
operating procedures have been approved.

After approval, update the host and job parameters for the production
environment, then validate and deploy explicitly to the production target using
the approved production authentication profile:

```powershell
databricks bundle validate -t prod --profile <production-profile>
databricks bundle deploy -t prod --profile <production-profile>
```

Review the deployment plan and target carefully before running a production job.
Do not use the development profile or development input locations for
production.

## Troubleshooting

- **Authentication fails:** check the profile name, its workspace host, and
  whether the CLI login is still valid.
- **Bundle host is wrong:** update `workspace.host` in `databricks.yml` and
  authenticate a profile for that same workspace.
- **Input file not found:** verify each configured path and ensure the job
  identity can read the files. A local `data/` path is not a Databricks Volume
  path.
- **Permission denied or table creation fails:** verify Unity Catalog grants
  for the job identity on the configured catalog, schemas, and source Volume.
- **Gold tables are missing:** inspect the earlier task results; Gold depends
  on successful Bronze and Silver tasks.
- **Profit report cannot connect or find its table:** confirm the separate
  notebook's `dev` profile and table reference match the deployed workspace and
  catalog, then use its runbook.
