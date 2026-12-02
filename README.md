# E-commerce Sales Data Pipeline

A Python package and Databricks Asset Bundle for processing e-commerce
customer, product, and order data through Bronze, Silver, and Gold Delta
tables. The deployment job runs the pipeline stages in order; the
`profit_aggregates` notebook is a separate, read-only view of the final Gold
results.

## Project status

| Capability | Status |
| --- | --- |
| Bronze ingestion with source contracts and run-scoped retries | Implemented |
| Silver typing, validation, and quarantine | Implemented |
| Gold master and profit aggregation tables | Implemented |
| Databricks Asset Bundle job for Bronze, Silver, and Gold | Implemented |
| Local unit tests | Implemented |
| Production promotion | Blocked pending data-quality and release decisions |

Production promotion is blocked by unresolved duplicate product IDs and order
lines whose product IDs are missing. See
[production readiness](docs/production-readiness.md) for the release checklist.

## Prerequisites

- Python 3.10, 3.11, or 3.12
- [uv](https://docs.astral.sh/uv/)
- Databricks CLI and an authenticated profile for the target workspace
- Databricks workspace, Unity Catalog permissions, and source files accessible
  to the job through a configured Volume or approved storage location

## Local setup and tests

From the repository root in PowerShell:

```powershell
uv sync --extra test
uv run pytest -q
```

The unit tests use local fixtures and do not require a Databricks connection.
To build the installable package locally, run `uv build`. The Asset Bundle
deployment described below runs the repository's Python source and declares
its runtime dependencies in the job resource; a local wheel build is not
required for that deployment.

## Deploy and run on Databricks

Follow the [Databricks deployment runbook](docs/deployment-runbook.md) for the
full process. In brief:

1. Update `workspace.host` in `databricks.yml` and configure an authenticated
   CLI profile for that same workspace.
2. Set the input file paths and catalog/schema parameters in
   `resources/jobs/ecommerce_sales.yml` to values accessible in that workspace.
3. Run `uv sync --extra test` and `uv run pytest -q`.
4. Validate and deploy to development, then start the job:

   ```powershell
   databricks bundle validate -t dev --profile dev
   databricks bundle deploy -t dev --profile dev
   databricks bundle run ecommerce_sales -t dev --profile dev
   ```

The job executes Bronze, Silver, and Gold sequentially. Review the Databricks
job run and confirm each task succeeds before using its results. Do not promote
to production until the blockers in
[production readiness](docs/production-readiness.md) have been resolved.

## View the final profit aggregates

After a successful Gold stage, open
[`notebooks/profit_aggregates.ipynb`](notebooks/profit_aggregates.ipynb) to
view profit by year, year/category, customer, and customer/year. It reads the
existing Gold table and does not deploy or run the pipeline. See the separate
[profit aggregates notebook runbook](docs/profit-aggregates-runbook.md) for
notebook setup and result details.

## Repository guide

- [Deployment runbook](docs/deployment-runbook.md) — Databricks profile,
  configuration, bundle deployment, job execution, and verification
- [Profit aggregates notebook runbook](docs/profit-aggregates-runbook.md) —
  configuration and use of the final read-only reports
- [High-level design](docs/high-level-design.md) — architecture and data flow
- [Data schema](docs/data-schema.md) — source profile, table contracts, and
  data-quality issues
- [Production readiness](docs/production-readiness.md) — operational and
  release requirements
- [Project brief](docs/project.md) — scope and assignment requirements
- `src/ecommerce_sales/` — pipeline implementation and contracts
- `resources/jobs/` — Databricks Asset Bundle job definition
- `notebooks/profit_aggregates.ipynb` — final Gold reporting notebook
