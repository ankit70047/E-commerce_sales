# Production Readiness Requirements

This document defines acceptance requirements for later code and deployment work. It does not claim that the project is implemented, tested, or deployed.

## Repository and dependency management

- Package transformation code under `src/ecommerce_sales/`; do not keep production logic only in notebooks.
- Declare package metadata, runtime/development dependencies, lint/type/test tools, and supported Python version in `pyproject.toml`.
- Bronze loads packaged ODCS YAML contracts with PyYAML; the workbook reader uses `openpyxl`; Databricks Runtime supplies PySpark.
- Generate and commit `uv.lock` using `uv`; update it through the package manager when dependencies change.
- Keep SQL under `sql/`, layer-specific data contracts under `src/ecommerce_sales/contracts/`, Databricks job YAML under `resources/jobs/`, and unit/integration tests under `tests/`.
- Exclude local input data, customer PII, secrets, virtual environments, caches, and generated build output from distributable artifacts and source control as appropriate.

## Testing and quality gates

### Unit tests

- Test each reader, parser, transformation, join, aggregation, and quality rule with small synthetic data.
- Cover mixed numeric JSON representations, supported and invalid date formats, null/invalid fields, rounding, duplicate keys, unmatched references, and empty inputs.
- Assert exact output schema, key grain, and aggregate values; include a regression test preventing duplicate product matches from multiplying profit.
- Tests must not require production credentials or use live customer PII.

### Integration tests

- Validate the end-to-end pipeline against isolated test storage/catalog and synthetic or approved masked data.
- Confirm repeat execution is idempotent, Delta writes are safe on retry, and failures do not publish partial or success-shaped outputs.
- Validate all four SQL aggregate results against a small known fixture and the curated table contract.

### CI gates

- Run formatting/linting, static/type checks selected for the project, unit tests, package build, and contract/schema checks on each change.
- Require review and passing checks before production promotion.
- Add Databricks integration/deployment checks when workspace CI credentials and infrastructure are available.

## Data quality and publication

- Preserve raw input and attach run metadata for traceability.
- Validate source schema, parseability, key uniqueness, referential integrity, and output row counts before publication.
- Expose accepted, rejected, and unmatched counts with reason categories for each run.
- Do not silently drop rows, pick arbitrary duplicate product records, or mark incomplete aggregates as complete.
- Silver quarantines invalid rows while preserving valid rows, and logs input/output and reason counts. Define thresholds for failing a complete run and configure alerting. Unresolved product conflicts/references still block a claim of complete Gold output.
- Publish gold outputs atomically or through a run/versioned location followed by a controlled promotion step.

## Databricks deployment and operations

- Use Databricks Asset Bundles (or an explicitly approved equivalent) with job YAML under `resources/jobs/` and separate test/development and production targets.
- Build and validate one versioned package artifact; promote the same artifact between environments.
- Parameterize non-secret environment settings. Retrieve secrets only at runtime from the approved secret manager.
- Define compute policy, runtime, access mode, job identity, permissions, retry behavior, timeout, concurrency, schedule/trigger, and storage/catalog destinations before production.
- Make jobs observable through structured, PII-safe logs and run-level metrics: run ID, input identity, row counts, quality results, duration, and status.
- Configure actionable failure alerts and document re-run/backfill procedures. Retries must not duplicate outputs.
- Document ownership, support/on-call path, recovery expectations, and retention/deletion policy.

## Security and privacy

- Apply least privilege separately to raw source, restricted customer attributes, curated details, and aggregates.
- Keep customer email, phone, and street address out of ordinary logs, error payloads, test fixtures, and gold reporting tables.
- Use approved secret storage and managed identities; do not commit credentials in code or configuration.
- Define encryption, audit logging, retention, access reviews, and handling/deletion obligations with the data owner and platform team.
- Review deployment artifacts to ensure local source files and secrets are not packaged.

## Release checklist

Production promotion is blocked until:

- [ ] Product duplicate resolution and unmatched product-reference policy are approved and implemented.
- [ ] Source and curated contracts, decimal/date rules, and failure thresholds are agreed.
- [ ] Unit, integration, SQL-result, idempotency, and deployment checks pass.
- [ ] Development/test and production targets are isolated and least-privilege access is verified.
- [ ] Production job parameters, compute, schedule, retry/timeout behavior, alerts, and ownership are set.
- [ ] PII handling, retention, audit, and recovery procedures are approved.
- [ ] The deployed artifact is versioned, reproducible from `uv.lock`, and contains no source data or secrets.

## Decisions still needed

The following are intentionally not invented in this design: product record authority, unmatched-row disposition, allowed data-quality thresholds, Databricks/cloud workspace details, runtime and compute, job schedule, storage/catalog names, support/SLO targets, retention, and any ML use case. Record approved choices in the relevant contract/configuration and update these documents before implementation.
