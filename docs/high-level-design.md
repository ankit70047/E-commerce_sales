# High-Level Design

## Objective and scope

Build a repeatable Databricks pipeline that ingests the supplied sales datasets, applies validated PySpark transformations, and publishes governed tables and SQL aggregates. The design separates transformation code, deployment configuration, SQL, contracts, and tests.

In scope: ingest `Customer.xlsx`, `Products.csv`, and `Orders.json`; retain an auditable raw copy; normalize and validate inputs; enrich order lines; publish detail and profit aggregates; execute the four requested SQL outputs; and support local tests plus isolated Databricks environments.

Not defined yet: an ML model/use case, production schedule, retention, numeric quality thresholds, cloud-storage paths, or Databricks workspace specifics. Do not select arbitrary conflicting product records or silently drop unmatched orders.

## Logical architecture

```text
data files / approved source location
                 |
                 v
       Ingestion job (Databricks)
                 |
                 v
 Bronze: immutable source copy + ingestion metadata
                 |
                 v
 Silver: typed, normalized, validated customer/product/order data
                 |
                 v
 Gold: enriched order-line detail + profit aggregate
                 |
                 +------> Databricks SQL aggregate queries
                 +------> authorized analytics consumers
```

Use governed Unity Catalog schemas and Delta tables for persisted layers, subject to confirmation of the target workspace and storage setup.

### Bronze

- Read the Excel, CSV, and JSON files into `customers_raw`, `products_raw`, and `order_lines_raw` Delta tables without changing or deleting the source files.
- Store source values as strings and normalize source column names to `snake_case`; add `_source_file`, `_ingested_at`, and `_run_id` metadata.
- Fail on missing, unexpected, or duplicate-normalized columns and malformed CSV/JSON input. Never put customer email, phone, or address in logs.
- Re-running a run ID replaces only that run's rows, avoiding duplicate Bronze records on retry.
- The customer workbook is parsed on the Spark driver with streaming Excel reads; large-scale sources should be delivered as CSV/Parquet/JSON rather than Excel.
- The ODCS YAML files are the runtime source of truth for Bronze table names, source columns, required fields, and generated metadata columns. Bronze loads them from the package and validates input headers and required values against them.

### Silver

- Parse source formats, normalize field names to `snake_case`, and cast values to explicit Spark types.
- Parse date strings using declared accepted formats; quarantine records that cannot be parsed.
- Validate keys, foreign keys, required fields, and numeric conversions before publishing.
- Keep PII in a restricted customer dataset. Exclude email, phone, and street address from enriched and aggregate outputs.
- Resolve product-key and unmatched-reference issues documented in [data-schema.md](./data-schema.md) before claiming complete enrichment.

### Gold

- Use PySpark to build the enriched `gold_sales_master` and grouped `gold_profit_aggregation` Delta tables.
- Join customer and product rows on their business key and `_run_id`; accepted Silver keys are unique within each run.
- Preserve `_run_id` so retries replace only the current run's output. Exclude customer email, phone, and address.
- Use SQL only for the four final profit reports: by year, year/category, customer, and customer/year.

## Transformation and execution

- Put reusable transformations, schema definitions, and quality checks in an installable `src/ecommerce_sales/` package.
- The production job invokes package entry points. Notebooks, if needed, remain thin and call the same package logic.
- PySpark handles Bronze, Silver, and Gold table creation. Short packaged SQL files define only the final aggregate reports.
- Jobs must be idempotent for a defined input/run identifier. Use safe Delta writes and prevent duplicate output on retries.
- Configure environment, catalog/schema, input locations, and run identifiers outside business logic.

## Proposed repository layout

```text
.
├── data/                         # Local supplied inputs; exclude from deployment artifacts
├── docs/                         # Design, schemas, operations, project requirements
├── resources/
│   └── jobs/                     # Databricks job resource YAML
├── src/
│   └── ecommerce_sales/
│       ├── __init__.py
│       ├── main.py               # Package/job entry point
│       ├── bronze/
│       │   ├── __init__.py
│       │   └── ingest.py         # Idempotent raw Delta ingestion
│       ├── silver/
│       │   ├── __init__.py
│       │   └── transform.py
│       ├── gold/
│       │   ├── __init__.py
│       │   ├── aggregate.py      # PySpark Gold tables + SQL report runner
│       │   └── sql/              # Four final Databricks SQL reports
│       └── contracts/
│           ├── bronze/           # ODCS YAML contracts for raw data
│           ├── silver/           # ODCS YAML contracts for normalized data
│           └── gold/             # ODCS YAML contracts for published data
├── tests/
│   ├── unit/
│   └── integration/
├── databricks.yml                # Asset Bundle targets/configuration
├── pyproject.toml                # Package metadata and dependencies
└── uv.lock                       # Generated reproducible dependency lock
```

The Bronze and Silver transformations and their ODCS contracts are implemented. The operational `notebooks/silver_layer.ipynb` reads the configured Unity Catalog Volume, runs Bronze ingestion, and publishes run-scoped typed customer, product, order-line, and quarantine tables in Silver. `notebooks/gold_layer.ipynb` runs PySpark Gold models and SQL reporting queries for a selected Silver run. Keep generated build artifacts, local virtual environments, credentials, and raw production data out of source control and deployment artifacts.

## Environments and deployment

- **Local/test:** fast unit tests with synthetic fixtures and no production credentials.
- **Development Databricks:** integration tests in isolated catalog/schema and non-production storage.
- **Production Databricks:** approved deployment of the same versioned package and job definitions.
- Define targets in a Databricks Asset Bundle configuration and jobs under `resources/jobs/` as YAML.
- Promote the same reviewed artifact between environments; do not maintain divergent production-only transformation code.
- Set workspace, runtime, access mode, compute, cadence, and catalog permissions when platform details are known.

## Security, observability, and failure behavior

- Enforce least privilege for raw, customer, and curated data; classify email, phone, and address as restricted PII.
- Retrieve secrets at runtime from the approved secret manager. Exclude PII and secret values from logs, exceptions, tests, and telemetry.
- Expose run ID, source identity/checksum, input/output/quarantine counts, quality outcomes, duration, and status.
- Send actionable failure alerts. Schema drift, failed parsing, duplicate keys, or unresolved references must not produce a success-shaped complete publish.
- Define retention, deletion, auditing, and access review with the data owner before production.

## Decisions required before implementation

1. What is the approved resolution for conflicting `Product ID` records and missing product references before Gold publication?
2. What data-quality thresholds, if any, should cause the overall run to fail after invalid rows are quarantined?
3. What are the Databricks workspace, cloud/storage location, Unity Catalog names, runtime, and deployment identity?
4. What schedule, retention, alerting, and production service-level objectives are required?
5. Is ML part of this deliverable? If so, what use case, owner, and model lifecycle are expected?
