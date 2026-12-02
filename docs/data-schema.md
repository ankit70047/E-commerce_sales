# Data Schema and Contract Design

## Source inventory

The following inventory describes the currently supplied files. Counts are a point-in-time profile, not permanent row-count assertions.

| File | Format | Observed rows | Source columns |
|---|---|---:|---|
| `Customer.xlsx` | Excel, one worksheet | 793 | `Customer ID`, `Customer Name`, `email`, `phone`, `address`, `Segment`, `Country`, `City`, `State`, `Postal Code`, `Region` |
| `Products.csv` | CSV with header | 1,851 | `Product ID`, `Category`, `Sub-Category`, `Product Name`, `State`, `Price per product` |
| `Orders.json` | JSON array of objects | 9,994 | `Row ID`, `Order ID`, `Order Date`, `Ship Date`, `Ship Mode`, `Customer ID`, `Product ID`, `Quantity`, `Price`, `Discount`, `Profit` |

### Observed types and handling

- Customer identifiers, names, contact/address fields, geography, segment, postal code, and region are text-like. Preserve postal codes as strings.
- Product identifiers/descriptors are text. `Price per product` reaches nine decimal places in this input.
- `Row ID` and `Quantity` are integers. Order dates use day/month/year with one- or two-digit day and month fields. `Price`, `Discount`, and `Profit` are numeric; `Discount` is represented as both integer and floating-point JSON numbers. The observed `Price`, `Discount`, and `Profit` values have at most two decimal places.
- Cast numeric source values from their textual representation to explicit Spark `DecimalType`, not binary floating point. Confirm precision/scale against future source versions before finalizing contract enforcement.

## Bronze tables

The Bronze ingestor writes `customers_raw`, `products_raw`, and `order_lines_raw` to the configured catalog/schema. Source field names are normalized to `snake_case`; values remain strings so Silver owns type conversion. Each table includes `_source_file`, `_ingested_at`, and `_run_id`. The three simple ODCS v3.2.0 contracts under `src/ecommerce_sales/contracts/bronze/` describe these tables. Source files are read in place and are not modified or deleted.

## Logical curated schemas

Names below are normalized logical names. Exact Delta table names and catalog paths belong in environment configuration.

### `silver.customer`

| Column | Type | Constraints / handling |
|---|---|---|
| `customer_id` | STRING | Required; intended business key |
| `customer_name` | STRING | Required for requested enrichment |
| `email` | STRING | Restricted PII; not propagated to gold |
| `phone` | STRING | Restricted PII; not propagated to gold |
| `address` | STRING | Restricted PII; not propagated to gold |
| `segment` | STRING | Preserve source value |
| `country` | STRING | Required for requested enrichment |
| `city` | STRING | Preserve source value |
| `state` | STRING | Preserve source value |
| `postal_code` | STRING | Preserve leading zeros |
| `region` | STRING | Preserve source value |

### `silver.product`

| Column | Type | Constraints / handling |
|---|---|---|
| `product_id` | STRING | Source reference; uniqueness currently violated |
| `category` | STRING | Preserve source value |
| `sub_category` | STRING | Normalize source `Sub-Category` |
| `product_name` | STRING | Preserve source value |
| `state` | STRING | Preserve source value; duplicate records conflict |
| `price_per_product` | DECIMAL | Preserve source precision (observed up to scale 9); final precision to be contracted |

The Silver transformation quarantines every row for a duplicate `product_id`; it does not select an arbitrary winner. The full product row remains available in Bronze and in the restricted quarantine table for review.

### `silver.order_line`

| Column | Type | Constraints / handling |
|---|---|---|
| `row_id` | BIGINT | Required source row key; unique in current input |
| `order_id` | STRING | Required; not the order-line key |
| `order_date` | DATE | Parse from supported source formats |
| `ship_date` | DATE | Parse from supported source formats |
| `ship_mode` | STRING | Preserve source value |
| `customer_id` | STRING | Required customer reference |
| `product_id` | STRING | Required product reference; unresolved or ambiguous references are quarantined |
| `quantity` | INT | Required integer; confirm valid business range with owner |
| `price` | DECIMAL(18,2) | Source `Price`; observed scale is at most 2 |
| `discount` | DECIMAL(18,2) | Source `Discount`; normalize integer/float representations |
| `profit` | DECIMAL(18,2) | Source `Profit`; round explicitly to two decimal places |

### `gold.gold_sales_master`

One row per accepted `row_id` per `_run_id`, joined to the approved customer and
product records using both the entity ID and `_run_id`. Gold excludes customer
email, phone, and street address.

| Column | Type |
|---|---|
| `row_id`, `order_id` | BIGINT, STRING |
| `order_date`, `ship_date` | DATE, DATE |
| `year` | INT, derived from `order_date` |
| `ship_mode` | STRING |
| `customer_id`, `customer_name`, `customer_country` | STRING, STRING, STRING |
| `product_id`, `product_category`, `product_sub_category` | STRING, STRING, STRING |
| `quantity` | INT |
| `price`, `discount`, `profit` | DECIMAL; `profit` rounded to scale 2 |
| `_run_id` | STRING |

Do not include customer email, phone, street address, or other unneeded PII in this table.

### `gold.gold_profit_aggregation`

One row per `_run_id`, `year`, `product_category`, `product_sub_category`, and
`customer_id` (with `customer_name` as a descriptive attribute). `total_profit`
is the sum of accepted order-line profit at two-decimal precision. PySpark
groups from `gold_sales_master`, after unique Silver dimension matches, to
avoid multiplying measures.

## SQL aggregate outputs

The packaged SQL queries in `src/ecommerce_sales/gold/sql/` return:

1. Profit by `year`.
2. Profit by `year` and `product_category`.
3. Profit by `customer_id` and `customer_name`.
4. Profit by `customer_id`, `customer_name`, and `year`.

Derive these from accepted `gold_sales_master` rows filtered to the current
`_run_id`. Profit must not be double-counted by a many-to-many join.

## Key, relationship, and quality observations

Profile of the current supplied files:

- `Orders.json`: 9,994 rows; `Row ID` has no duplicate values.
- `Customer.xlsx`: 793 rows; `Customer ID` has no duplicate values.
- All current order-line customer IDs match a customer record.
- `Products.csv`: 1,851 rows contain 33 duplicate `Product ID` values (66 rows in those duplicate groups); none are exact duplicate rows. The groups conflict on product price in all 33 groups, product name in 32, and state in 29.
- 204 order lines reference product IDs absent from `Products.csv`.

These are observed input conditions, not acceptable production outcomes. Silver quarantines conflicting product rows and order lines whose customer/product references do not resolve to a unique accepted entity. Arbitrary product deduplication can change category attribution or multiply profit. Gold cannot claim complete coverage until the owner approves an authoritative product mapping or an explicit unknown-product policy. Bronze retains all input rows while that decision is pending.

## Contract checks to implement

The future versioned contracts under `src/ecommerce_sales/contracts/` should define:

- Required files/formats, required columns/JSON keys, and schema evolution policy.
- Required field/null checks and explicit numeric/date casts.
- Uniqueness for `row_id` and `customer_id`; settle product-key policy before enforcing product uniqueness.
- Referential integrity for customer and product IDs; unresolved references are quarantined with reason codes and published counts.
- Date parseability and date ordering; confirm whether `ship_date < order_date` is invalid.
- Decimal precision/scale, profit rounding, and quantity/discount business bounds with the data owner.
- PII classification and permitted propagation into each layer.
- Contract versioning and required behavior for breaking source changes.

Do not silently drop, deduplicate, default, or coerce invalid records. Record rejected counts and reasons; do not expose sensitive row contents in logs.
