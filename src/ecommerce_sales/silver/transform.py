"""Validate Bronze data and publish typed Silver tables plus quarantine records."""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from importlib.resources import files
import logging
import re
from typing import Any

import yaml

_LOGGER = logging.getLogger(__name__)
_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_METADATA_COLUMNS = ("_source_file", "_ingested_at", "_run_id")

_STRING_COLUMNS = {
    "customers": (
        "customer_id",
        "customer_name",
        "email",
        "phone",
        "address",
        "segment",
        "country",
        "city",
        "state",
        "postal_code",
        "region",
    ),
    "products": (
        "product_id",
        "category",
        "sub_category",
        "product_name",
        "state",
        "price_per_product",
    ),
    "order_lines": (
        "row_id",
        "order_id",
        "order_date",
        "ship_date",
        "ship_mode",
        "customer_id",
        "product_id",
        "quantity",
        "price",
        "discount",
        "profit",
    ),
}

_DATE_COLUMNS = ("order_date", "ship_date")
_DECIMAL_COLUMNS = ("price", "discount", "profit")
_QUARANTINE_COLUMNS = (
    "entity",
    "source_key",
    "reason_codes",
    "raw_record",
    *_METADATA_COLUMNS,
    "quarantined_at",
)


@dataclass(frozen=True)
class SilverResult:
    customers: Any
    products: Any
    order_lines: Any
    quarantine: Any


def _spark_functions() -> Any:
    from pyspark.sql import functions

    return functions


@lru_cache(maxsize=3)
def _contract_properties(entity: str) -> tuple[dict[str, Any], ...]:
    contract_path = files("ecommerce_sales.contracts.silver").joinpath(
        f"{entity}.yaml"
    )
    contract = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    if not isinstance(contract, dict) or contract.get("apiVersion") != "v3.2.0":
        raise ValueError(f"Invalid Silver ODCS v3.2.0 contract: {entity}.")
    if contract.get("kind") != "DataContract":
        raise ValueError(f"Invalid Silver contract kind: {entity}.")

    schemas = contract.get("schema")
    if not isinstance(schemas, list) or len(schemas) != 1 or not isinstance(schemas[0], dict):
        raise ValueError(f"Silver contract must define exactly one table: {entity}.")
    properties = schemas[0].get("properties")
    if not isinstance(properties, list) or not properties:
        raise ValueError(f"Silver contract has no column properties: {entity}.")

    validated_properties = []
    for prop in properties:
        if not isinstance(prop, dict):
            raise ValueError(f"Silver contract contains an invalid property: {entity}.")
        if not isinstance(prop.get("name"), str):
            raise ValueError(f"Silver contract contains an invalid column name: {entity}.")
        validated_properties.append(prop)
    return tuple(validated_properties)


@lru_cache(maxsize=3)
def _contract_columns(entity: str) -> tuple[str, ...]:
    return tuple(prop["name"] for prop in _contract_properties(entity))


@lru_cache(maxsize=3)
def _required_columns(entity: str) -> frozenset[str]:
    required = set()
    for prop in _contract_properties(entity):
        name = prop["name"]
        if prop.get("required", False) and "ingestion-metadata" not in prop.get("tags", []):
            required.add(name)
    return frozenset(required)


def _require_columns(dataframe: Any, entity: str) -> None:
    expected = set(_contract_columns(entity))
    actual = set(dataframe.columns)
    missing = sorted(expected - actual)
    unexpected = sorted(actual - expected)
    duplicates = sorted(
        {column for column in dataframe.columns if dataframe.columns.count(column) > 1}
    )
    if missing or unexpected or duplicates:
        raise ValueError(
            f"Bronze {entity} schema mismatch: "
            f"missing columns={missing}, unexpected columns={unexpected}, "
            f"duplicate columns={duplicates}."
        )


def _capture_raw_record(dataframe: Any) -> Any:
    F = _spark_functions()
    return dataframe.withColumn(
        "_raw_record",
        F.to_json(
            F.struct(*[F.col(column) for column in dataframe.columns]),
            options={"ignoreNullFields": "false"},
        ),
    )


def _normalize_strings(dataframe: Any, columns: tuple[str, ...]) -> Any:
    F = _spark_functions()
    for name in columns:
        value = F.trim(F.col(name))
        dataframe = dataframe.withColumn(
            name,
            F.when(F.length(value) == 0, F.lit(None).cast("string")).otherwise(value),
        )
    return dataframe


def _reasons_column(reasons: list[tuple[str, Any]]) -> Any:
    F = _spark_functions()
    return F.concat_ws(
        "|",
        *[F.when(condition, F.lit(code)) for code, condition in reasons],
    )


def _append_reason(dataframe: Any, code: str, condition: Any) -> Any:
    F = _spark_functions()
    return dataframe.withColumn(
        "_reason_codes",
        F.concat_ws(
            "|",
            F.col("_reason_codes"),
            F.when(condition, F.lit(code)),
        ),
    )


def _mark_duplicate_keys(
    dataframe: Any,
    key_column: str,
    reason_code: str,
) -> Any:
    F = _spark_functions()
    duplicate_keys = (
        dataframe.where(F.col(key_column).isNotNull())
        .groupBy(key_column)
        .count()
        .where(F.col("count") > 1)
        .select(key_column)
        .withColumn("_duplicate_key", F.lit(True))
    )
    marked = dataframe.join(duplicate_keys, on=key_column, how="left")
    marked = _append_reason(
        marked,
        reason_code,
        F.coalesce(F.col("_duplicate_key"), F.lit(False)),
    )
    return marked.drop("_duplicate_key")


def _mark_required_string_fields(
    dataframe: Any,
    entity: str,
    required_columns: frozenset[str],
) -> Any:
    F = _spark_functions()
    reasons = [
        (f"missing_{column}", F.col(column).isNull())
        for column in _STRING_COLUMNS[entity]
        if column in required_columns
    ]
    return dataframe.withColumn("_reason_codes", _reasons_column(reasons))


def _cast_field(
    dataframe: Any,
    column: str,
    expression: Any,
    required: bool,
) -> tuple[Any, list[tuple[str, Any]]]:
    F = _spark_functions()
    raw = F.col(column)
    missing_name = f"__missing_{column}"
    invalid_name = f"__invalid_{column}"
    dataframe = dataframe.withColumn(missing_name, raw.isNull())
    parsed = expression
    dataframe = dataframe.withColumn(
        invalid_name,
        raw.isNotNull() & parsed.isNull(),
    ).withColumn(column, parsed)
    reasons: list[tuple[str, Any]] = []
    if required:
        reasons.append((f"missing_{column}", F.col(missing_name)))
    reasons.append((f"invalid_{column}", F.col(invalid_name)))
    return dataframe, reasons


def _add_cast_reasons(
    dataframe: Any,
    reasons: list[tuple[str, Any]],
) -> Any:
    F = _spark_functions()
    current = F.col("_reason_codes")
    cast_reason_codes = _reasons_column(reasons)
    return dataframe.withColumn(
        "_reason_codes",
        F.concat_ws(
            "|",
            F.when(F.length(current) > 0, current),
            F.when(F.length(cast_reason_codes) > 0, cast_reason_codes),
        ),
    )


def _to_quarantine(dataframe: Any, entity: str) -> Any:
    F = _spark_functions()
    return dataframe.where(F.length(F.col("_reason_codes")) > 0).select(
        F.lit(entity).alias("entity"),
        F.col("_source_key").cast("string").alias("source_key"),
        F.col("_reason_codes").alias("reason_codes"),
        F.col("_raw_record").alias("raw_record"),
        *[F.col(column) for column in _METADATA_COLUMNS],
        F.current_timestamp().alias("quarantined_at"),
    )


def _clean_output(dataframe: Any, entity: str) -> Any:
    F = _spark_functions()
    return dataframe.where(F.length(F.col("_reason_codes")) == 0).select(
        *[F.col(column) for column in _contract_columns(entity)]
    )


def _prepare_customers(dataframe: Any) -> Any:
    F = _spark_functions()
    dataframe = _capture_raw_record(dataframe)
    dataframe = _normalize_strings(dataframe, _STRING_COLUMNS["customers"])
    dataframe = dataframe.withColumn("_source_key", F.col("customer_id"))
    required = _required_columns("customers")
    dataframe = _mark_required_string_fields(dataframe, "customers", required)
    return _mark_duplicate_keys(dataframe, "customer_id", "duplicate_customer_id")


def _prepare_products(dataframe: Any) -> Any:
    F = _spark_functions()
    dataframe = _capture_raw_record(dataframe)
    dataframe = _normalize_strings(dataframe, _STRING_COLUMNS["products"])
    dataframe = dataframe.withColumn("_source_key", F.col("product_id"))
    required = _required_columns("products")
    dataframe = _mark_required_string_fields(dataframe, "products", required)

    price = F.expr("try_cast(`price_per_product` AS DECIMAL(18, 9))")
    dataframe, cast_reasons = _cast_field(
        dataframe,
        "price_per_product",
        price,
        "price_per_product" in required,
    )
    dataframe = _add_cast_reasons(dataframe, cast_reasons)
    return _mark_duplicate_keys(dataframe, "product_id", "duplicate_product_id")


def _prepare_order_lines(dataframe: Any) -> Any:
    F = _spark_functions()
    dataframe = _capture_raw_record(dataframe)
    dataframe = _normalize_strings(dataframe, _STRING_COLUMNS["order_lines"])
    dataframe = dataframe.withColumn("_source_key", F.col("row_id"))
    required = _required_columns("order_lines")
    dataframe = _mark_required_string_fields(dataframe, "order_lines", required)

    cast_reasons: list[tuple[str, Any]] = []
    cast_fields = (
        ("row_id", F.expr("try_cast(`row_id` AS BIGINT)")),
        ("quantity", F.expr("try_cast(`quantity` AS INT)")),
        *[
            (
                column,
                F.to_date(
                    F.try_to_timestamp(F.col(column), F.lit("d/M/yyyy"))
                ),
            )
            for column in _DATE_COLUMNS
        ],
        *[
            (
                column,
                F.round(
                    F.expr(f"try_cast(`{column}` AS DECIMAL(18, 9))"),
                    2,
                ).cast("DECIMAL(18, 2)"),
            )
            for column in _DECIMAL_COLUMNS
        ],
    )
    for column, expression in cast_fields:
        dataframe, field_reasons = _cast_field(
            dataframe,
            column,
            expression,
            column in required,
        )
        cast_reasons.extend(field_reasons)

    dataframe = _add_cast_reasons(dataframe, cast_reasons)
    return _mark_duplicate_keys(dataframe, "row_id", "duplicate_row_id")


def _with_reference_reasons(
    order_lines: Any,
    customers: Any,
    products: Any,
) -> Any:
    F = _spark_functions()
    customer_keys = (
        customers.select("customer_id")
        .withColumn("_customer_found", F.lit(True))
    )
    product_keys = (
        products.select("product_id")
        .withColumn("_product_found", F.lit(True))
    )
    order_lines = order_lines.join(customer_keys, on="customer_id", how="left")
    order_lines = order_lines.join(product_keys, on="product_id", how="left")
    order_lines = _append_reason(
        order_lines,
        "unresolved_customer_reference",
        F.col("_customer_found").isNull(),
    )
    order_lines = _append_reason(
        order_lines,
        "unresolved_product_reference",
        F.col("_product_found").isNull(),
    )
    return order_lines.drop("_customer_found", "_product_found")


def transform_silver_frames(
    customers_raw: Any,
    products_raw: Any,
    order_lines_raw: Any,
    run_id: str,
) -> SilverResult:
    """Return run-scoped clean Silver frames and rejected records."""
    F = _spark_functions()
    if not isinstance(run_id, str) or not _RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError("run_id must use letters, numbers, dots, underscores, or hyphens.")

    raw_frames = {
        "customers": customers_raw,
        "products": products_raw,
        "order_lines": order_lines_raw,
    }
    scoped_frames = {}
    for entity, dataframe in raw_frames.items():
        _require_columns(dataframe, entity)
        scoped_frames[entity] = dataframe.where(F.col("_run_id") == run_id)

    prepared_customers = _prepare_customers(scoped_frames["customers"])
    prepared_products = _prepare_products(scoped_frames["products"])
    prepared_order_lines = _prepare_order_lines(scoped_frames["order_lines"])

    clean_customers = _clean_output(prepared_customers, "customers")
    clean_products = _clean_output(prepared_products, "products")
    prepared_order_lines = _with_reference_reasons(
        prepared_order_lines,
        clean_customers,
        clean_products,
    )
    clean_order_lines = _clean_output(prepared_order_lines, "order_lines")

    quarantine = (
        _to_quarantine(prepared_customers, "customer")
        .unionByName(_to_quarantine(prepared_products, "product"))
        .unionByName(_to_quarantine(prepared_order_lines, "order_line"))
        .select(*_QUARANTINE_COLUMNS)
    )
    return SilverResult(
        customers=clean_customers,
        products=clean_products,
        order_lines=clean_order_lines,
        quarantine=quarantine,
    )


def _validate_target(catalog: str, schema: str, run_id: str) -> None:
    for label, value in (("catalog", catalog), ("schema", schema)):
        if not isinstance(value, str) or not _IDENTIFIER_PATTERN.fullmatch(value):
            raise ValueError(f"{label} must be a simple SQL identifier.")
    if not isinstance(run_id, str) or not _RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError("run_id must use letters, numbers, dots, underscores, or hyphens.")


def _write_run_scoped(
    dataframe: Any,
    catalog: str,
    schema: str,
    table: str,
    run_id: str,
    spark: Any,
) -> None:
    table_path = f"{catalog}.{schema}.{table}"
    writer = dataframe.write.format("delta").mode("overwrite")
    if spark.catalog.tableExists(table_path):
        writer = writer.option("replaceWhere", f"_run_id = '{run_id}'")
    writer.saveAsTable(f"`{catalog}`.`{schema}`.`{table}`")


def run(
    spark: Any,
    catalog: str,
    bronze_schema: str,
    silver_schema: str,
    run_id: str,
) -> dict[str, int]:
    """Transform Bronze tables for one run and replace that run's Silver output."""
    F = _spark_functions()
    _validate_target(catalog, bronze_schema, run_id)
    _validate_target(catalog, silver_schema, run_id)

    table_names = {
        "customers": "customers_raw",
        "products": "products_raw",
        "order_lines": "order_lines_raw",
    }
    _LOGGER.info(
        "Starting Silver run_id=%s bronze=%s.%s silver=%s.%s",
        run_id,
        catalog,
        bronze_schema,
        catalog,
        silver_schema,
    )
    raw_frames = {
        entity: spark.table(f"`{catalog}`.`{bronze_schema}`.`{table}`")
        for entity, table in table_names.items()
    }
    input_counts = {}
    for entity, dataframe in raw_frames.items():
        input_counts[entity] = dataframe.where(F.col("_run_id") == run_id).count()
        if input_counts[entity] == 0:
            raise ValueError(
                f"Bronze table {table_names[entity]} has no rows for run_id={run_id}."
            )
    _LOGGER.info("Silver run_id=%s input counts=%s", run_id, input_counts)

    result = transform_silver_frames(
        raw_frames["customers"],
        raw_frames["products"],
        raw_frames["order_lines"],
        run_id,
    )
    outputs = {
        "customer": result.customers,
        "product": result.products,
        "order_line": result.order_lines,
        "quarantine": result.quarantine,
    }
    counts = {name: dataframe.count() for name, dataframe in outputs.items()}
    reason_counts = [
        {
            "entity": row["entity"],
            "reason_codes": row["reason_codes"],
            "rows": row["count"],
        }
        for row in (
            result.quarantine.groupBy("entity", "reason_codes")
            .count()
            .collect()
        )
    ]
    _LOGGER.info(
        "Silver run_id=%s output counts=%s quarantine reasons=%s",
        run_id,
        counts,
        reason_counts,
    )

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{silver_schema}`")
    for table, dataframe in outputs.items():
        _write_run_scoped(dataframe, catalog, silver_schema, table, run_id, spark)
        _LOGGER.info(
            "Wrote Silver table=%s.%s.%s rows=%d",
            catalog,
            silver_schema,
            table,
            counts[table],
        )
    return counts
