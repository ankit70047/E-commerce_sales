"""Build Gold tables with PySpark and return the reporting SQL results."""

from __future__ import annotations

from dataclasses import dataclass
from importlib.resources import files
import logging
import re
from typing import Any

_LOGGER = logging.getLogger(__name__)
_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_AGGREGATE_QUERIES = (
    "profit_by_year.sql",
    "profit_by_year_category.sql",
    "profit_by_customer.sql",
    "profit_by_customer_year.sql",
)


@dataclass(frozen=True)
class GoldFrames:
    master: Any
    profit_aggregation: Any


def _validate_target(
    catalog: str,
    silver_schema: str,
    gold_schema: str,
    run_id: str,
) -> None:
    for label, value in (
        ("catalog", catalog),
        ("Silver schema", silver_schema),
        ("Gold schema", gold_schema),
    ):
        if not isinstance(value, str) or not _IDENTIFIER_PATTERN.fullmatch(value):
            raise ValueError(f"{label} must be a simple SQL identifier.")
    if not isinstance(run_id, str) or not _RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError("run_id must use letters, numbers, dots, underscores, or hyphens.")


def _aggregate_queries(
    catalog: str,
    gold_schema: str,
    run_id: str,
) -> dict[str, str]:
    if not isinstance(catalog, str) or not _IDENTIFIER_PATTERN.fullmatch(catalog):
        raise ValueError("catalog must be a simple SQL identifier.")
    if not isinstance(gold_schema, str) or not _IDENTIFIER_PATTERN.fullmatch(gold_schema):
        raise ValueError("Gold schema must be a simple SQL identifier.")
    if not isinstance(run_id, str) or not _RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError("run_id must use letters, numbers, dots, underscores, or hyphens.")

    sql_directory = files("ecommerce_sales.gold").joinpath("sql")
    rendered = {}
    for filename in _AGGREGATE_QUERIES:
        statement = sql_directory.joinpath(filename).read_text(encoding="utf-8")
        rendered[filename.removesuffix(".sql")] = (
            statement.replace("__CATALOG__", f"`{catalog}`")
            .replace("__GOLD_SCHEMA__", f"`{gold_schema}`")
            .replace("__RUN_ID__", f"'{run_id}'")
        )
    return rendered


def transform_gold_frames(
    customers: Any,
    products: Any,
    order_lines: Any,
    run_id: str,
) -> GoldFrames:
    """Join one validated Silver run and create its business and summary frames."""
    if not isinstance(run_id, str) or not _RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError("run_id must use letters, numbers, dots, underscores, or hyphens.")

    from pyspark.sql import functions as F

    customer_rows = (
        customers.where(F.col("_run_id") == run_id)
        .select("customer_id", "customer_name", "country", "_run_id")
    )
    product_rows = (
        products.where(F.col("_run_id") == run_id)
        .select("product_id", "category", "sub_category", "_run_id")
    )
    order_rows = order_lines.where(F.col("_run_id") == run_id).select(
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
        "_run_id",
    )

    master = (
        order_rows.join(
            customer_rows,
            on=["customer_id", "_run_id"],
            how="inner",
        )
        .join(product_rows, on=["product_id", "_run_id"], how="inner")
        .select(
            "row_id",
            "order_id",
            "order_date",
            "ship_date",
            F.year("order_date").alias("year"),
            "ship_mode",
            "customer_id",
            "customer_name",
            F.col("country").alias("customer_country"),
            "product_id",
            F.col("category").alias("product_category"),
            F.col("sub_category").alias("product_sub_category"),
            "quantity",
            "price",
            "discount",
            F.round(F.col("profit"), 2).cast("DECIMAL(18, 2)").alias("profit"),
            "_run_id",
        )
    )
    profit_aggregation = master.groupBy(
        "_run_id",
        "year",
        "product_category",
        "product_sub_category",
        "customer_id",
        "customer_name",
    ).agg(
        F.round(F.sum("profit"), 2)
        .cast("DECIMAL(38, 2)")
        .alias("total_profit")
    )
    return GoldFrames(master, profit_aggregation)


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
    silver_schema: str = "silver",
    gold_schema: str = "gold",
    run_id: str = "",
) -> dict[str, Any]:
    """Write Gold tables for a Silver run and return its four SQL aggregates."""
    _validate_target(catalog, silver_schema, gold_schema, run_id)
    _LOGGER.info(
        "Starting Gold run_id=%s silver=%s.%s gold=%s.%s",
        run_id,
        catalog,
        silver_schema,
        catalog,
        gold_schema,
    )

    silver_tables = {
        "customers": "customer",
        "products": "product",
        "order_lines": "order_line",
    }
    inputs = {
        name: spark.table(f"`{catalog}`.`{silver_schema}`.`{table}`")
        for name, table in silver_tables.items()
    }
    for name, dataframe in inputs.items():
        if dataframe.where(f"_run_id = '{run_id}'").limit(1).count() == 0:
            raise ValueError(f"Silver table {silver_tables[name]} has no rows for run_id={run_id}.")

    frames = transform_gold_frames(
        inputs["customers"],
        inputs["products"],
        inputs["order_lines"],
        run_id,
    )
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{gold_schema}`")
    outputs = {
        "gold_sales_master": frames.master,
        "gold_profit_aggregation": frames.profit_aggregation,
    }
    for table, dataframe in outputs.items():
        _write_run_scoped(dataframe, catalog, gold_schema, table, run_id, spark)
        _LOGGER.info("Wrote Gold table=%s.%s.%s", catalog, gold_schema, table)

    aggregates = {
        name: spark.sql(statement)
        for name, statement in _aggregate_queries(
            catalog,
            gold_schema,
            run_id,
        ).items()
    }
    _LOGGER.info("Prepared Gold SQL aggregates=%s run_id=%s", list(aggregates), run_id)
    return aggregates
