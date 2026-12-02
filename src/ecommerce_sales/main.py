"""Command-line entry point for the Databricks medallion job stages."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path
import sys
from typing import Sequence

def _find_source_root() -> Path | None:
    module_file = globals().get("__file__")
    if module_file:
        return Path(module_file).resolve().parents[1]

    current_directory = Path.cwd().resolve()
    for directory in (current_directory, *current_directory.parents):
        for candidate in (directory / "src", directory):
            if (candidate / "ecommerce_sales").is_dir():
                return candidate
    return None


_SOURCE_ROOT = _find_source_root()
if _SOURCE_ROOT is not None and str(_SOURCE_ROOT) not in sys.path:
    sys.path.insert(0, str(_SOURCE_ROOT))

from ecommerce_sales.bronze.ingest import ingest_bronze
from ecommerce_sales.gold.aggregate import run as run_gold
from ecommerce_sales.silver.transform import run as run_silver


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=("bronze", "silver", "gold"), required=True)
    parser.add_argument("--customers-path")
    parser.add_argument("--products-path")
    parser.add_argument("--order-lines-path")
    parser.add_argument("--catalog")
    parser.add_argument("--schema", default="bronze")
    parser.add_argument("--bronze-schema", default="bronze")
    parser.add_argument("--silver-schema", default="silver")
    parser.add_argument("--gold-schema", default="gold")
    parser.add_argument("--run-id")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    args = _parse_args(argv)
    logger = logging.getLogger(__name__)
    logger.info("Starting Databricks %s stage", args.stage)

    try:
        if args.stage == "bronze":
            required_values = (
                args.customers_path,
                args.products_path,
                args.order_lines_path,
                args.catalog,
                args.run_id,
            )
            if not all(required_values):
                raise ValueError(
                    "Bronze stage requires customers, products, and order-lines paths, "
                    "a catalog, and a run ID."
                )
            from pyspark.sql import SparkSession

            spark = SparkSession.builder.getOrCreate()
            ingest_bronze(
                spark,
                source_paths={
                    "customers": args.customers_path,
                    "products": args.products_path,
                    "order_lines": args.order_lines_path,
                },
                catalog=args.catalog,
                schema=args.schema,
                run_id=args.run_id,
            )
        elif args.stage == "silver":
            required_values = (
                args.catalog,
                args.bronze_schema,
                args.silver_schema,
                args.run_id,
            )
            if not all(required_values):
                raise ValueError(
                    "Silver stage requires a catalog, Bronze schema, Silver schema, "
                    "and run ID."
                )
            from pyspark.sql import SparkSession

            spark = SparkSession.builder.getOrCreate()
            run_silver(
                spark,
                catalog=args.catalog,
                bronze_schema=args.bronze_schema,
                silver_schema=args.silver_schema,
                run_id=args.run_id,
            )
        else:
            required_values = (
                args.catalog,
                args.silver_schema,
                args.gold_schema,
                args.run_id,
            )
            if not all(required_values):
                raise ValueError(
                    "Gold stage requires a catalog, Silver schema, Gold schema, "
                    "and run ID."
                )
            from pyspark.sql import SparkSession

            spark = SparkSession.builder.getOrCreate()
            aggregates = run_gold(
                spark,
                catalog=args.catalog,
                silver_schema=args.silver_schema,
                gold_schema=args.gold_schema,
                run_id=args.run_id,
            )
            for name, dataframe in aggregates.items():
                logger.info("Gold SQL aggregate=%s rows=%d", name, dataframe.count())
    except Exception:
        logger.exception("Databricks %s stage failed", args.stage)
        raise

    logger.info("Completed Databricks %s stage", args.stage)


if __name__ == "__main__":
    main()