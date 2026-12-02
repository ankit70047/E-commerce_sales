"""Raw ingestion for the supplied e-commerce source files."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from importlib.resources import files
from io import BytesIO
from typing import Any, Mapping

from openpyxl import load_workbook
import yaml

_LOGGER = logging.getLogger(__name__)

_SOURCE_FILES = {
    "customers": "Customer.xlsx",
    "products": "Products.csv",
    "order_lines": "Orders.json",
}

_METADATA_TAG = "ingestion-metadata"
_METADATA_VALUES = frozenset({"_source_file", "_ingested_at", "_run_id"})
_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


@dataclass(frozen=True)
class BronzeContract:
    table_name: str
    source_columns: tuple[str, ...]
    required_source_columns: tuple[str, ...]
    metadata_columns: tuple[str, ...]


def _load_bronze_contract(source_name: str) -> BronzeContract:
    contract_path = files("ecommerce_sales.contracts.bronze").joinpath(
        f"{source_name}.yaml"
    )
    contract = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    if not isinstance(contract, dict) or contract.get("apiVersion") != "v3.2.0":
        raise ValueError(f"Invalid ODCS v3.2.0 Bronze contract: {source_name}.")
    if contract.get("kind") != "DataContract":
        raise ValueError(f"Invalid ODCS contract kind: {source_name}.")

    schema = contract.get("schema")
    if not isinstance(schema, list) or len(schema) != 1 or not isinstance(schema[0], dict):
        raise ValueError(f"Bronze contract must define exactly one table: {source_name}.")
    table_name = schema[0].get("name")
    if not isinstance(table_name, str) or not _IDENTIFIER_PATTERN.fullmatch(table_name):
        raise ValueError(f"Bronze contract has an invalid table name: {source_name}.")

    properties = schema[0].get("properties")
    if not isinstance(properties, list) or not properties:
        raise ValueError(f"Bronze contract has no column properties: {source_name}.")

    source_columns: list[str] = []
    required_source_columns: list[str] = []
    metadata_columns: list[str] = []
    all_names: set[str] = set()
    for prop in properties:
        if not isinstance(prop, dict):
            raise ValueError(f"Bronze contract contains an invalid property: {source_name}.")
        name = prop.get("name")
        if not isinstance(name, str) or not _IDENTIFIER_PATTERN.fullmatch(name):
            raise ValueError(f"Bronze contract contains an invalid column name: {source_name}.")
        if name in all_names:
            raise ValueError(f"Bronze contract contains duplicate columns: {source_name}.")
        all_names.add(name)

        tags = prop.get("tags", [])
        if not isinstance(tags, list) or any(not isinstance(tag, str) for tag in tags):
            raise ValueError(f"Bronze contract contains invalid column tags: {source_name}.")
        required = prop.get("required", False)
        if not isinstance(required, bool):
            raise ValueError(f"Bronze contract contains an invalid required flag: {source_name}.")

        if _METADATA_TAG in tags:
            metadata_columns.append(name)
        else:
            source_columns.append(name)
            if required:
                required_source_columns.append(name)

    if set(metadata_columns) != _METADATA_VALUES:
        raise ValueError(
            f"Bronze contract must declare ingestion metadata columns: {source_name}."
        )

    return BronzeContract(
        table_name=table_name,
        source_columns=tuple(source_columns),
        required_source_columns=tuple(required_source_columns),
        metadata_columns=tuple(metadata_columns),
    )


def _normalize_column_name(name: str) -> str:
    normalized = re.sub(r"[^a-zA-Z0-9]+", "_", name.strip()).strip("_")
    return normalized.lower()


def _validate_headers(contract: BronzeContract, headers: list[str]) -> list[str]:
    normalized = [_normalize_column_name(header) for header in headers]
    if any(not name for name in normalized):
        raise ValueError(f"{contract.table_name} input contains a blank column name.")
    if len(normalized) != len(set(normalized)):
        raise ValueError(
            f"{contract.table_name} input contains duplicate normalized column names."
        )

    expected = set(contract.source_columns)
    actual = set(normalized)
    missing = sorted(expected - actual)
    unexpected = sorted(actual - expected)
    if missing or unexpected:
        raise ValueError(
            f"{contract.table_name} input schema mismatch: "
            f"missing columns={missing}, unexpected columns={unexpected}."
        )
    return normalized


def _normalize_dataframe_columns(contract: BronzeContract, dataframe: Any) -> Any:
    normalized = _validate_headers(contract, list(dataframe.columns))
    return dataframe.toDF(*normalized)


def _source_text(value: Any) -> str | None:
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _read_customers_xlsx(spark: Any, path: str, contract: BronzeContract) -> Any:
    binary_files = (
        spark.read.format("binaryFile")
        .load(path)
        .select("path", "content")
        .limit(2)
        .collect()
    )
    if len(binary_files) != 1:
        raise ValueError("Customer.xlsx input must resolve to exactly one file.")

    workbook = load_workbook(
        BytesIO(bytes(binary_files[0]["content"])),
        read_only=True,
        data_only=True,
    )
    try:
        if len(workbook.worksheets) != 1:
            raise ValueError("Customer.xlsx input must contain exactly one worksheet.")
        worksheet = workbook.active
        rows = worksheet.iter_rows(values_only=True)
        header = next(rows, None)
        if header is None:
            raise ValueError("Customer.xlsx input is empty.")

        source_headers = [
            "" if value is None else str(value).strip()
            for value in header
        ]
        normalized_headers = _validate_headers(contract, source_headers)
        records = []
        for row in rows:
            if not any(value is not None for value in row):
                continue
            if len(row) > len(normalized_headers) and any(
                value is not None for value in row[len(normalized_headers) :]
            ):
                raise ValueError("Customer.xlsx contains data beyond its header columns.")
            records.append({
                name: _source_text(value)
                for name, value in zip(normalized_headers, row)
            })
        schema = ", ".join(f"`{name}` STRING" for name in normalized_headers)
        return spark.createDataFrame(records, schema=schema)
    finally:
        workbook.close()


def _read_csv(spark: Any, path: str, contract: BronzeContract) -> Any:
    dataframe = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "FAILFAST")
        .option("encoding", "UTF-8")
        .option("multiLine", "true")
        .option("escape", '"')
        .csv(path)
    )
    return _normalize_dataframe_columns(contract, dataframe)


def _read_json(spark: Any, path: str, contract: BronzeContract) -> Any:
    dataframe = (
        spark.read.option("multiLine", "true")
        .option("primitivesAsString", "true")
        .option("mode", "FAILFAST")
        .json(path)
    )
    return _normalize_dataframe_columns(contract, dataframe)


def _add_metadata(
    dataframe: Any,
    source_file: str,
    run_id: str,
    contract: BronzeContract,
) -> Any:
    from pyspark.sql import functions

    values = {
        "_source_file": functions.lit(source_file),
        "_ingested_at": functions.current_timestamp(),
        "_run_id": functions.lit(run_id),
    }
    for column in contract.metadata_columns:
        dataframe = dataframe.withColumn(column, values[column])
    return dataframe


def _validate_required_values(dataframe: Any, contract: BronzeContract) -> None:
    if not contract.required_source_columns:
        return

    from pyspark.sql import functions

    invalid_rows = None
    for column in contract.required_source_columns:
        value = functions.col(f"`{column}`")
        invalid_value = value.isNull() | (functions.trim(value) == "")
        invalid_rows = (
            invalid_value
            if invalid_rows is None
            else invalid_rows | invalid_value
        )
    if dataframe.filter(invalid_rows).limit(1).count() > 0:
        raise ValueError(
            f"{contract.table_name} input contains null or blank values "
            f"in required columns {list(contract.required_source_columns)}."
        )


def _validate_inputs(
    source_paths: Mapping[str, str],
    catalog: str,
    schema: str,
    run_id: str,
) -> None:
    expected_sources = set(_SOURCE_FILES)
    actual_sources = set(source_paths)
    if actual_sources != expected_sources:
        missing = sorted(expected_sources - actual_sources)
        unexpected = sorted(actual_sources - expected_sources)
        raise ValueError(
            f"source_paths must contain exactly {sorted(expected_sources)}; "
            f"missing={missing}, unexpected={unexpected}."
        )
    if any(not isinstance(path, str) or not path.strip() for path in source_paths.values()):
        raise ValueError("Source paths must not be empty.")
    for label, identifier in (("catalog", catalog), ("schema", schema)):
        if not isinstance(identifier, str) or not _IDENTIFIER_PATTERN.fullmatch(identifier):
            raise ValueError(f"{label} must be a simple SQL identifier.")
    if not isinstance(run_id, str) or not _RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError("run_id must use letters, numbers, dots, underscores, or hyphens.")


def _read_source(spark: Any, source_name: str, path: str) -> Any:
    contract = _load_bronze_contract(source_name)
    if source_name == "customers":
        return _read_customers_xlsx(spark, path, contract), contract
    if source_name == "products":
        return _read_csv(spark, path, contract), contract
    return _read_json(spark, path, contract), contract


def _write_run(
    dataframe: Any,
    catalog: str,
    schema: str,
    table: str,
    run_id: str,
    spark: Any,
) -> None:
    table_exists = spark.catalog.tableExists(f"{catalog}.{schema}.{table}")
    writer = dataframe.write.format("delta").mode("overwrite")
    if table_exists:
        writer = writer.option("replaceWhere", f"_run_id = '{run_id}'")
    writer.saveAsTable(f"`{catalog}`.`{schema}`.`{table}`")


def ingest_bronze(
    spark: Any,
    source_paths: Mapping[str, str],
    catalog: str,
    schema: str,
    run_id: str,
) -> dict[str, int]:
    """Load each source as strings into an idempotent, run-scoped Bronze Delta table.

    The source files are read but never modified or deleted. Re-running the same
    run_id replaces only that run's rows in each existing table.
    """
    _validate_inputs(source_paths, catalog, schema, run_id)
    _LOGGER.info(
        "Starting Bronze ingestion run_id=%s catalog=%s schema=%s",
        run_id,
        catalog,
        schema,
    )
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")

    row_counts: dict[str, int] = {}
    for source_name, source_file in _SOURCE_FILES.items():
        _LOGGER.info("Reading Bronze source: %s", source_name)
        dataframe, contract = _read_source(spark, source_name, source_paths[source_name])
        dataframe = _add_metadata(dataframe, source_file, run_id, contract)
        _LOGGER.info("Validating Bronze source: %s", source_name)
        _validate_required_values(dataframe, contract)
        row_count = dataframe.count()
        _LOGGER.info(
            "Validated Bronze source=%s rows=%d",
            source_name,
            row_count,
        )
        _write_run(
            dataframe,
            catalog,
            schema,
            contract.table_name,
            run_id,
            spark,
        )
        row_counts[contract.table_name] = row_count
        _LOGGER.info(
            "Wrote Bronze table=%s.%s.%s rows=%d",
            catalog,
            schema,
            contract.table_name,
            row_count,
        )

    _LOGGER.info("Completed Bronze ingestion run_id=%s counts=%s", run_id, row_counts)
    return row_counts
