from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from ecommerce_sales.bronze.ingest import (
    _load_bronze_contract,
    _normalize_dataframe_columns,
    _validate_inputs,
)


class HeaderFrame:
    def __init__(self, columns: list[str]) -> None:
        self.columns = columns
        self.renamed_columns: tuple[str, ...] | None = None

    def toDF(self, *columns: str) -> HeaderFrame:
        self.renamed_columns = columns
        return self


def test_normalizes_source_headers_using_product_contract() -> None:
    contract = _load_bronze_contract("products")
    frame = HeaderFrame(
        [
            "Product ID",
            "Category",
            "Sub-Category",
            "Product Name",
            "State",
            "Price per product",
        ]
    )

    result = _normalize_dataframe_columns(contract, frame)

    assert result is frame
    assert frame.renamed_columns == contract.source_columns


def test_rejects_normalized_header_collisions() -> None:
    contract = _load_bronze_contract("customers")
    frame = HeaderFrame(["Customer ID", "Customer-Name", "Customer Name"])

    with pytest.raises(ValueError, match="duplicate normalized column names"):
        _normalize_dataframe_columns(contract, frame)


def test_rejects_missing_or_unexpected_source_columns() -> None:
    contract = _load_bronze_contract("order_lines")
    frame = HeaderFrame(["Row ID", "Order ID", "Unexpected"])

    with pytest.raises(ValueError, match="schema mismatch"):
        _normalize_dataframe_columns(contract, frame)


def test_rejects_unsafe_run_id_before_starting_ingestion() -> None:
    source_paths = {
        "customers": "Customer.xlsx",
        "products": "Products.csv",
        "order_lines": "Orders.json",
    }

    with pytest.raises(ValueError, match="run_id"):
        _validate_inputs(source_paths, "catalog", "bronze", "run/1")


def test_bronze_contracts_are_runtime_schema_source() -> None:
    root = Path(__file__).resolve().parents[2]
    contract_dir = root / "src" / "ecommerce_sales" / "contracts" / "bronze"
    expected_tables = {
        "customers": "customers_raw",
        "products": "products_raw",
        "order_lines": "order_lines_raw",
    }

    for source_name, table_name in expected_tables.items():
        contract_path = contract_dir / f"{source_name}.yaml"
        document = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
        schema = document["schema"][0]
        properties = schema["properties"]
        source_columns = tuple(
            item["name"]
            for item in properties
            if "ingestion-metadata" not in item.get("tags", [])
        )
        required_source_columns = tuple(
            item["name"]
            for item in properties
            if "ingestion-metadata" not in item.get("tags", [])
            and item.get("required", False)
        )
        runtime_contract = _load_bronze_contract(source_name)

        assert document["apiVersion"] == "v3.2.0"
        assert document["kind"] == "DataContract"
        assert schema["name"] == table_name == runtime_contract.table_name
        assert source_columns == runtime_contract.source_columns
        assert required_source_columns == runtime_contract.required_source_columns
        assert {
            item["name"]
            for item in properties
            if "ingestion-metadata" in item.get("tags", [])
        } == set(runtime_contract.metadata_columns)
