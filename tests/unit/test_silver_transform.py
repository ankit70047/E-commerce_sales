from __future__ import annotations

import pytest

from ecommerce_sales.silver.transform import (
    _required_columns,
    _require_columns,
    _validate_target,
)


@pytest.mark.parametrize(
    ("entity", "expected"),
    [
        ("customers", {"customer_id", "customer_name", "country"}),
        (
            "products",
            {
                "product_id",
                "category",
                "sub_category",
                "product_name",
                "price_per_product",
            },
        ),
        (
            "order_lines",
            {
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
            },
        ),
    ],
)
def test_silver_contract_defines_required_fields(
    entity: str,
    expected: set[str],
) -> None:
    assert _required_columns(entity) == expected


def test_rejects_unsafe_catalog_schema_or_run_id() -> None:
    with pytest.raises(ValueError, match="catalog"):
        _validate_target("sales-prod; DROP SCHEMA", "silver", "run-1")
    with pytest.raises(ValueError, match="schema"):
        _validate_target("sales", "silver.schema", "run-1")
    with pytest.raises(ValueError, match="run_id"):
        _validate_target("sales", "silver", "run/1")


def test_rejects_missing_or_unexpected_bronze_columns() -> None:
    class Frame:
        columns = ["customer_id", "unexpected_column"]

    with pytest.raises(ValueError, match="schema mismatch"):
        _require_columns(Frame(), "customers")


def test_rejects_duplicate_bronze_column_names() -> None:
    class Frame:
        columns = [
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
            "_source_file",
            "_ingested_at",
            "_run_id",
            "customer_id",
        ]

    with pytest.raises(ValueError, match="duplicate columns"):
        _require_columns(Frame(), "customers")
