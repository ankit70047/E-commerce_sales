from __future__ import annotations

from pathlib import Path

import pytest

import ecommerce_sales.main as main_module
from ecommerce_sales.gold.aggregate import (
    _aggregate_queries,
    _validate_target,
)
from ecommerce_sales.main import _parse_args


def test_gold_requires_safe_target_identifiers_and_run_id() -> None:
    with pytest.raises(ValueError, match="catalog"):
        _validate_target("sales; DROP SCHEMA", "silver", "gold", "run-1")
    with pytest.raises(ValueError, match="run_id"):
        _validate_target("sales", "silver", "gold", "run/1")


def test_gold_provides_four_run_scoped_sql_aggregates() -> None:
    queries = _aggregate_queries(
        catalog="sales",
        gold_schema="gold",
        run_id="run-1",
    )

    assert set(queries) == {
        "profit_by_year",
        "profit_by_year_category",
        "profit_by_customer",
        "profit_by_customer_year",
    }
    assert all(
        "FROM `sales`.`gold`.gold_sales_master" in query
        and "_run_id = 'run-1'" in query
        for query in queries.values()
    )


def test_gold_cli_accepts_schema_and_run_parameters() -> None:
    args = _parse_args(
        [
            "--stage",
            "gold",
            "--catalog",
            "sales",
            "--silver-schema",
            "silver",
            "--gold-schema",
            "gold",
            "--run-id",
            "run-1",
        ]
    )

    assert args.gold_schema == "gold"
    assert args.run_id == "run-1"


def test_main_finds_source_root_when_not_running_as_a_script(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_root = tmp_path / "src"
    (source_root / "ecommerce_sales").mkdir(parents=True)
    notebook_directory = tmp_path / "notebooks"
    notebook_directory.mkdir()
    monkeypatch.chdir(notebook_directory)
    monkeypatch.delitem(main_module.__dict__, "__file__", raising=False)

    assert main_module._find_source_root() == source_root
