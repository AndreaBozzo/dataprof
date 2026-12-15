"""Guards for Python materialized columns on ColumnState (#886 step 1f)."""

from __future__ import annotations

import dataprof as dp
import pytest


def test_containers_mixed_nested_declared_empty_and_empty_records() -> None:
    # An identifier hint on a fully nested column is refused.
    with pytest.raises(ValueError, match="pure_nested"):
        dp.profile(
            {"pure_nested": [{"a": 1}, None, [2, 3]]},
            identifier_columns=["pure_nested"],
        )

    # Fully nested column has counts only; mixed container + scalar stays text
    # and withholds its fingerprint; plain scalar keeps fingerprint and stats;
    # identifier hint coerces numeric values to identifier with text lengths.
    report = dp.profile(
        {
            "pure_nested": [{"a": 1}, None, [2, 3]],
            "mixed": [{"a": 1}, "plain", None],
            "plain": ["10", "20", None],
            "code": ["100", "2000", None],
        },
        identifier_columns=["code"],
    )
    cols = {col["name"]: col for col in report.to_dict()["columns"]}

    nested = cols["pure_nested"]
    assert nested["data_type"] == "nested"
    assert nested["total_count"] == 3
    assert nested["null_count"] == 1
    assert nested.get("unique_count") is None
    assert nested.get("fingerprint") is None
    assert nested.get("stats") is None

    mixed = cols["mixed"]
    assert mixed["data_type"] == "string"
    assert mixed["total_count"] == 3
    assert mixed["null_count"] == 1
    assert mixed["unique_count"] == 2
    assert mixed.get("fingerprint") is None

    plain = cols["plain"]
    assert plain["data_type"] == "integer"
    assert plain["total_count"] == 3
    assert plain["null_count"] == 1
    assert plain["unique_count"] == 2
    assert plain.get("fingerprint") is not None
    assert plain["stats"]["mean"] == 15.0

    code = cols["code"]
    assert code["data_type"] == "identifier"
    assert code["stats"]["min_length"] == 3
    assert code["stats"]["max_length"] == 4

    # Declared empty columns stay with zero counts.
    empty_cols = dp.profile({"a": [], "b": []}).to_dict()
    assert [col["name"] for col in empty_cols["columns"]] == ["a", "b"]
    for col in empty_cols["columns"]:
        assert col["total_count"] == 0
        assert col["null_count"] == 0
        assert col["unique_count"] == 0

    # Fieldless records preserve row count with zero columns.
    empty_records = dp.profile([{}, {}, {}]).to_dict()
    assert empty_records["columns"] == []
    assert empty_records["execution"]["rows_processed"] == 3


def test_python_materialized_past_10000_values_and_row_pass_invariants() -> None:
    # Materialized columns keep every present value and sample parsed numbers at
    # 10,000: 9,900 valid integers + 1,100 invalid tokens stay exact on median,
    # whereas streaming would drop valid values from the reservoir.
    values: list[str] = [str(i) for i in range(1, 9_901)] + [f"bad_{i}" for i in range(1_100)]
    report = dp.profile({"v": values}).to_dict()
    col = report["columns"][0]
    assert col["data_type"] == "float"
    assert col["total_count"] == 11_000
    assert col["invalid_count"] == 1_100
    assert col["stats"]["median"] == 4_950.5
    assert col["stats"].get("is_approximate") is not True

    # Above 10,000 parsed numbers, outliers are still counted over all parsed values.
    outlier_values: list[str] = [str(i % 10) for i in range(10_500)] + ["1000000"] * 500
    outlier_col = dp.profile({"v": outlier_values}).to_dict()["columns"][0]
    assert outlier_col["stats"]["is_approximate"] is True
    assert outlier_col["stats"]["outlier_count"] == 500

    # Row pass invariants (duplicates, completeness, composite keys, temporal pairs,
    # and date stats with quality-only pack) remain intact on Python columns.
    row_report = dp.profile(
        [
            {"k": "a", "amount": 10, "start": "2024-01-05", "end": "2024-01-01"},
            {"k": "a", "amount": 10, "start": "2024-01-05", "end": "2024-01-01"},
            {"k": "b", "amount": -5, "start": "2024-02-01", "end": "2024-02-10"},
        ],
        metrics=["schema", "quality"],
        unique_keys=[["k"]],
        temporal_pairs=[("start", "end")],
        positive_columns=["amount"],
        reference_date="2025-01-01",
    ).to_dict()
    assert row_report["columns"][2].get("stats") is None
    assert row_report["quality"] is not None
    assert row_report["quality"]["uniqueness"]["duplicate_rows"] == 1
    assert row_report["quality"]["timeliness"]["temporal_violations"] == 2
    assert row_report["quality"]["timeliness"]["date_values_checked"] == 6
