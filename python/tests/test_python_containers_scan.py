"""Guards for Python columns on the shared scan driver (#886)."""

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


def test_python_columns_share_the_sample_above_10000() -> None:
    pytest.importorskip("pyarrow")
    pd = pytest.importorskip("pandas")
    values = [str(i) for i in range(1, 9_901)] + [f"bad_{i}" for i in range(1_100)]
    outliers = [str(i % 10) for i in range(10_500)] + ["1000000"] * 500
    columns = {"v": values, "outliers": outliers}
    records = [{"v": v, "outliers": o} for v, o in zip(values, outliers, strict=True)]
    csv = "v,outliers\n" + "".join(f"{v},{o}\n" for v, o in zip(values, outliers, strict=True))
    reports = [
        dp.profile(csv.encode(), format="csv"),
        dp.profile(columns),
        dp.profile(records),
        dp.profile(pd.DataFrame(columns, dtype=object)),
    ]
    summaries = [report.to_dict() for report in reports]
    for summary in summaries:
        for field in (
            "source",
            "source_type",
            "source_format",
            "source_identity",
            "columns_declared",
            "execution",
            "csv_metadata",
        ):
            summary.pop(field, None)
    # The frame is read as Arrow; `object` is recorded and declares no value
    # type, so the column is typed as the others are (#1551).
    for column in summaries[-1]["columns"]:
        assert column.pop("native_type") == {"system": "pandas", "name": "object"}
    invalid, extreme = summaries[0]["columns"]
    assert invalid["data_type"] == "float"
    assert invalid["total_count"] == 11_000
    assert invalid["invalid_count"] == 1_100
    assert invalid["stats"]["is_approximate"] is True
    assert 0 < extreme["stats"]["outlier_count"] < 500
    for summary in summaries[1:]:
        assert summary == summaries[0]


def test_python_row_pass_invariants() -> None:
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


@pytest.mark.parametrize("cap", [0, 1, 2, 3])
def test_known_python_row_limits(cap: int) -> None:
    for source in ({"v": ["one", "two"]}, [{"v": "one"}, {"v": "two"}], [{}, {}]):
        direct = dp.profile(source, max_rows=cap)
        reports = [direct]
        if cap:
            reports.append(dp.profile(source, stop_condition=dp.StopCondition.max_rows(cap)))
        for report in reports:
            assert report.rows == min(cap, 2)
            assert report.source_exhausted == (cap >= 2)
            assert report.truncation_reason == (f"max_rows({cap})" if cap < 2 else None)
            assert report.columns_declared is isinstance(source, dict)
        with pytest.raises(ValueError, match="Cannot use both max_rows and stop_condition"):
            dp.profile(source, max_rows=cap, stop_condition=dp.StopCondition.max_rows(1))
