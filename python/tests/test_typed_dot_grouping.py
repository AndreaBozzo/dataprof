"""Typed Python numbers stay out of dot_grouped_count on every route (#1634, #1629)."""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

import dataprof as dp
import pytest
from _provenance import without_native_type

np = pytest.importorskip("numpy")
pa = pytest.importorskip("pyarrow")
pd = pytest.importorskip("pandas")
pl = pytest.importorskip("polars")

_FLAT_PROVENANCE_KEYS = {
    "source",
    "source_type",
    "source_format",
    "source_library",
    "memory_bytes",
    "columns_declared",
}
_JSON_PROVENANCE_KEYS = {"id", "timestamp", "data_source"}
_EXECUTION_TIMING_KEYS = {"scan_time_ms", "throughput_rows_sec", "memory_peak_mb"}


def _strip_flat(report: dp.ProfileReport) -> dict[str, Any]:
    doc = {k: v for k, v in report.to_dict().items() if k not in _FLAT_PROVENANCE_KEYS}
    if isinstance(doc.get("execution"), dict):
        doc["execution"] = {
            k: v for k, v in doc["execution"].items() if k not in _EXECUTION_TIMING_KEYS
        }
    if "columns" in doc:
        doc["columns"] = without_native_type(doc["columns"])
    return doc


def _strip_json(report: dp.ProfileReport) -> dict[str, Any]:
    doc = {k: v for k, v in json.loads(report.to_json()).items() if k not in _JSON_PROVENANCE_KEYS}
    if isinstance(doc.get("execution"), dict):
        doc["execution"] = {
            k: v for k, v in doc["execution"].items() if k not in _EXECUTION_TIMING_KEYS
        }
    if "column_profiles" in doc:
        doc["column_profiles"] = without_native_type(doc["column_profiles"])
    return doc


def _sources_for_values(case: str, values: list[Any]) -> dict[str, Any]:
    sources: dict[str, Any] = {
        "dict": {"x": values},
        "records": [{"x": v} for v in values],
        "pandas": pd.DataFrame({"x": values}),
        "arrow": pa.table({"x": values}),
    }
    if case.startswith("decimal"):
        sources["polars"] = pl.DataFrame({"x": pl.Series(values, dtype=pl.Decimal(10, 3))})
    else:
        sources["polars"] = pl.DataFrame({"x": values})
    return sources


def test_typed_numbers_not_counted_and_strings_stay_counted_on_every_route() -> None:
    """Decimal, float, int, and NumPy floats skip dot_grouped_count; '1.100' stays counted."""
    cases: dict[str, tuple[list[Any], int, str]] = {
        "decimal_single": ([Decimal("1.100")], 0, "pass"),
        "decimal_multi": ([Decimal("1.100"), Decimal("27.977"), Decimal("519.779")], 0, "pass"),
        "float_single": ([27.977], 0, "pass"),
        "float_multi": ([27.977, 519.779, 1.205], 0, "pass"),
        "int": ([1, 2, 1000], 0, "pass"),
        "numpy_float64": ([np.float64(27.977), np.float64(519.779), np.float64(1.205)], 0, "pass"),
        "numpy_float32": ([np.float32(27.977), np.float32(519.779), np.float32(1.205)], 0, "pass"),
        "numpy_int64": ([np.int64(1), np.int64(2), np.int64(1000)], 0, "pass"),
        "string_single": (["1.100"], 1, "fail"),
        "string_multi": (["1.100", "27.977", "519.779"], 3, "fail"),
    }

    wrong: list[str] = []
    for case, (values, want_count, want_verdict) in cases.items():
        for route, source in _sources_for_values(case, values).items():
            report = dp.profile(source)
            got_count = report["x"].dot_grouped_count
            if got_count != want_count:
                wrong.append(f"({route}, {case}): dot_grouped_count {got_count} != {want_count}")
            verdict = report.check(forbid_findings=["ambiguous_dot_grouping"]).verdict
            if verdict != want_verdict:
                wrong.append(f"({route}, {case}): verdict {verdict!r} != {want_verdict!r}")
            has_finding = any(
                f.code == "ambiguous_dot_grouping" for f in report.findings().findings
            )
            if has_finding != (want_verdict == "fail"):
                wrong.append(
                    f"({route}, {case}): ambiguous_dot_grouping finding={has_finding}, "
                    f"expected {want_verdict == 'fail'}"
                )

    assert not wrong, "\n".join(wrong)


def _without_exact(doc: dict[str, Any]) -> dict[str, Any]:
    """Strip declared-decimal ``stats.exact`` when comparing untyped dict/record routes to Arrow."""
    cleaned = json.loads(json.dumps(doc))
    for col in cleaned.get("columns", []):
        if isinstance(col.get("stats"), dict):
            col["stats"].pop("exact", None)
    for col in cleaned.get("column_profiles", []):
        numeric = (
            col.get("stats", {}).get("Numeric") if isinstance(col.get("stats"), dict) else None
        )
        if isinstance(numeric, dict):
            numeric.pop("exact", None)
    return cleaned


def test_typed_numbers_match_arrow_serialized_report() -> None:
    """Dict, records, pandas, polars, and Arrow agree on serialized metrics for typed numbers."""
    parity_cases: dict[str, list[Any]] = {
        "decimal_single": [Decimal("1.100")],
        "decimal_multi": [Decimal("1.100"), Decimal("27.977"), Decimal("519.779")],
        "float_multi": [27.977, 519.779, 1.205],
        "int": [1, 2, 1000],
        "numpy_float64": [np.float64(27.977), np.float64(519.779), np.float64(1.205)],
        "string_single": ["1.100"],
    }

    wrong: list[str] = []
    for case, values in parity_cases.items():
        sources = _sources_for_values(case, values)
        ref = dp.profile(sources["arrow"])
        want_flat = _strip_flat(ref)
        want_json = _strip_json(ref)
        for route, source in sources.items():
            report = dp.profile(source)
            got_flat = _strip_flat(report)
            got_json = _strip_json(report)
            # Arrow/pandas/polars declare decimal128 and populate stats.exact;
            # dicts/records declare no column type, so compare without exact there.
            if case.startswith("decimal") and route in ("dict", "records"):
                if _without_exact(got_flat) != _without_exact(want_flat):
                    wrong.append(f"({route}, {case}): to_dict() differs from arrow")
                if _without_exact(got_json) != _without_exact(want_json):
                    wrong.append(f"({route}, {case}): to_json() differs from arrow")
            else:
                if got_flat != want_flat:
                    wrong.append(f"({route}, {case}): to_dict() differs from arrow")
                if got_json != want_json:
                    wrong.append(f"({route}, {case}): to_json() differs from arrow")
        if case.startswith("decimal"):
            dict_flat = _strip_flat(dp.profile(sources["dict"]))
            rec_flat = _strip_flat(dp.profile(sources["records"]))
            if dict_flat != rec_flat:
                wrong.append(f"(dict vs records, {case}): to_dict() differs")

    assert not wrong, "\n".join(wrong)


def test_mixed_typed_number_and_literal_string_counts_only_strings() -> None:
    """In mixed columns, typed numbers are skipped while literal dot-grouped strings count."""
    mixed_cases = {
        "decimal_and_string": [Decimal("1.100"), "1.100"],
        "float_and_string": [27.977, "27.977"],
        "numpy_float_and_string": [np.float64(27.977), "27.977"],
    }

    wrong: list[str] = []
    for case, values in mixed_cases.items():
        routes = {
            "dict": {"x": values},
            "records": [{"x": v} for v in values],
            "pandas_object": pd.DataFrame({"x": pd.Series(values, dtype=object)}),
        }
        for route, source in routes.items():
            report = dp.profile(source)
            if report["x"].dot_grouped_count != 1:
                wrong.append(
                    f"({route}, {case}): dot_grouped_count {report['x'].dot_grouped_count} != 1"
                )

    # A mostly-Decimal column with one non-numeric sentinel profiles as float
    # with invalid_count=1 and must not raise ambiguous_dot_grouping.
    mostly_decimal = [Decimal("1.100"), Decimal("27.977"), Decimal("519.779"), "bad"]
    for route, source in (
        ("dict", {"x": mostly_decimal}),
        ("records", [{"x": v} for v in mostly_decimal]),
        ("pandas_object", pd.DataFrame({"x": pd.Series(mostly_decimal, dtype=object)})),
    ):
        report = dp.profile(source)
        if report["x"].dot_grouped_count != 0:
            wrong.append(
                f"({route}, mostly_decimal): dot_grouped_count {report['x'].dot_grouped_count} != 0"
            )
        verdict = report.check(forbid_findings=["ambiguous_dot_grouping"]).verdict
        if verdict != "pass":
            wrong.append(f"({route}, mostly_decimal): verdict {verdict!r} != 'pass'")

    assert not wrong, "\n".join(wrong)


def test_numeric_null_values_still_match_typed_python_numbers() -> None:
    """Marking typed numbers does not break numeric null_values matching."""
    wrong: list[str] = []
    for label, source, null_values, want_nulls in (
        ("decimal_numeric_null", {"x": [Decimal("1.100"), Decimal("2.200")]}, ["1.1"], 1),
        ("float_numeric_null", {"x": [27.977, 519.779]}, ["27.977"], 1),
        ("float_text_null", {"x": [27.977, 519.779]}, ["NA"], 0),
        (
            "pandas_mixed_numeric_null",
            pd.DataFrame({"x": pd.Series([Decimal("1.100"), "note"], dtype=object)}),
            ["1.1"],
            1,
        ),
    ):
        report = dp.profile(source, null_values=null_values)
        col = report["x"]
        got = (col.null_count, col.dot_grouped_count)
        if got != (want_nulls, 0):
            wrong.append(f"{label}: (null_count, dot_grouped_count)={got} != ({want_nulls}, 0)")

    assert not wrong, "\n".join(wrong)


def test_json_numbers_skip_dot_grouped_count_while_json_strings_keep_it() -> None:
    """JSON numbers carry typed CellKind and skip dot_grouped_count; JSON strings stay counted."""
    num_report = dp.profile(b'[{"x": 27.977}, {"x": 519.779}]', format="json")
    str_report = dp.profile(b'[{"x": "27.977"}, {"x": "519.779"}]', format="json")
    assert num_report["x"].dot_grouped_count == 0
    assert num_report.check(forbid_findings=["ambiguous_dot_grouping"]).verdict == "pass"
    assert str_report["x"].dot_grouped_count == 2
    assert str_report.check(forbid_findings=["ambiguous_dot_grouping"]).verdict == "fail"
