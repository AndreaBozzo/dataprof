"""Numbers written as one dot group, such as ``27.977`` (#433).

Where a dot groups thousands, ``27.977`` is twenty-seven thousand; dataprof
reads it as a decimal. ``dot_grouped_count`` counts these values, and the
``ambiguous_dot_grouping`` finding names a float column whose every number has
that form. ``tests/it/dot_grouping.rs`` is the Rust twin.
"""

from __future__ import annotations

import importlib.util

import dataprof as dp
import pytest
from _profile_routes import NAME, _routes

#: Values, ``dot_grouped_count``, and whether the finding names the column.
CASES = {
    "single": (["27.977", "519.779", "1.205", "3.400", "12.990", "8.001"], 6, True),
    "with_groups": (["27.977", "47.385.107", "519.779", "1.205", "3.400", "12.990"], 5, True),
    "other_places": (["1.5", "27.977", "12.25", "3.400", "8.001", "2.002"], 4, False),
    "leading_zero": (["0.500", "1.500", "2.250", "3.400", "8.001", "2.002"], 5, False),
    "small_integer": (["850", "27.977", "519.779", "3.400", "8.001", "2.002"], 5, False),
}


#: Routes whose source declares the column as text.
DECLARED_TEXT_ROUTES = {
    "parquet",
    "arrow",
    "arrow_stream",
    "pandas",
    "polars",
    "narwhals",
    "duckdb",
}


def _named(report: dp.ProfileReport) -> bool:
    return any(f.code == "ambiguous_dot_grouping" for f in report.findings().findings)


def test_every_route_counts_and_names_the_same_columns(tmp_path):
    wrong = []
    for route, profile in _routes(tmp_path).items():
        for label, (values, count, reported) in CASES.items():
            report = profile(label, values)
            column = report.to_dict()["columns"][0]
            if column.get("dot_grouped_count") != count:
                wrong.append(f"{route} {label}: count {column.get('dot_grouped_count')}")
            # A route that declares the column text keeps one with a value
            # that is no number as text (#1551), and the rule reads floats.
            declared = route in DECLARED_TEXT_ROUTES
            if column["data_type"] != "float" and (label != "with_groups" or not declared):
                wrong.append(f"{route} {label}: typed {column['data_type']}")
            reported = reported and column["data_type"] == "float"
            restored = dp.ProfileReport.from_dict(report.to_dict())
            for kind, version in (("native", report), ("from_dict", restored)):
                if _named(version) != reported:
                    wrong.append(f"{route} {label} {kind}: finding {not reported}")
    assert not wrong, "\n".join(wrong)


@pytest.mark.skipif(importlib.util.find_spec("pyarrow") is None, reason="pyarrow")
def test_a_declared_numeric_type_is_not_read():
    import pyarrow as pa

    sources = {"arrow_double": pa.table({NAME: pa.array([27.977, 519.779, 1.205])})}
    if importlib.util.find_spec("pandas") is not None:
        import pandas as pd

        sources["pandas_float64"] = pd.DataFrame({NAME: [27.977, 519.779, 1.205]})
        # Converted to an Arrow double: read as floats, though pandas names no type.
        sources["pandas_object_floats"] = pd.DataFrame(
            {NAME: pd.Series([27.977, 519.779, 1.205], dtype="object")}
        )
    wrong = []
    for label, source in sources.items():
        report = dp.profile(source)
        column = report.to_dict()["columns"][0]
        if (column["data_type"], column.get("dot_grouped_count"), _named(report)) != (
            "float",
            0,
            False,
        ):
            wrong.append(f"{label}: {column.get('dot_grouped_count')} {_named(report)}")
    assert not wrong, "\n".join(wrong)


@pytest.mark.parametrize("dtype", ["object", "category"])
def test_a_pandas_dtype_that_names_no_type_is_read(dtype):
    """A pandas ``object`` or ``category`` column of text keeps its count."""
    pd = pytest.importorskip("pandas")
    values, count, named = CASES["single"]
    report = dp.profile(pd.DataFrame({NAME: pd.Series(values, dtype=dtype)}))
    column = report.to_dict()["columns"][0]
    assert (column["data_type"], column["dot_grouped_count"], _named(report)) == (
        "float",
        count,
        named,
    )


def test_a_summary_without_the_count_is_unrecorded():
    summary = dp.profile({NAME: CASES["single"][0]}).to_dict()
    del summary["columns"][0]["dot_grouped_count"]
    findings = dp.ProfileReport.from_dict(summary).findings()
    assert not any(f.code == "ambiguous_dot_grouping" for f in findings.findings)
    reasons = [
        rule["reason"]
        for rule in findings.not_evaluated
        if rule["code"] == "ambiguous_dot_grouping"
    ]
    assert reasons == ["unrecorded"], findings.not_evaluated


def test_flags_and_gate():
    report = dp.profile({NAME: CASES["single"][0]})
    assert "every number is written like 27.977" in report.to_llm_context()
    check = report.check(forbid_findings=["ambiguous_dot_grouping"]).checks[0]
    assert check.status == "failed"
