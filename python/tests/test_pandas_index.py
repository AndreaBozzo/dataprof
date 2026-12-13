"""A pandas DataFrame profiles df.columns only; its index is never a column (#1472).

Rule: dataprof never includes a DataFrame's index (RangeIndex, unnamed Index,
named Index, or MultiIndex) as profiled columns on any route. Callers that want
index levels profiled as data call ``df.reset_index()`` first.
"""

from __future__ import annotations

from typing import Any

import dataprof as dp
import pytest
from dataprof import interop
from dataprof._inputs import _pandas_native_types, _pandas_to_pyarrow_table

pd = pytest.importorskip("pandas", reason="pandas is required for pandas index tests")
pa = pytest.importorskip("pyarrow", reason="pyarrow is required for pandas index tests")


class _UserDataFrame(pd.DataFrame):
    """A pandas DataFrame subclass defined outside ``pandas.*``."""

    @property
    def _constructor(self):
        return _UserDataFrame


def test_issue_1472_filtered_frame_and_range_vs_index_pair() -> None:
    g = pd.DataFrame({"amount": [12, 13, 12, 12]})
    filtered = g[g.amount == 12]

    range_df = pd.DataFrame({"amount": [12, 12]}, index=pd.RangeIndex(90, 92))
    index_df = pd.DataFrame({"amount": [12, 12]}, index=pd.Index([90, 91]))
    assert range_df.equals(index_df)

    filtered_report = dp.profile(filtered)
    range_report = dp.profile(range_df)
    index_report = dp.profile(index_df)

    wrong: list[str] = []
    if list(filtered_report) != ["amount"]:
        wrong.append(f"filtered columns: {list(filtered_report)} != ['amount']")
    if filtered_report.columns != 1 or filtered_report.rows != 3:
        wrong.append(f"filtered shape: ({filtered_report.rows}, {filtered_report.columns})")
    if filtered_report.check(max_duplicate_rows=0).verdict != "fail":
        wrong.append(
            f"filtered verdict: {filtered_report.check(max_duplicate_rows=0).verdict} != 'fail'"
        )

    for label, report in (("RangeIndex", range_report), ("Index", index_report)):
        if list(report) != ["amount"]:
            wrong.append(f"{label} columns: {list(report)} != ['amount']")
        if report.columns != 1 or report.rows != 2:
            wrong.append(f"{label} shape: ({report.rows}, {report.columns})")
        verdict = report.check(max_duplicate_rows=0).verdict
        if verdict != "fail":
            wrong.append(f"{label} verdict: {verdict} != 'fail'")

    if range_report.to_dict()["columns"] != index_report.to_dict()["columns"]:
        wrong.append("RangeIndex and Index column profiles differ")
    if range_report.quality_score != index_report.quality_score:
        wrong.append(
            f"quality_score differs: {range_report.quality_score} != {index_report.quality_score}"
        )

    assert not wrong, "\n".join(wrong)


def test_named_and_multilevel_indexes_are_excluded_unless_reset_index() -> None:
    baseline = dp.profile(pd.DataFrame({"amount": [12, 12]}, index=pd.RangeIndex(90, 92)))
    cases = {
        "named_index": pd.DataFrame(
            {"amount": [12, 12]},
            index=pd.Index([90, 91], name="row_id"),
        ),
        "colliding_index_name": pd.DataFrame(
            {"amount": [12, 12]},
            index=pd.Index([90, 91], name="amount"),
        ),
        "named_multiindex": pd.DataFrame(
            {"amount": [12, 12]},
            index=pd.MultiIndex.from_tuples([("a", 1), ("b", 2)], names=["k1", "k2"]),
        ),
        "unnamed_multiindex": pd.DataFrame(
            {"amount": [12, 12]},
            index=pd.MultiIndex.from_tuples([("a", 1), ("b", 2)]),
        ),
        "mixed_type_index": pd.DataFrame(
            {"amount": [12, 12]},
            index=pd.Index([1, "x"]),
        ),
    }

    wrong: list[str] = []
    for label, df in cases.items():
        report = dp.profile(df)
        if list(report) != ["amount"]:
            wrong.append(f"{label}: columns {list(report)} != ['amount']")
        verdict = report.check(max_duplicate_rows=0).verdict
        if verdict != "fail":
            wrong.append(f"{label}: verdict {verdict} != 'fail'")
        if report.to_dict()["columns"] != baseline.to_dict()["columns"]:
            wrong.append(f"{label}: column profile differs from RangeIndex baseline")

    reset_named = dp.profile(cases["named_index"].reset_index())
    if list(reset_named) != ["row_id", "amount"]:
        wrong.append(f"named_index.reset_index(): columns {list(reset_named)}")
    if reset_named.check(max_duplicate_rows=0).verdict != "pass":
        wrong.append("named_index.reset_index() should pass max_duplicate_rows=0")

    reset_mi = dp.profile(cases["named_multiindex"].reset_index())
    if list(reset_mi) != ["k1", "k2", "amount"]:
        wrong.append(f"named_multiindex.reset_index(): columns {list(reset_mi)}")
    if reset_mi.check(max_duplicate_rows=0).verdict != "pass":
        wrong.append("named_multiindex.reset_index() should pass max_duplicate_rows=0")

    assert not wrong, "\n".join(wrong)


def _index_cases() -> dict[str, tuple[Any, list[str]]]:
    base = pd.DataFrame({"amount": [12, 13, 12, 12]})
    return {
        "filtered": (base[base.amount == 12], ["amount"]),
        "range_index": (
            pd.DataFrame({"amount": [12, 12]}, index=pd.RangeIndex(90, 92)),
            ["amount"],
        ),
        "unnamed_index": (
            pd.DataFrame({"amount": [12, 12]}, index=pd.Index([90, 91])),
            ["amount"],
        ),
        "named_index": (
            pd.DataFrame({"amount": [12, 12]}, index=pd.Index([90, 91], name="row_id")),
            ["amount"],
        ),
        "named_multiindex": (
            pd.DataFrame(
                {"amount": [12, 12]},
                index=pd.MultiIndex.from_tuples([("a", 1), ("b", 2)], names=["k1", "k2"]),
            ),
            ["amount"],
        ),
        "unnamed_multiindex": (
            pd.DataFrame(
                {"amount": [12, 12]},
                index=pd.MultiIndex.from_tuples([("a", 1), ("b", 2)]),
            ),
            ["amount"],
        ),
        "mixed_object_fallback": (
            pd.DataFrame(
                {
                    "mixed": pd.Series(
                        [12, "x", 12],
                        index=pd.Index([90, 91, 92], name="row_id"),
                        dtype=object,
                    )
                },
            ),
            ["mixed"],
        ),
        "mixed_categorical_fallback": (
            pd.DataFrame(
                {"cat": pd.Categorical([12, "x", 12])},
                index=pd.MultiIndex.from_tuples([("a", 1), ("b", 2), ("c", 3)], names=["k1", "k2"]),
            ),
            ["cat"],
        ),
        "chunked_arrow_backed": (
            pd.DataFrame(
                {
                    "amount": pd.Series(
                        pd.arrays.ArrowExtensionArray(pa.chunked_array([[12], [12]])),
                        index=pd.Index([90, 91], name="row_id"),
                    )
                },
            ),
            ["amount"],
        ),
        "tuple_columns_fallback": (
            pd.DataFrame(
                {
                    ("metrics", "score"): pd.Series(
                        [12, "x", 12],
                        index=pd.Index([90, 91, 92], name="row_id"),
                        dtype=object,
                    ),
                    ("metrics", "count"): pd.Series(
                        [1, 2, 1],
                        index=pd.Index([90, 91, 92], name="row_id"),
                    ),
                },
            ),
            ["('metrics', 'score')", "('metrics', 'count')"],
        ),
    }


def _routes() -> dict[str, Any]:
    return {
        "profile": lambda df: dp.profile(df),
        "Profiler.profile": lambda df: dp.Profiler().profile(df),
        "interop.profile_dataframe": lambda df: dp.ProfileReport(interop.profile_dataframe(df)),
        "profile(subclass)": lambda df: dp.profile(_UserDataFrame(df)),
        "interop.profile_dataframe(subclass)": lambda df: dp.ProfileReport(
            interop.profile_dataframe(_UserDataFrame(df))
        ),
    }


def test_every_pandas_route_excludes_index() -> None:
    wrong: list[str] = []
    for route_name, run in _routes().items():
        for case_name, (df, expected_columns) in _index_cases().items():
            report = run(df)
            if list(report) != expected_columns:
                wrong.append(
                    f"({route_name}, {case_name}): columns {list(report)} != {expected_columns}"
                )
            if report.columns != len(expected_columns):
                wrong.append(
                    f"({route_name}, {case_name}): count {report.columns} != "
                    f"{len(expected_columns)}"
                )
            if report.source_type != "dataframe":
                wrong.append(
                    f"({route_name}, {case_name}): source_type {report.source_type!r} != "
                    "'dataframe'"
                )
            verdict = report.check(max_duplicate_rows=0).verdict
            if verdict != "fail":
                wrong.append(f"({route_name}, {case_name}): verdict {verdict!r} != 'fail'")
            for i, col_name in enumerate(expected_columns):
                if col_name not in report:
                    continue
                expected_native = {"system": "pandas", "name": str(df.dtypes.iloc[i])}
                if report[col_name].native_type != expected_native:
                    wrong.append(
                        f"({route_name}, {case_name}): native_type[{col_name}] = "
                        f"{report[col_name].native_type!r} != {expected_native!r}"
                    )
                if report[col_name].null_count != 0:
                    wrong.append(
                        f"({route_name}, {case_name}): unexpected nulls in {col_name}: "
                        f"{report[col_name].null_count}"
                    )

    assert not wrong, "\n".join(wrong)


def test_duplicate_column_labels_still_rejected_with_non_range_index() -> None:
    frames = {
        "unnamed_index": pd.DataFrame(
            [[1, 2], [1, 2]], columns=["a", "a"], index=pd.Index([90, 91])
        ),
        "named_index": pd.DataFrame(
            [[1, 2], [1, 2]],
            columns=["a", "a"],
            index=pd.Index([90, 91], name="row_id"),
        ),
        "mixed_object": pd.DataFrame(
            [[1, "x"], ["x", 1]],
            columns=["a", "a"],
            index=pd.Index([90, 91], name="row_id"),
            dtype=object,
        ),
    }

    wrong: list[str] = []
    for route_name, run in _routes().items():
        for case_name, df in frames.items():
            try:
                run(df)
            except ValueError as exc:
                if "Duplicate column names found" not in str(exc):
                    wrong.append(f"({route_name}, {case_name}): unexpected ValueError: {exc}")
            except Exception as exc:
                wrong.append(
                    f"({route_name}, {case_name}): expected ValueError, got "
                    f"{type(exc).__name__}: {exc}"
                )
            else:
                wrong.append(f"({route_name}, {case_name}): did not raise on duplicate columns")

    assert not wrong, "\n".join(wrong)


def test_pandas_subclass_and_series_never_leak_index_via_arrow_stream() -> None:
    df = pd.DataFrame({"amount": [12, 12]}, index=pd.Index([90, 91], name="row_id"))
    sub = _UserDataFrame(df)
    series = pd.Series([12, 12], name="amount", index=pd.Index([90, 91], name="row_id"))

    wrong: list[str] = []
    # interop.profile_arrow refuses DataFrames (including subclasses) instead of
    # falling back to pandas 3's __arrow_c_stream__, which carries the index.
    for label, source in (("DataFrame", df), ("subclass", sub)):
        try:
            interop.profile_arrow(source)
        except TypeError:
            pass
        except Exception as exc:
            wrong.append(f"profile_arrow({label}): expected TypeError, got {type(exc).__name__}")
        else:
            wrong.append(f"profile_arrow({label}): unexpectedly accepted DataFrame")

    # Series is not accepted as a tabular source on any entry point.
    if hasattr(pd.Series, "__arrow_c_stream__"):
        for label, call in (
            ("profile(Series)", lambda: dp.profile(series)),
            ("profile_dataframe(Series)", lambda: interop.profile_dataframe(series)),
            ("profile_arrow(Series)", lambda: interop.profile_arrow(series)),
        ):
            try:
                call()
            except TypeError:
                pass
            except Exception as exc:
                wrong.append(f"{label}: expected TypeError, got {type(exc).__name__}: {exc}")
            else:
                wrong.append(f"{label}: unexpectedly accepted Series")

    assert not wrong, "\n".join(wrong)


def test_pandas_native_types_never_fabricates_index_dtypes() -> None:
    frames = {
        "named_index": pd.DataFrame(
            {"amount": [12, 12]},
            index=pd.Index([90, 91], name="row_id"),
        ),
        "multiindex": pd.DataFrame(
            {"amount": [12, 12], "label": ["a", "b"]},
            index=pd.MultiIndex.from_tuples([("x", 1), ("y", 2)], names=["k1", "k2"]),
        ),
    }

    wrong: list[str] = []
    for label, df in frames.items():
        stripped = _pandas_to_pyarrow_table(df, pa)
        expected = [str(dtype) for dtype in df.dtypes]
        got_stripped = _pandas_native_types(df, stripped)
        if got_stripped != expected:
            wrong.append(f"{label} stripped: {got_stripped} != {expected}")

        # A table that still carries extra index columns does not match df.columns
        # and must record no native_type rather than appending index level dtypes.
        with_index = pa.Table.from_pandas(df, preserve_index=True)
        assert with_index.num_columns == len(df.columns) + df.index.nlevels
        got_unstripped = _pandas_native_types(df, with_index)
        if got_unstripped != [None] * with_index.num_columns:
            wrong.append(
                f"{label} unstripped: {got_unstripped} != {[None] * with_index.num_columns}"
            )

    assert not wrong, "\n".join(wrong)


def test_fallback_container_markers_align_without_index() -> None:
    idx = pd.MultiIndex.from_tuples([("a", 1), ("b", 2), ("c", 3)], names=["k1", "k2"])
    df = pd.DataFrame(
        {
            "native": [1, 1, 2],
            "payload": pd.Series([{"x": 1}, {"x": 1}, "plain"], index=idx, dtype=object),
        },
        index=idx,
    )
    table, markers, _ = _pandas_to_pyarrow_table(df, pa, container_markers=True)
    assert table.column_names == ["native", "payload"]
    assert markers == {1: [True, True, False]}

    report = dp.profile(df)
    assert list(report) == ["native", "payload"]
    assert report["payload"].null_count == 0
    assert report.check(max_duplicate_rows=0).verdict == "fail"


def test_a_frame_without_columns_keeps_its_rows() -> None:
    cases = {
        "unnamed_index": pd.DataFrame(index=pd.Index([10, 20, 30])),
        "range_index": pd.DataFrame(index=pd.RangeIndex(3)),
        "columns_dropped": pd.DataFrame({"a": [1, 2, 3]}).drop(columns="a"),
        "multi_index": pd.DataFrame(index=pd.MultiIndex.from_arrays([[1, 2, 3], ["x", "y", "z"]])),
    }
    wrong: list[str] = []
    for route_name, run in _routes().items():
        for case_name, df in cases.items():
            report = run(df)
            if (report.rows, report.columns) != (3, 0):
                wrong.append(
                    f"({route_name}, {case_name}): rows/columns "
                    f"{(report.rows, report.columns)} != (3, 0)"
                )
    assert not wrong, "\n".join(wrong)
