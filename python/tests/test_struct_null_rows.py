"""Null rows of a top-level Arrow struct array are null in every column (#1474).

Guards the PyCapsule array import, the Arrow C Stream import (used by
``pa.chunked_array`` and custom stream producers), ``pa.RecordBatch.from_struct_array``,
and Polars struct Series for parity on null_count, min, and gate verdicts.
"""

from __future__ import annotations

import dataprof as dp
import pytest

pa = pytest.importorskip("pyarrow", reason="pyarrow is required for struct null row tests")


class ArrayCapsuleProducer:
    """Minimal __arrow_c_array__ producer wrapping a pyarrow StructArray."""

    def __init__(self, array: pa.StructArray) -> None:
        self._array = array

    def __arrow_c_array__(self, requested_schema=None):
        return self._array.__arrow_c_array__(requested_schema)


class StreamCapsuleProducer:
    """Minimal __arrow_c_stream__ producer wrapping a pyarrow ChunkedArray of structs."""

    def __init__(self, chunked: pa.ChunkedArray) -> None:
        self._chunked = chunked

    def __arrow_c_stream__(self, requested_schema=None):
        return self._chunked.__arrow_c_stream__(requested_schema)


def _polars():
    try:
        import polars as pl
    except ImportError:
        return None
    return pl


def _route_sources(st: pa.StructArray, *, include_polars: bool = True) -> dict[str, object]:
    """Every route from issue #1474 for the same logical struct array."""
    sources: dict[str, object] = {
        "pa.array": st,
        "RecordBatch.from_struct_array": pa.RecordBatch.from_struct_array(st),
        "pa.chunked_array": pa.chunked_array([st]),
        "custom_array_capsule": ArrayCapsuleProducer(st),
        "custom_stream_capsule": StreamCapsuleProducer(pa.chunked_array([st])),
    }
    pl = _polars() if include_polars else None
    if pl is not None:
        sources["polars.Series"] = pl.from_arrow(st)
    return sources


def _issue_reproducer_struct() -> pa.StructArray:
    # Underlying child holds [10, 0] with 0 child nulls; parent mask hides row 1.
    return pa.array([{"amount": 10}, None])


def _nonzero_garbage_under_null_parent() -> pa.StructArray:
    # Child explicitly holds 1 (below min_value=5) under a null parent row.
    return pa.StructArray.from_arrays(
        [pa.array([10, 1, 20], type=pa.int64())],
        names=["amount"],
        mask=pa.array([False, True, False]),
    )


def _double_null_struct() -> pa.StructArray:
    # Row 0: valid (10); Row 1: parent null + child null (counted once);
    # Row 2: parent null + child 1 (masked); Row 3: parent valid + child null.
    return pa.StructArray.from_arrays(
        [pa.array([10, None, 1, None], type=pa.int64())],
        names=["amount"],
        mask=pa.array([False, True, True, False]),
    )


def _no_parent_nulls_struct() -> pa.StructArray:
    return pa.array([{"amount": 10}, {"amount": 20}])


def _sliced_struct() -> pa.StructArray:
    # Parent mask: [True (null), False, True (null), False, False]
    # Slice(1, 3) -> rows 1..4 -> [10, None (hides 2), 30]
    full = pa.StructArray.from_arrays(
        [pa.array([1, 10, 2, 30, 3], type=pa.int64())],
        names=["amount"],
        mask=pa.array([True, False, True, False, False]),
    )
    return full.slice(1, 3)


def _sliced_struct_with_offset_child() -> pa.StructArray:
    # Child has its own offset=1 on top of the parent slice(1, 3).
    base = pa.array([900, 1, 10, 2, 30, 3, 40], type=pa.int64())
    offset_child = base.slice(1, 5)  # [1, 10, 2, 30, 3]
    full = pa.StructArray.from_arrays(
        [offset_child],
        names=["amount"],
        mask=pa.array([True, False, True, False, False]),
    )
    return full.slice(1, 3)


def _sliced_struct_with_offset_nullable_child() -> pa.StructArray:
    # Child has both its own offset=2 and its own null buffer on top of parent slice(1, 3).
    # base[2:7] = [100, 10, 2, None, 30]; slice(1, 3) = [10, None (parent hides 2), None (child)].
    base = pa.array([800, 700, 100, 10, 2, None, 30, 600], type=pa.int64())
    offset_child = base.slice(2, 5)
    full = pa.StructArray.from_arrays(
        [offset_child],
        names=["amount"],
        mask=pa.array([True, False, True, False, False]),
    )
    return full.slice(1, 3)


def test_struct_null_rows_parity_across_routes():
    """Every route reports the same null_count, min, and gate verdicts."""
    cases = [
        ("issue_reproducer", _issue_reproducer_struct(), 1, 10.0, "fail", "pass"),
        ("nonzero_garbage", _nonzero_garbage_under_null_parent(), 1, 10.0, "fail", "pass"),
        ("double_null", _double_null_struct(), 3, 10.0, "fail", "pass"),
        ("no_parent_nulls", _no_parent_nulls_struct(), 0, 10.0, "pass", "pass"),
        ("sliced_struct", _sliced_struct(), 1, 10.0, "fail", "pass"),
        ("sliced_offset_child", _sliced_struct_with_offset_child(), 1, 10.0, "fail", "pass"),
        (
            "sliced_offset_nullable_child",
            _sliced_struct_with_offset_nullable_child(),
            2,
            10.0,
            "fail",
            "pass",
        ),
    ]

    failures: list[str] = []
    for case_name, st, exp_nulls, exp_min, exp_null_verdict, exp_min_verdict in cases:
        for route_name, source in _route_sources(st).items():
            try:
                report = dp.profile(source)
                col = report["amount"]
                null_verdict = report.check(max_null_count={"amount": 0}).verdict
                min_verdict = report.check(min_value={"amount": 5}).verdict
            except Exception as exc:
                failures.append(f"({route_name}, {case_name}): raised {type(exc).__name__}: {exc}")
                continue

            got = (col.null_count, col.min, null_verdict, min_verdict)
            expected = (exp_nulls, exp_min, exp_null_verdict, exp_min_verdict)
            if got != expected:
                failures.append(f"({route_name}, {case_name}): got {got}, expected {expected}")

    assert not failures, "Mismatches across routes/cases:\n" + "\n".join(failures)


def test_multi_chunk_struct_stream_matches_combined_record_batch():
    """A multi-chunk ChunkedArray with null struct rows in both chunks matches combined batches."""
    c1 = _sliced_struct_with_offset_child()
    c2 = _double_null_struct()
    chunked = pa.chunked_array([c1, c2])
    expected_table = pa.Table.from_batches(
        [pa.RecordBatch.from_struct_array(c1), pa.RecordBatch.from_struct_array(c2)]
    )

    stream_report = dp.profile(chunked)
    table_report = dp.profile(expected_table)

    assert stream_report.rows == table_report.rows == 7
    assert stream_report["amount"].null_count == table_report["amount"].null_count == 4
    assert stream_report["amount"].min == table_report["amount"].min == 10.0
    assert stream_report.to_dict()["columns"] == table_report.to_dict()["columns"]


def test_direct_interop_entrypoints_mask_struct_null_rows():
    """Low-level interop.profile_arrow and interop.profile_dataframe apply the parent mask."""
    from dataprof import interop

    st = _nonzero_garbage_under_null_parent()
    chunked = pa.chunked_array([st])

    failures: list[str] = []
    for label, fn, source in [
        ("profile_arrow/struct", interop.profile_arrow, st),
        ("profile_dataframe/struct", interop.profile_dataframe, st),
        ("profile_arrow/chunked", interop.profile_arrow, chunked),
        ("profile_dataframe/chunked", interop.profile_dataframe, chunked),
    ]:
        try:
            raw = fn(source)
            col = raw.column_profiles[0]
            if (col.null_count, col.min) != (1, 10.0):
                failures.append(f"{label}: got ({col.null_count}, {col.min}), expected (1, 10.0)")
        except Exception as exc:
            failures.append(f"{label}: raised {type(exc).__name__}: {exc}")

    assert not failures, "\n".join(failures)


def test_zero_row_and_zero_field_structs():
    """Zero-row structs keep schema; zero-field structs with nulls keep row count (#723)."""
    zero_row = pa.array([], type=pa.struct([("amount", pa.int64())]))
    failures: list[str] = []
    for route_name, source in _route_sources(zero_row).items():
        try:
            report = dp.profile(source)
            if (report.rows, report["amount"].null_count, report["amount"].min) != (0, 0, None):
                failures.append(
                    f"({route_name}, zero_row): got "
                    f"({report.rows}, {report['amount'].null_count}, {report['amount'].min})"
                )
        except Exception as exc:
            failures.append(f"({route_name}, zero_row): raised {type(exc).__name__}: {exc}")

    zero_field = pa.array([{}, None, {}])
    for route_name, source in _route_sources(zero_field, include_polars=False).items():
        try:
            report = dp.profile(source)
            if (report.rows, len(list(report))) != (3, 0):
                failures.append(
                    f"({route_name}, zero_field): got ({report.rows}, {len(list(report))})"
                )
        except Exception as exc:
            failures.append(f"({route_name}, zero_field): raised {type(exc).__name__}: {exc}")

    assert not failures, "\n".join(failures)


def test_string_dictionary_and_non_nullable_child_fields():
    """String, dictionary, and non-nullable children under null parent rows are masked."""
    text = pa.array(["keep", "hidden", "also_keep", None], type=pa.string())
    dict_col = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 0, None], type=pa.int8()),
        pa.array(["alpha", "beta"]),
    )
    st = pa.StructArray.from_arrays(
        [text, dict_col],
        names=["text", "dict"],
        mask=pa.array([False, True, False, True]),
    )

    failures: list[str] = []
    for route_name, source in _route_sources(st).items():
        try:
            report = dp.profile(source)
            got = (
                report["text"].null_count,
                report["text"].unique_count,
                report["dict"].null_count,
                report["dict"].unique_count,
                report.check(max_null_count={"text": 1, "dict": 1}).verdict,
                report.check(max_null_count={"text": 2, "dict": 2}).verdict,
            )
            if got != (2, 2, 2, 1, "fail", "pass"):
                failures.append(f"({route_name}, string+dict): got {got}")
        except Exception as exc:
            failures.append(f"({route_name}, string+dict): raised {type(exc).__name__}: {exc}")

    # Non-nullable child field on a nullable struct array (valid Arrow):
    # pa.array and pa.chunked_array must both accept and mask it.
    non_null_type = pa.struct([pa.field("amount", pa.int64(), nullable=False)])
    st_non_null = pa.array([{"amount": 10}, None], type=non_null_type)
    for route_name, source in [
        ("pa.array/non_nullable_field", st_non_null),
        ("pa.chunked_array/non_nullable_field", pa.chunked_array([st_non_null])),
    ]:
        try:
            report = dp.profile(source)
            if (report["amount"].null_count, report["amount"].min) != (1, 10.0):
                failures.append(
                    f"({route_name}): got ({report['amount'].null_count}, {report['amount'].min})"
                )
        except Exception as exc:
            failures.append(f"({route_name}): raised {type(exc).__name__}: {exc}")

    assert not failures, "\n".join(failures)


def test_nested_struct_child_inherits_parent_null_mask():
    """A nested struct child gets the parent null mask on array, batch, and Polars routes."""
    inner = pa.StructArray.from_arrays(
        [pa.array([1, 999, 0, 888], type=pa.int64())],
        names=["x"],
        mask=pa.array([False, False, True, False]),
    )
    outer = pa.StructArray.from_arrays(
        [inner],
        names=["inner"],
        mask=pa.array([False, True, False, True]),
    )

    # Row 0 valid, row 1 outer-null, row 2 inner-null, row 3 outer-null -> 3 nulls.
    routes: dict[str, object] = {
        "pa.array": outer,
        "RecordBatch.from_struct_array": pa.RecordBatch.from_struct_array(outer),
    }
    pl = _polars()
    if pl is not None:
        routes["polars.Series"] = pl.from_arrow(outer)

    failures: list[str] = []
    for route_name, source in routes.items():
        try:
            report = dp.profile(source)
            col = report["inner"]
            verdict_fail = report.check(max_null_count={"inner": 2}).verdict
            verdict_pass = report.check(max_null_count={"inner": 3}).verdict
            got = (col.null_count, verdict_fail, verdict_pass)
            if got != (3, "fail", "pass"):
                failures.append(
                    f"({route_name}, nested_struct): got {got}, expected (3, 'fail', 'pass')"
                )
        except Exception as exc:
            failures.append(f"({route_name}, nested_struct): raised {type(exc).__name__}: {exc}")

    assert not failures, "\n".join(failures)

    # Arrow C Stream still rejects nested columns by design.
    with pytest.raises(TypeError, match="nested"):
        dp.profile(pa.chunked_array([outer]))


def _struct_with_union_child() -> pa.StructArray:
    union = pa.UnionArray.from_sparse(pa.array([0, 0, 0], pa.int8()), [pa.array([10, 20, 30])])
    return pa.StructArray.from_arrays(
        [pa.array([1, 2, 3]), union],
        names=["amount", "u"],
        mask=pa.array([False, True, False]),
    )


def test_a_column_the_selection_or_row_limit_drops_is_never_masked():
    # The mask is applied after the row limit and the column selection, so a
    # union column, which cannot take it, fails only when it is read (#1474).
    st = _struct_with_union_child()
    routes = {
        "pa.array": st,
        "custom_array_capsule": ArrayCapsuleProducer(st),
        "pa.chunked_array": pa.chunked_array([st]),
        "custom_stream_capsule": StreamCapsuleProducer(pa.chunked_array([st])),
    }
    wrong: list[str] = []
    for route, source in routes.items():
        try:
            report = dp.profile(source, columns=["amount"])
            if (report.rows, report["amount"].null_count) != (3, 1):
                wrong.append(
                    f"{route} columns=['amount']: {(report.rows, report['amount'].null_count)}"
                )
        except Exception as exc:
            wrong.append(f"{route} columns=['amount']: {type(exc).__name__}: {exc}")
        try:
            report = dp.profile(source, columns=[])
            if (report.rows, report.columns) != (3, 0):
                wrong.append(f"{route} columns=[]: {(report.rows, report.columns)}")
        except Exception as exc:
            wrong.append(f"{route} columns=[]: {type(exc).__name__}: {exc}")
    for route in ("pa.array", "custom_array_capsule"):
        try:
            dp.profile(routes[route], max_rows=1)
        except Exception as exc:
            wrong.append(f"{route} max_rows=1: {type(exc).__name__}: {exc}")
        with pytest.raises(ValueError, match="cannot be profiled"):
            dp.profile(routes[route])
    assert not wrong, "\n".join(wrong)
