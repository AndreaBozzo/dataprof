"""Arrow columns declared `not null` that hold nulls profile and count their nulls (#1483).

Guards the PyArrow Table, RecordBatch, ``RecordBatch.from_struct_array``,
StructArray, ``RecordBatchReader``, custom ``__arrow_c_array__`` /
``__arrow_c_stream__``, ``interop.profile_arrow``, ``interop.profile_dataframe``,
nested non-nullable children, Parquet ``REQUIRED`` columns, and Polars frames.

``tests/it/declared_not_null.rs`` is the Rust twin.
"""

from __future__ import annotations

import datetime as dt
import io
from decimal import Decimal
from typing import Any

import dataprof as dp
import pytest
from dataprof import interop

pa = pytest.importorskip("pyarrow", reason="pyarrow is required for declared not null tests")
pq = pytest.importorskip("pyarrow.parquet", reason="pyarrow.parquet is required")


class ArrayCapsuleProducer:
    """Minimal ``__arrow_c_array__`` producer wrapping a RecordBatch or StructArray."""

    def __init__(self, arrow_obj: Any) -> None:
        self._obj = arrow_obj

    def __arrow_c_array__(self, requested_schema: Any = None) -> Any:
        return self._obj.__arrow_c_array__(requested_schema)


class StreamCapsuleProducer:
    """Minimal ``__arrow_c_stream__`` producer (same protocol as ADBC streams)."""

    def __init__(self, stream_obj: Any) -> None:
        self._obj = stream_obj

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        return self._obj.__arrow_c_stream__(requested_schema)


def _issue_table() -> pa.Table:
    schema = pa.schema([pa.field("amount", pa.int64(), nullable=False)])
    return pa.table([pa.array([10, None], type=pa.int64())], schema=schema)


def _struct_with_null_row() -> pa.StructArray:
    struct_type = pa.struct([pa.field("amount", pa.int64(), nullable=False)])
    return pa.array([{"amount": 10}, None], type=struct_type)


def _struct_with_child_null() -> pa.StructArray:
    return pa.StructArray.from_arrays(
        [pa.array([10, None], type=pa.int64())],
        fields=[pa.field("amount", pa.int64(), nullable=False)],
    )


def _check_amount_profile(
    wrong: list[str],
    route: str,
    report: Any,
    *,
    expected_rows: int = 2,
    expected_nulls: int = 1,
    expected_dtype: str = "integer",
    expected_native: str = "int64",
) -> None:
    if isinstance(report, dp.ProfileReport):
        rows = report.rows
        col = report["amount"]
        null_count = col.null_count
        data_type = col.data_type
        native_type = col.native_type
    else:
        rows = report.rows_processed
        col = next(c for c in report.column_profiles if c.name == "amount")
        null_count = col.null_count
        data_type = col.data_type
        native_type = col.native_type

    if rows != expected_rows:
        wrong.append(f"{route}: rows={rows}, expected {expected_rows}")
    if null_count != expected_nulls:
        wrong.append(f"{route}: null_count={null_count}, expected {expected_nulls}")
    if data_type != expected_dtype:
        wrong.append(f"{route}: data_type={data_type!r}, expected {expected_dtype!r}")
    expected_native_dict = {"system": "arrow", "name": expected_native}
    if native_type != expected_native_dict:
        wrong.append(f"{route}: native_type={native_type!r}, expected {expected_native_dict!r}")


def test_issue_inputs_profile_across_every_arrow_route() -> None:
    """Every Arrow array and stream route profiles not-null columns that hold nulls."""
    table = _issue_table()
    rb_direct = pa.RecordBatch.from_arrays(
        [pa.array([10, None], type=pa.int64())], schema=table.schema
    )
    st_parent_null = _struct_with_null_row()
    rb_from_struct = pa.RecordBatch.from_struct_array(st_parent_null)
    st_child_null = _struct_with_child_null()

    # Chunked table where batch 0 has no nulls and batch 1 has the null
    rb_clean = pa.RecordBatch.from_arrays([pa.array([20], type=pa.int64())], schema=table.schema)
    chunked_table = pa.Table.from_batches([rb_clean, rb_direct])

    routes: list[tuple[str, Any, int, int]] = [
        ("dp.profile/pa.table", lambda: dp.profile(table), 2, 1),
        (
            "dp.profile/RecordBatch.from_struct_array",
            lambda: dp.profile(rb_from_struct),
            2,
            1,
        ),
        ("dp.profile/RecordBatchReader(table)", lambda: dp.profile(table.to_reader()), 2, 1),
        (
            "dp.profile/RecordBatchReader(from_struct_array)",
            lambda: dp.profile(
                pa.RecordBatchReader.from_batches(rb_from_struct.schema, [rb_from_struct])
            ),
            2,
            1,
        ),
        ("dp.profile/RecordBatch", lambda: dp.profile(rb_direct), 2, 1),
        ("dp.profile/StructArray(parent_null)", lambda: dp.profile(st_parent_null), 2, 1),
        ("dp.profile/StructArray(child_null)", lambda: dp.profile(st_child_null), 2, 1),
        (
            "dp.profile/chunked_array(child_null)",
            lambda: dp.profile(pa.chunked_array([st_child_null])),
            2,
            1,
        ),
        (
            "dp.profile/custom_array_capsule(RecordBatch)",
            lambda: dp.profile(ArrayCapsuleProducer(rb_direct)),
            2,
            1,
        ),
        (
            "dp.profile/custom_array_capsule(StructArray)",
            lambda: dp.profile(ArrayCapsuleProducer(st_child_null)),
            2,
            1,
        ),
        (
            "dp.profile/custom_stream_capsule(RecordBatchReader)",
            lambda: dp.profile(StreamCapsuleProducer(table.to_reader())),
            2,
            1,
        ),
        ("dp.profile/chunked_table", lambda: dp.profile(chunked_table), 3, 1),
        ("interop.profile_arrow/table", lambda: interop.profile_arrow(table), 2, 1),
        (
            "interop.profile_arrow/rb_from_struct",
            lambda: interop.profile_arrow(rb_from_struct),
            2,
            1,
        ),
        ("interop.profile_arrow/reader", lambda: interop.profile_arrow(table.to_reader()), 2, 1),
        (
            "interop.profile_arrow/struct_child_null",
            lambda: interop.profile_arrow(st_child_null),
            2,
            1,
        ),
        ("interop.profile_dataframe/table", lambda: interop.profile_dataframe(table), 2, 1),
        (
            "interop.profile_dataframe/rb_from_struct",
            lambda: interop.profile_dataframe(rb_from_struct),
            2,
            1,
        ),
        (
            "interop.profile_dataframe/reader",
            lambda: interop.profile_dataframe(table.to_reader()),
            2,
            1,
        ),
        (
            "interop.profile_dataframe/custom_array_capsule",
            lambda: interop.profile_dataframe(ArrayCapsuleProducer(rb_direct)),
            2,
            1,
        ),
        (
            "interop.profile_dataframe/custom_stream_capsule",
            lambda: interop.profile_dataframe(StreamCapsuleProducer(table.to_reader())),
            2,
            1,
        ),
    ]

    wrong: list[str] = []
    for route, invoke, expected_rows, expected_nulls in routes:
        try:
            report = invoke()
        except Exception as exc:  # noqa: BLE001
            wrong.append(f"{route}: raised {type(exc).__name__}: {exc}")
            continue
        _check_amount_profile(
            wrong,
            route,
            report,
            expected_rows=expected_rows,
            expected_nulls=expected_nulls,
        )

    assert not wrong, "failures:\n" + "\n".join(wrong)


def test_non_int_declared_types_stay_intact_on_array_and_stream_routes() -> None:
    """Declared decimal, timestamp, and dictionary types stay intact when holding nulls."""
    utc = dt.UTC
    cases = [
        (
            "decimal128",
            pa.decimal128(12, 2),
            pa.array([Decimal("12.34"), None], type=pa.decimal128(12, 2)),
            "float",
            "decimal128(12, 2)",
        ),
        (
            "timestamp_utc",
            pa.timestamp("us", tz="UTC"),
            pa.array(
                [dt.datetime(2026, 1, 1, tzinfo=utc), None], type=pa.timestamp("us", tz="UTC")
            ),
            "date",
            "timestamp[us, tz=UTC]",
        ),
        (
            "dictionary",
            pa.dictionary(pa.int8(), pa.string(), ordered=True),
            pa.DictionaryArray.from_arrays(
                pa.array([0, None], type=pa.int8()),
                pa.array(["open"], type=pa.string()),
                ordered=True,
            ),
            "string",
            "dictionary<values=string, indices=int8, ordered=1>",
        ),
    ]

    wrong: list[str] = []
    for label, arrow_type, arr, expected_dtype, expected_native in cases:
        schema = pa.schema([pa.field("amount", arrow_type, nullable=False)])
        table = pa.table([arr], schema=schema)
        for route_name, source in [
            (f"{label}/table", table),
            (f"{label}/reader", table.to_reader()),
            (f"{label}/custom_stream", StreamCapsuleProducer(table.to_reader())),
        ]:
            try:
                report = dp.profile(source)
            except Exception as exc:  # noqa: BLE001
                wrong.append(f"{route_name}: raised {type(exc).__name__}: {exc}")
                continue
            _check_amount_profile(
                wrong,
                route_name,
                report,
                expected_rows=2,
                expected_nulls=1,
                expected_dtype=expected_dtype,
                expected_native=expected_native,
            )

    assert not wrong, "failures:\n" + "\n".join(wrong)


def test_nested_non_nullable_children_profile_and_keep_declared_type() -> None:
    """Nested columns whose child is declared not null profile and keep their declared type."""
    st_child_null = _struct_with_child_null()
    list_child_null = pa.ListArray.from_arrays(
        pa.array([0, 1, 2], type=pa.int32()),
        pa.array([10, None], type=pa.int64()),
        type=pa.list_(pa.field("item", pa.int64(), nullable=False)),
    )
    map_type = pa.map_(
        pa.field("key", pa.string(), nullable=False), pa.field("value", pa.int64(), nullable=False)
    )
    map_child_null = pa.MapArray.from_arrays(
        pa.array([0, 1, 2], type=pa.int32()),
        pa.array(["a", "b"], type=pa.string()),
        pa.array([10, None], type=pa.int64()),
        type=map_type,
    )

    cases: list[tuple[str, str, pa.Array, str]] = [
        ("struct_col", "s", st_child_null, "struct<amount: int64 not null>"),
        ("list_col", "xs", list_child_null, "list<item: int64 not null>"),
        ("map_col", "m", map_child_null, "map<string, int64>"),
    ]

    wrong: list[str] = []
    for label, col_name, arr, expected_native in cases:
        schema = pa.schema([pa.field(col_name, arr.type, nullable=False)])
        table = pa.table([arr], schema=schema)
        rb = pa.RecordBatch.from_arrays([arr], schema=schema)
        for route_name, source in [
            (f"{label}/table", table),
            (f"{label}/RecordBatch", rb),
            (f"{label}/custom_array", ArrayCapsuleProducer(rb)),
        ]:
            try:
                report = dp.profile(source)
            except Exception as exc:  # noqa: BLE001
                wrong.append(f"{route_name}: raised {type(exc).__name__}: {exc}")
                continue
            col = report[col_name]
            if report.rows != 2 or col.null_count != 0 or col.data_type != "nested":
                wrong.append(
                    f"{route_name}: rows={report.rows} "
                    f"nulls={col.null_count} dtype={col.data_type!r}"
                )
            expected = {"system": "arrow", "name": expected_native}
            if col.native_type != expected:
                wrong.append(
                    f"{route_name}: native_type={col.native_type!r}, expected {expected!r}"
                )

    assert not wrong, "failures:\n" + "\n".join(wrong)


def test_run_end_encoded_not_null_values_profile_on_array_and_stream_routes() -> None:
    """A run-end encoded column declared not null holding a null profiles on both routes."""
    if not hasattr(pa, "RunEndEncodedArray"):
        pytest.skip("pyarrow.RunEndEncodedArray not available")
    ree_type = pa.run_end_encoded(pa.int32(), pa.int64())
    ree = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], type=pa.int32()),
        pa.array([10, None], type=pa.int64()),
    )
    schema = pa.schema([pa.field("amount", ree_type, nullable=False)])
    table = pa.table([ree], schema=schema)

    wrong: list[str] = []
    for route_name, source in [
        ("ree/table", table),
        ("ree/reader", table.to_reader()),
    ]:
        try:
            report = dp.profile(source)
        except Exception as exc:  # noqa: BLE001
            wrong.append(f"{route_name}: raised {type(exc).__name__}: {exc}")
            continue
        _check_amount_profile(
            wrong,
            route_name,
            report,
            expected_rows=2,
            expected_nulls=1,
            expected_dtype="integer",
            expected_native="run_end_encoded<run_ends: int32, values: int64>",
        )

    assert not wrong, "failures:\n" + "\n".join(wrong)


def test_declared_not_null_respects_max_rows_and_column_selection() -> None:
    """Row limits and column selection work cleanly on both array and stream routes."""
    schema = pa.schema(
        [
            pa.field("amount", pa.int64(), nullable=False),
            pa.field("label", pa.string(), nullable=False),
        ]
    )
    table = pa.table(
        [
            pa.array([10, None, 30], type=pa.int64()),
            pa.array(["a", "b", None], type=pa.string()),
        ],
        schema=schema,
    )

    wrong: list[str] = []
    for route_name, make_source in [
        ("table", lambda: table),
        ("reader", table.to_reader),
    ]:
        capped = dp.profile(make_source(), max_rows=2)
        if capped.rows != 2 or capped["amount"].null_count != 1 or capped["label"].null_count != 0:
            wrong.append(
                f"{route_name}/max_rows=2: rows={capped.rows} "
                f"amount_nulls={capped['amount'].null_count} "
                f"label_nulls={capped['label'].null_count}"
            )

        selected = dp.profile(make_source(), columns=["amount"])
        if list(selected.column_profiles) != ["amount"] or selected["amount"].null_count != 1:
            wrong.append(
                f"{route_name}/columns=[amount]: cols={list(selected.column_profiles)} "
                f"nulls={selected['amount'].null_count}"
            )

    assert not wrong, "failures:\n" + "\n".join(wrong)


def test_genuine_arrow_spec_violations_are_still_rejected() -> None:
    """Relaxing nullability does not skip Arrow columnar spec validation."""
    # Out-of-range dictionary key (99 against a 2-element dictionary)
    bad_dict = pa.DictionaryArray.from_arrays(
        pa.array([0, 99], type=pa.int8()),
        pa.array(["a", "b"], type=pa.string()),
        safe=False,
    )
    schema = pa.schema([pa.field("code", bad_dict.type, nullable=False)])
    bad_table = pa.table([bad_dict], schema=schema)

    wrong: list[str] = []
    for route_name, source in [
        ("table", bad_table),
        ("reader", bad_table.to_reader()),
    ]:
        try:
            dp.profile(source)
        except ValueError:
            pass
        except Exception as exc:  # noqa: BLE001
            wrong.append(f"{route_name}: expected ValueError, got {type(exc).__name__}: {exc}")
        else:
            wrong.append(f"{route_name}: unexpectedly succeeded on invalid dictionary key")

    assert not wrong, "failures:\n" + "\n".join(wrong)


def test_parquet_refuses_nulls_in_required_column() -> None:
    """Parquet REQUIRED columns have max_definition_level == 0 and cannot store nulls."""
    table = _issue_table()
    buf = io.BytesIO()
    with pytest.raises(pa.ArrowInvalid, match="non-nullable"):
        pq.write_table(table, buf)


def test_polars_frame_from_not_null_arrow_profiles_nulls() -> None:
    """Polars frames have no per-column non-null schema flag and export nullable=True."""
    pl = pytest.importorskip("polars", reason="polars is required for Polars check")
    df = pl.from_arrow(_issue_table())
    assert df.to_arrow().schema.field("amount").nullable is True

    report = dp.profile(df)
    wrong: list[str] = []
    _check_amount_profile(wrong, "polars.DataFrame", report)
    assert not wrong, "\n".join(wrong)
