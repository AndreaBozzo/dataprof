"""Pandas frame iterables convert each frame like a single frame (#1645)."""

from __future__ import annotations

import datetime
import gc
import io
import json
import weakref
from decimal import Decimal
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

pa = pytest.importorskip("pyarrow")
pd = pytest.importorskip("pandas")
nw = pytest.importorskip("narwhals")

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
    """Strip source provenance and timings, keeping native_type intact."""
    doc = {k: v for k, v in report.to_dict().items() if k not in _FLAT_PROVENANCE_KEYS}
    if isinstance(doc.get("execution"), dict):
        doc["execution"] = {
            k: v for k, v in doc["execution"].items() if k not in _EXECUTION_TIMING_KEYS
        }
    return doc


def _strip_json(report: dp.ProfileReport) -> dict[str, Any]:
    """Strip source provenance and timings, keeping native_type intact."""
    doc = {k: v for k, v in json.loads(report.to_json()).items() if k not in _JSON_PROVENANCE_KEYS}
    if isinstance(doc.get("execution"), dict):
        doc["execution"] = {
            k: v for k, v in doc["execution"].items() if k not in _EXECUTION_TIMING_KEYS
        }
    return doc


def _pandas_routes(df: Any, split_at: int) -> list[tuple[str, Any]]:
    chunks = [df.iloc[:split_at], df.iloc[split_at:]]
    return [
        ("list_single", [df]),
        ("list_chunked", list(chunks)),
        ("generator_chunked", (chunk for chunk in chunks)),
        ("narwhals_single", nw.from_native(df)),
        ("narwhals_list_chunked", [nw.from_native(c) for c in chunks]),
        ("narwhals_gen_chunked", (nw.from_native(c) for c in chunks)),
    ]


def _assert_matches_single_frame(
    df: Any,
    routes: list[tuple[str, Any]],
    **profile_kwargs: Any,
) -> dp.ProfileReport:
    baseline = dp.profile(df, **profile_kwargs)
    want_flat = _strip_flat(baseline)
    want_json = _strip_json(baseline)
    wrong: list[str] = []
    for label, source in routes:
        report = dp.profile(source, **profile_kwargs)
        if _strip_flat(report) != want_flat:
            wrong.append(f"{label}: to_dict() mismatch")
        if _strip_json(report) != want_json:
            wrong.append(f"{label}: to_json() mismatch")
        if label not in ("narwhals_single", "read_csv_single") and report.source_type != "stream":
            wrong.append(f"{label}: source_type {report.source_type!r} != 'stream'")
    assert not wrong, "\n".join(wrong)
    return baseline


def test_issue_1645_object_numeric_strings_with_bad_value_and_text_file_reader(
    tmp_path: Path,
) -> None:
    """Issue #1645: object numeric strings with one bad value match across all pandas routes."""
    df = pd.DataFrame(
        {"amount": pd.Series(["1", "2", "3", "4", "5", "6", "7", "8", "9", "bad"], dtype=object)}
    )
    csv_path = tmp_path / "amounts.csv"
    df.to_csv(csv_path, index=False)

    routes = _pandas_routes(df, split_at=5)
    routes.append(("read_csv_single", pd.read_csv(csv_path, dtype=object)))
    with pd.read_csv(csv_path, chunksize=5, dtype=object) as reader:
        routes_with_reader = [*routes, ("text_file_reader", reader)]
        baseline = _assert_matches_single_frame(df, routes_with_reader)

    col = baseline["amount"]
    assert col.data_type == "float"
    assert col.invalid_count == 1
    assert col.native_type == {"name": "object", "system": "pandas"}

    for label, source in (
        ("frame", df),
        ("list", [df]),
        ("generator", (c for c in [df.iloc[:5], df.iloc[5:]])),
        ("text_file_reader", pd.read_csv(csv_path, chunksize=5, dtype=object)),
    ):
        report = dp.profile(source)
        assert report["amount"].data_type == "float", label
        assert report["amount"].invalid_count == 1, label
        assert report["amount"].native_type == {"name": "object", "system": "pandas"}, label
        assert report.check(column_types={"amount": "float"}).passed, label


def test_mixed_object_columns_match_single_frame() -> None:
    """Mixed object columns match the single frame across pandas routes."""
    cases: list[tuple[str, Any, dict[str, Any]]] = [
        (
            "typed_numbers_and_text",
            pd.DataFrame(
                {
                    "x": pd.Series(
                        [Decimal("1.100"), "bad", Decimal("27.977"), "1.100"],
                        dtype=object,
                    )
                }
            ),
            {},
        ),
        (
            "typed_booleans_and_text",
            pd.DataFrame({"b": pd.Series([True, "true", "x", "y"], dtype=object)}),
            {"null_values": ["true"]},
        ),
        (
            "decimal_and_float",
            pd.DataFrame(
                {"v": pd.Series([Decimal("1.1"), 1.2, Decimal("2.3"), 2.4], dtype=object)}
            ),
            {},
        ),
        (
            "bool_and_int",
            pd.DataFrame({"v": pd.Series([True, 1, False, 0], dtype=object)}),
            {},
        ),
        (
            "dates_and_text",
            pd.DataFrame(
                {
                    "d": pd.Series(
                        [
                            datetime.date(2025, 1, 1),
                            "2025-01-01",
                            "not-a-date",
                            datetime.date(2025, 1, 2),
                        ],
                        dtype=object,
                    )
                }
            ),
            {"null_values": ["2025-01-01"]},
        ),
        (
            "containers_and_json_strings",
            pd.DataFrame({"c": pd.Series([{"x": 1}, '{"x":1}', [1, 2], "[1,2]"], dtype=object)}),
            {},
        ),
        (
            "mixed_containers_only",
            pd.DataFrame({"c": pd.Series([{"a": 1}, [1, 2], {"a": 1}, [1, 2]], dtype=object)}),
            {},
        ),
    ]

    for label, df, kwargs in cases:
        baseline = _assert_matches_single_frame(df, _pandas_routes(df, split_at=2), **kwargs)
        if label == "typed_numbers_and_text":
            assert baseline["x"].dot_grouped_count == 1
        elif label == "typed_booleans_and_text":
            assert baseline["b"].null_count == 1
        elif label == "dates_and_text":
            assert baseline["d"].null_count == 1
        elif label == "containers_and_json_strings":
            assert baseline.quality is not None
            assert baseline.quality.uniqueness is not None
            assert baseline.quality.uniqueness["duplicate_rows"] == 0


def test_chunk_boundary_between_pure_text_and_mixed_object_chunks() -> None:
    """A chunk boundary between unmarked strings and marked mixed cells stays aligned."""
    # Chunk 0: pure strings (fast path, no markers); chunk 1: mixed (fallback, with markers).
    df_text_first = pd.DataFrame(
        {"x": pd.Series(["1.100", "2.200", Decimal("1.100"), "bad"], dtype=object)}
    )
    baseline = _assert_matches_single_frame(
        df_text_first, _pandas_routes(df_text_first, split_at=2)
    )
    assert baseline["x"].dot_grouped_count == 2

    # Chunk 0: mixed booleans + text; chunk 1: pure strings matching the null marker.
    df_mixed_first = pd.DataFrame({"b": pd.Series([True, "true", "true", "keep"], dtype=object)})
    baseline = _assert_matches_single_frame(
        df_mixed_first,
        _pandas_routes(df_mixed_first, split_at=2),
        null_values=["true"],
    )
    assert baseline["b"].null_count == 2


def test_pandas_nullable_dtypes_match_single_frame() -> None:
    """Pandas nullable extension dtypes preserve pandas/<dtype> and parity across iterables."""
    df = pd.DataFrame(
        {
            "i": pd.Series([1, pd.NA, 3, 4], dtype="Int64"),
            "f": pd.Series([1.5, pd.NA, 3.5, 4.5], dtype="Float64"),
            "b": pd.Series([True, pd.NA, False, True], dtype="boolean"),
            "s": pd.Series(["1", pd.NA, "3", "bad"], dtype="string"),
        }
    )
    baseline = _assert_matches_single_frame(df, _pandas_routes(df, split_at=2))
    assert baseline["i"].native_type == {"name": "Int64", "system": "pandas"}
    assert baseline["f"].native_type == {"name": "Float64", "system": "pandas"}
    assert baseline["b"].native_type == {"name": "boolean", "system": "pandas"}
    assert baseline["s"].native_type == {"name": "string", "system": "pandas"}
    # Declared string keeps text with one non-numeric value as string (not float).
    assert baseline["s"].data_type == "string"


def test_max_rows_cuts_inside_second_frame_with_markers_and_stays_lazy() -> None:
    """max_rows cutting inside frame 1 slices markers accurately and never pulls frame 2."""
    f0 = pd.DataFrame(
        {
            "c": pd.Series([{"x": 1}, '{"x":1}'], dtype=object),
            "b": pd.Series([True, "true"], dtype=object),
        }
    )
    f1 = pd.DataFrame(
        {
            "c": pd.Series([{"x": 1}, '{"x":1}', {"x": 1}], dtype=object),
            "b": pd.Series([True, "true", "true"], dtype=object),
        }
    )
    f2 = pd.DataFrame(
        {
            "c": pd.Series([{"x": 2}, '{"x":2}'], dtype=object),
            "b": pd.Series([False, "true"], dtype=object),
        }
    )
    pulled = 0

    def chunks():
        nonlocal pulled
        for frame in (f0, f1, f2):
            pulled += 1
            yield frame

    report = dp.profile(chunks(), max_rows=4, null_values=["true"])
    expected = dp.profile(pd.concat([f0, f1], ignore_index=True), max_rows=4, null_values=["true"])

    assert pulled == 2
    assert report.rows == 4
    assert report.truncation_reason is not None
    assert report["b"].null_count == 2
    assert report.quality is not None and report.quality.uniqueness is not None
    assert report.quality.uniqueness["duplicate_rows"] == 2
    assert _strip_flat(report) == _strip_flat(expected)
    assert _strip_json(report) == _strip_json(expected)


def test_multi_batch_pandas_frame_inside_iterable_and_max_rows() -> None:
    """Chunked Arrow-backed pandas frames align markers across batch boundaries."""
    make_frame = lambda: pd.DataFrame(  # noqa: E731
        {
            "neighbor": pd.Series(
                pd.arrays.ArrowExtensionArray(pa.chunked_array([[1, 1], [1, 1]]))
            ),
            "payload": pd.Series([{"x": 1}, '{"x":1}', {"x": 1}, '{"x":1}'], dtype=object),
        }
    )
    f0 = make_frame()
    f1 = make_frame()
    full = pd.concat([f0, f1], ignore_index=True)

    full_iter = dp.profile([f0, f1])
    full_ref = dp.profile(full)
    assert _strip_flat(full_iter) == _strip_flat(full_ref)

    capped_iter = dp.profile([f0, f1], max_rows=7)
    capped_ref = dp.profile(full, max_rows=7)
    assert capped_iter.rows == 7
    assert capped_iter.quality is not None and capped_iter.quality.uniqueness is not None
    assert capped_iter.quality.uniqueness["duplicate_rows"] == 5
    assert _strip_flat(capped_iter) == _strip_flat(capped_ref)


def test_pandas_dtype_mismatch_between_frames_is_refused(tmp_path: Path) -> None:
    """A later frame with a different pandas dtype fails naming column, dtypes, and fix."""
    # 1. Realistic read_csv(chunksize=) drift without dtype=
    csv_path = tmp_path / "drift.csv"
    csv_path.write_text("amount\n1\n2\n3\n4\n5\n6\n7\n8\n9\nbad\n", encoding="utf-8")
    with (
        pd.read_csv(csv_path, chunksize=5) as reader,
        pytest.raises(ValueError) as exc_info,
    ):
        dp.profile(reader)
    msg = str(exc_info.value)
    assert "amount" in msg
    assert "int64" in msg
    assert "dtype=" in msg
    assert "astype" in msg
    assert "concat_tables" not in msg

    # 2. Same Arrow type (Int64) but different pandas dtype (int64 vs Int64)
    f0 = pd.DataFrame({"id": pd.Series([1, 2], dtype="int64")})
    f1 = pd.DataFrame({"id": pd.Series([3, 4], dtype="Int64")})
    with pytest.raises(ValueError) as exc_info:
        dp.profile([f0, f1])
    msg = str(exc_info.value)
    assert "id" in msg
    assert "int64" in msg
    assert "Int64" in msg
    assert "dtype=" in msg
    assert "astype" in msg

    # 3. object vs str (or string)
    f_obj = pd.DataFrame({"code": pd.Series(["01", "02"], dtype=object)})
    f_str = pd.DataFrame({"code": pd.Series(["03", "04"], dtype="string")})
    with pytest.raises(ValueError) as exc_info:
        dp.profile([f_obj, f_str])
    msg = str(exc_info.value)
    assert "code" in msg
    assert "object" in msg
    assert "string" in msg
    assert "dtype=" in msg


def test_pandas_arrow_schema_mismatch_gives_frame_hint_not_concat_tables() -> None:
    """Differing Arrow schema with matching pandas dtype gives frame advice, not concat_tables."""
    f0 = pd.DataFrame({"x": pd.Series([1, 2], dtype=object)})
    f1 = pd.DataFrame({"x": pd.Series(["a", "b"], dtype=object)})
    with pytest.raises(ValueError) as exc_info:
        dp.profile([f0, f1])
    msg = str(exc_info.value)
    assert "schema differs from item 0" in msg
    assert "x" in msg
    assert "dtype=" in msg
    assert "concat_tables" not in msg

    # Column name mismatch also gets the frame hint.
    g0 = pd.DataFrame({"a": [1, 2]})
    g1 = pd.DataFrame({"b": [3, 4]})
    with pytest.raises(ValueError) as exc_info:
        dp.profile([g0, g1])
    msg = str(exc_info.value)
    assert "schema differs from item 0" in msg
    assert "dtype=" in msg
    assert "concat_tables" not in msg


def test_frame_schema_errors_give_advice_that_works() -> None:
    """Round 3 audit: a hint must not repeat a dtype the chunks already share."""
    lines = ["c"] + [f"v{i % 10}" for i in range(150)] + [f"w{i}" for i in range(150)]
    text = "\n".join(lines) + "\n"
    nulls = "id,c\n1,a\n2,b\n3,\n4,\n"
    cases: list[tuple[str, int, dict[str, Any]]] = [
        (text, 150, {"c": "category"}),  # dictionary index widens from int8 to int16
        (nulls, 2, {"c": "category"}),  # an all-null category chunk
        (nulls, 2, {"c": object}),  # an all-null object chunk
    ]
    for source, chunksize, dtype in cases:
        with pytest.raises(ValueError) as exc_info:
            dp.profile(pd.read_csv(io.StringIO(source), chunksize=chunksize, dtype=dtype))
        msg = str(exc_info.value)
        assert "item 0's pandas dtypes" in msg
        assert 'dtype="string"' in msg
        assert "pd.CategoricalDtype(categories=" in msg
        # The advice, run as written, profiles every row; "str" would not on
        # pandas 2, where it means object and an all-null chunk exports as null.
        reader = pd.read_csv(io.StringIO(source), chunksize=chunksize, dtype={"c": "string"})
        assert dp.profile(reader).rows == source.count("\n") - 1

    first = pd.DataFrame({"a": [1], "b": [2]})
    second = pd.DataFrame({"b": [3], "a": [4]})
    with pytest.raises(ValueError) as exc_info:
        dp.profile([first, second])
    msg = str(exc_info.value)
    assert "another order" in msg and "frame[first_frame.columns]" in msg
    assert "dtype=" not in msg
    assert dp.profile([first, second[first.columns]]).rows == 2


def test_mixing_pandas_frame_and_arrow_table_raises_type_error() -> None:
    """Mixing pandas DataFrames and Arrow tables in one iterable is refused."""
    df = pd.DataFrame({"a": [1, 2]})
    tbl = pa.table({"a": [3, 4]})

    with pytest.raises(TypeError, match=r"item 1"):
        dp.profile([df, tbl])
    with pytest.raises(TypeError, match=r"item 1"):
        dp.profile([tbl, df])


def test_pandas_frame_iterable_releases_previous_frame_before_pulling_next() -> None:
    """Peak memory stays bounded to one pandas frame at a time."""
    refs: list[weakref.ref[Any]] = []
    alive_at_next: list[bool] = []

    def frames():
        for i in range(4):
            if refs:
                gc.collect()
                alive_at_next.append(refs[-1]() is not None)
            frame = pd.DataFrame({"x": pd.Series([Decimal(f"{i}.100"), f"row_{i}"], dtype=object)})
            refs.append(weakref.ref(frame))
            yield frame
            del frame

    report = dp.profile(frames())
    assert report.rows == 8
    assert alive_at_next == [False, False, False]
