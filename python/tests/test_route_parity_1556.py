"""Serialized metrics for the same population across input routes (#1556, #1594)."""

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import dataprof as dp
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq


def test_boolean_counts_beyond_sample(tmp_path: Path) -> None:
    n = 10_001
    path = tmp_path / "flags.csv"
    path.write_bytes(b"flag\n" + b"true\n" * n)
    routes = (pa.table({"flag": [True] * n}), pa.table({"flag": ["true"] * n}), path)
    counts = []
    for source in routes:
        stats = dp.profile(source).to_dict()["columns"][0]["stats"]
        counts.append((stats["true_count"], stats["false_count"]))
    assert counts == [(n, 0)] * len(routes)


def test_identifier_lengths(tmp_path: Path) -> None:
    path = tmp_path / "ids.csv"
    path.write_bytes(b"id\n12\n345\n")
    routes = (pa.table({"id": [12, 345]}), pa.table({"id": ["12", "345"]}), path)
    lengths = []
    for source in routes:
        stats = dp.profile(source, identifier_columns=["id"]).to_dict()["columns"][0]["stats"]
        lengths.append((stats["min_length"], stats["max_length"], stats["avg_length"]))
    assert lengths == [(2, 3, 2.5)] * len(routes)


def test_nan_duplicate_rows() -> None:
    for values, expected in (
        ([None, "NaN", "1.0"], (0, "pass")),
        ([None, float("nan"), 1.0], (1, "fail")),
    ):
        data = {"v": values}
        for source in (data, pa.table(data)):
            report = dp.profile(source)
            duplicates = report.to_dict()["quality"]["uniqueness"]["duplicate_rows"]
            assert (duplicates, report.check(max_duplicate_rows=0).verdict) == expected


def test_jsonl_errors_under_max_rows(tmp_path: Path) -> None:
    path = tmp_path / "records.jsonl"
    for data, exhausted in (
        (b'{"a":1}\n{"a":2}\n{bad\n', False),
        (b'{"a":1}\n\n{bad\n', False),
        (b'{"a":1}\n\n', True),
    ):
        path.write_bytes(data)
        for source in (path, data):
            for policy in ("skip", "strict"):
                report = dp.profile(source, format="jsonl", max_rows=1, jsonl_on_error=policy)
                assert report.rows == 1
                assert report.to_dict()["execution"]["error_count"] == 0
                assert report.source_exhausted is exhausted


def _typed_cases() -> dict[str, tuple[pa.Array, list[str | None]]]:
    """Typed arrays with the text each one renders as on the string route.

    Each typed column measures the text its samples and distinct count already
    hold, which is Arrow's own rendering. Float32 renders as the `float64` it
    promotes to. A date64 renders with its time (`2024-01-05T00:00:00`) and a
    UTC timestamp ends in `Z` where Python writes `+00:00`. A duration has no
    string route to compare with: its rendering is `dur:<n><unit>`.
    """
    float32 = pa.array([1.1, 22.25, None, 1.0], type=pa.float32())
    promoted = [None if v is None else repr(v) for v in float32.to_pylist()]
    return {
        "float64": (
            pa.array([1.0, 12.5, None, -100.25], type=pa.float64()),
            ["1.0", "12.5", None, "-100.25"],
        ),
        "float32": (float32, promoted),
        "boolean": (pa.array([True, False, None, True]), ["True", "False", None, "True"]),
        "decimal128": (
            pa.array([Decimal("1.50"), Decimal("-12.25"), None], type=pa.decimal128(10, 2)),
            ["1.50", "-12.25", None],
        ),
        "decimal256": (
            pa.array([Decimal("1.500"), Decimal("12345.250"), None], type=pa.decimal256(40, 3)),
            ["1.500", "12345.250", None],
        ),
        "date32": (
            pa.array([date(2024, 1, 5), date(2024, 12, 31), None], type=pa.date32()),
            ["2024-01-05", "2024-12-31", None],
        ),
        "date64": (
            pa.array([date(2024, 1, 5), date(2024, 12, 31), None], type=pa.date64()),
            ["2024-01-05T00:00:00", "2024-12-31T00:00:00", None],
        ),
        "timestamp_s": (
            pa.array([datetime(2024, 1, 5, 10, 0, 1), None], type=pa.timestamp("s")),
            ["2024-01-05T10:00:01", None],
        ),
        "timestamp_us": (
            pa.array([datetime(2024, 1, 5, 10, 0, 1, 123456), None], type=pa.timestamp("us")),
            ["2024-01-05T10:00:01.123456", None],
        ),
        "timestamp_tz": (
            pa.array([datetime(2024, 1, 5, 10, 0, 1), None], type=pa.timestamp("ms", tz="+02:00")),
            ["2024-01-05T10:00:01+02:00", None],
        ),
        "timestamp_utc": (
            pa.array([datetime(2024, 1, 5, 10, 0, 1), None], type=pa.timestamp("ms", tz="UTC")),
            ["2024-01-05T10:00:01Z", None],
        ),
        "duration_s": (
            pa.array([5, 12345, None], type=pa.duration("s")),
            ["dur:5s", "dur:12345s", None],
        ),
        "duration_ns": (
            pa.array([5, -12345, None], type=pa.duration("ns")),
            ["dur:5ns", "dur:-12345ns", None],
        ),
    }


def _lengths(source: object) -> tuple[int, int, float] | str:
    try:
        column = dp.profile(source, identifier_columns=["x"]).to_dict()["columns"][0]
    except Exception as error:
        return f"{type(error).__name__}: {error}"
    stats = column["stats"]
    return (stats["min_length"], stats["max_length"], stats["avg_length"])


def test_typed_identifier_lengths(tmp_path: Path) -> None:
    wrong = []
    for name, (array, strings) in _typed_cases().items():
        present = [s for s in strings if s is not None]
        expected = (
            min(map(len, present)),
            max(map(len, present)),
            round(sum(map(len, present)) / len(present), 4),
        )
        table = pa.table({"x": array})
        parquet = tmp_path / f"{name}.parquet"
        pq.write_table(table, parquet)
        sliced_present = [s for s in strings[1:] if s is not None]
        routes = {
            "strings": ({"x": strings}, expected),
            "arrow_table": (table, expected),
            "arrow_stream": (
                pa.RecordBatchReader.from_batches(table.schema, table.to_batches()),
                expected,
            ),
            "parquet": (parquet, expected),
        }
        # pandas and polars keep these types as they are. They widen a
        # decimal256, turn a date64 into dates and a duration into other units.
        if name not in {"date64", "decimal256", "duration_s", "duration_ns"}:
            routes["pandas"] = (table.to_pandas(), expected)
            routes["polars"] = (pl.from_arrow(table), expected)
        if sliced_present:
            routes["arrow_slice"] = (
                table.slice(1),
                (
                    min(map(len, sliced_present)),
                    max(map(len, sliced_present)),
                    round(sum(map(len, sliced_present)) / len(sliced_present), 4),
                ),
            )
        for route, (source, want) in routes.items():
            got = _lengths(source)
            if got != want:
                wrong.append(f"{name} via {route}: {got} != {want}")
    assert not wrong, "\n".join(wrong)


def test_typed_columns_without_identifier_hint_keep_their_statistics() -> None:
    # Lengths are measured for every typed column but reported for an
    # identifier only: a plain float column keeps its numeric statistics.
    stats = dp.profile(pa.table({"x": [1.0, 12.5]})).to_dict()["columns"][0]["stats"]
    assert "min_length" not in stats
    assert (stats["min"], stats["max"]) == (1.0, 12.5)


def test_binary_identifier_lengths_stay_suppressed() -> None:
    table = pa.table({"x": pa.array([b"ab", b"abcdef"], type=pa.binary())})
    column = dp.profile(table, identifier_columns=["x"]).to_dict()["columns"][0]
    # A binary value has no characters: no length is reported, rather than
    # the length of its hex rendering.
    assert "stats" not in column
