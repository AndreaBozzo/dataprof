"""Whole summary parity for file engines and in-memory inputs (#884, #1228)."""

import io
import itertools
from pathlib import Path

import dataprof as dp
import pytest


def _stable(report):
    doc = report.to_dict()
    for field in ("source", "source_type", "parquet_metadata"):
        doc.pop(field, None)
    # Peak RSS varies with other work in this process, like the timings.
    for field in ("scan_time_ms", "throughput_rows_sec", "memory_peak_mb"):
        doc["execution"].pop(field, None)
    return doc


def _compare(path, data, **options):
    fmt = path.suffix[1:]
    try:
        expected = dp.profile(path, **options)
    except ValueError as exc:
        with pytest.raises(ValueError) as actual:
            dp.profile(data, format=fmt, **options)
        assert str(actual.value) == str(exc)
    else:
        actual = dp.profile(data, format=fmt, **options)
        assert actual.source_type == "bytes"
        assert _stable(actual) == _stable(expected), options


def _matrix(path, data, rows, key, **options):
    path.write_bytes(data)
    for cap, columns, metrics in itertools.product(
        dict.fromkeys((None, 0, 1, rows, rows + 1)), (None, [key]), (None, ["schema"])
    ):
        _compare(path, data, max_rows=cap, columns=columns, metrics=metrics, **options)


@pytest.mark.parametrize(
    ("data", "rows", "key", "options"),
    [
        (b"comment\nhello, world\nfoo, bar\nbaz\n", 3, "comment", {}),
        (b"a,b\n1,2\n3\n4,5,6\n", 3, "a", {}),
        (b"a,b\n1,2\n3\n", 2, "a", {"csv_flexible": False}),
        (b'a,b\n1,"oops\n2,3\n', 1, "b", {}),
        (b'a,b\n1,"oops\n2,3\n', 1, "b", {"csv_flexible": False}),
        (b"\xef\xbb\xbfa;b\n1;x\n", 1, "a", {}),
        (b"a,b\n1,\x80\n2,caf\xe9\n", 2, "b", {"encoding": "windows-1252"}),
        (b"\na,b\n\n1,2\n\n", 1, "a", {}),
        (b"a,b\n", 0, "a", {}),
        (b"", 0, "a", {}),
        (b"a~b\nx~1\ny~2\n", 2, "b", {"csv_delimiter": "~"}),
    ],
    ids=[
        "comment",
        "ragged",
        "strict",
        "quote",
        "strict-quote",
        "bom",
        "encoding",
        "blank",
        "header",
        "empty",
        "delimiter",
    ],
)
def test_csv(tmp_path: Path, data, rows, key, options):
    _matrix(tmp_path / "input.csv", data, rows, key, **options)


def test_sampling(tmp_path):
    data = b"a,b\n" + b"".join(f"{i},{i if i % 11 else 'NA'}\n".encode() for i in range(11011))
    _matrix(tmp_path / "input.csv", data, 11011, "b")


@pytest.mark.parametrize("fmt", ["json", "jsonl"])
@pytest.mark.parametrize("policy", ["skip", "strict"])
@pytest.mark.parametrize(
    "middle", [b"bad", b"42", b'{"a":18446744073709551616}', b'{"a":NaN}', b'{"a":[1,2]}']
)
def test_json(tmp_path, fmt, policy, middle):
    records = [b'{"a":1}', middle, b'{"a":2,"late":{"x":1}}']
    data = b"[" + b",".join(records) + b"]" if fmt == "json" else b"\n".join(records)
    rows = (
        3
        if middle.startswith(b'{"a":[')
        else (1 if fmt == "json" and middle in (b"bad", b'{"a":NaN}') else 2)
    )
    _matrix(tmp_path / f"input.{fmt}", data, rows, "a", jsonl_on_error=policy)


def test_empty_array(tmp_path):
    _matrix(tmp_path / "input.json", b"[]", 0, "a")


def test_parquet(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    buffer = io.BytesIO()
    pq.write_table(pa.table({"a": [1, None, 3], "b": ["x", "y", "z"]}), buffer)
    _matrix(tmp_path / "input.parquet", buffer.getvalue(), 3, "a", content_digest=True)


@pytest.mark.parametrize("wrap", [bytes, bytearray, memoryview, io.BytesIO])
def test_controls(wrap):
    events = []
    report = dp.profile(
        wrap(b"a\n1\n2\n"),
        format="csv",
        memory_limit_mb=8,
        csv_flexible=True,
        stop_condition=dp.StopCondition.max_rows(1),
        content_digest=False,
        progress_interval_ms=0,
        on_progress=events.append,
        source_version="v",
    )
    assert report.rows == 1
    assert report.source_identity == {"version": "v"}
    assert len(events) >= 2


def test_column_document():
    data = b'{"a":[1,2],"b":[3,4]}'
    assert dp.profile(data, format="json").rows == 2
    zero = dp.profile(data, format="json", max_rows=0)
    assert zero.rows == 0 and list(zero.column_profiles) == ["a", "b"]


@pytest.mark.parametrize(
    ("data", "line", "column"),
    [
        (b'[{"v":1},{"v":2},{"v":3},{"v":inf},{"v":5}]', 1, 31),
        (b'\n\n[{"v":1},\n  {"v":inf}]', 4, 8),
        ('[{"v":"\u00e9\u00e9"},{"v":inf}]'.encode(), 1, 18),
        (b'[{"v":1},\n 1.2.3]', 2, 5),
        (b'[{"v":1},{"v":', 1, 14),
        (b'\n {"v":\n inf}', 3, 2),
        (b'\xef\xbb\xbf{"v":inf}', 1, 6),
    ],
)
def test_strict_json_names_the_place_in_the_document(tmp_path, data, line, column):
    path = tmp_path / "input.json"
    path.write_bytes(data)
    for source, options in ((path, {}), (data, {"format": "json"})):
        with pytest.raises(ValueError, match=f"at line {line} column {column}\\b"):
            dp.profile(source, jsonl_on_error="strict", **options)
