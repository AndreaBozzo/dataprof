"""Execution controls take effect, and execution metadata tells the truth (#460).

Two promises, checked across the synchronous entry points:

1. ``memory_limit_mb`` reaches the engine that does the work. It was
   previously accepted and dropped, so a resource control could be silently
   ineffective.
2. ``rows``, ``bytes_consumed``, ``source_exhausted`` and ``truncation_reason``
   agree with each other. These four fields are how an agent or quality gate
   tells a complete profile from a bounded one, so they must never contradict.

Row caps are hard caps. Byte caps are checked after each decoded batch, so
``bytes_consumed`` may exceed the cap by one batch.

Run after building the extension:
    maturin develop
    pytest python/tests/test_execution_controls.py -v
"""

from __future__ import annotations

from pathlib import Path

import dataprof as dp
import pytest


def _write_csv(tmp_path: Path, rows: int) -> str:
    target = tmp_path / "data.csv"
    lines = ["id,name,value,category,ts"]
    lines += [f"{i},name_{i},{i * 3},cat_{i % 7},2026-01-{(i % 28) + 1:02d}" for i in range(rows)]
    target.write_text("\n".join(lines) + "\n")
    return str(target)


def _csv_bytes(rows: int) -> bytes:
    body = "".join(f"{i},name_{i},{i * 3}\n" for i in range(rows))
    return ("id,name,value\n" + body).encode()


def _bytes_consumed(report) -> int:
    return report.to_dict()["execution"].get("bytes_consumed") or 0


def _assert_consistent(report, source_size: int, label: str) -> None:
    """The invariants every report must satisfy, whatever produced it."""
    assert report.source_exhausted == (report.truncation_reason is None), (
        f"{label}: a truncated scan is exactly a non-exhausted one "
        f"(exhausted={report.source_exhausted}, reason={report.truncation_reason})"
    )
    consumed = _bytes_consumed(report)
    if report.source_exhausted:
        assert consumed == source_size, f"{label}: an exhausted source consumed all its bytes"
    else:
        assert 0 < consumed <= source_size, f"{label}: consumed {consumed} of {source_size}"
    if report.rows > 0:
        assert consumed > 0, f"{label}: {report.rows} rows were read from 0 bytes"


# --- Controls are not decorative --------------------------------------------


def test_multiline_record_crossing_chunk_boundary_stays_one_row(tmp_path):
    path = tmp_path / "multiline.csv"
    long_value = "x" * 65_490
    path.write_text(f'id,bio\n1,"{long_value}\ncontinued"\n2,plain\n', encoding="utf-8")

    report = dp.profile(str(path))

    assert report.rows == 2
    assert list(report) == ["id", "bio"]
    assert report.ragged_row_count == 0
    _assert_consistent(report, path.stat().st_size, "multiline record")


def test_memory_limit_reaches_the_engine(tmp_path):
    path = _write_csv(tmp_path, 20_000)
    size = Path(path).stat().st_size

    tight = dp.profile(path, memory_limit_mb=1)
    loose = dp.profile(path, memory_limit_mb=64)

    # The limit bounds retained state; it never drops rows.
    assert tight.rows == loose.rows == 20_000
    _assert_consistent(tight, size, "tight")
    _assert_consistent(loose, size, "loose")


# --- Provenance agrees with what happened -----------------------------------


def test_a_cap_met_on_the_last_row_is_not_a_truncation(tmp_path):
    path = _write_csv(tmp_path, 5_000)
    size = Path(path).stat().st_size

    # The cap equals the row count: it is reached on the row that finishes the
    # source, so nothing was left unread.
    report = dp.profile(path, max_rows=5_000)

    assert report.rows == 5_000
    assert report.source_exhausted, f"complete scan reported {report.truncation_reason}"
    assert report.truncation_reason is None
    _assert_consistent(report, size, "last-row cap")


def test_genuine_early_stop_still_reports_truncation(tmp_path):
    path = _write_csv(tmp_path, 50_000)
    size = Path(path).stat().st_size

    report = dp.profile(path, stop_condition=dp.StopCondition.max_bytes(2048))

    assert report.rows < 50_000
    assert not report.source_exhausted
    assert report.truncation_reason is not None
    assert _bytes_consumed(report) > 0, "a stopped scan must account for the bytes it read"
    _assert_consistent(report, size, "early stop")


@pytest.mark.parametrize("limit", [1, 123, 4999])
def test_row_caps_are_hard_caps(tmp_path, limit):
    path = _write_csv(tmp_path, 5_000)
    size = Path(path).stat().st_size

    report = dp.profile(path, stop_condition=dp.StopCondition.max_rows(limit))

    assert report.rows == limit, "max_rows must be exact, not approximate"
    _assert_consistent(report, size, f"max_rows({limit})")


# ---------------------------------------------------------------------------
# A cap of zero rows (#541)
# ---------------------------------------------------------------------------
#
# ``max_rows=0`` is the boundary where the two promises above meet: it must read
# no rows, and it must say the source was cut short. Both halves were broken,
# differently per path. The CSV and async readers checked the cap *after*
# processing a row, so a cap of zero returned one row — every positive cap was
# exact, which is why this hid. The JSON file path counted the truncation
# correctly and then dropped it, returning a report indistinguishable from a
# complete profile of an empty source.


def _json_fixtures(tmp_path: Path) -> dict[str, tuple[Path, bytes, str]]:
    """The same two records in each shape, plus the single-object document."""
    shapes = {
        "csv": ("data.csv", b"x\n1\n2\n", "csv"),
        "jsonl": ("data.jsonl", b'{"x":1}\n{"x":2}\n', "jsonl"),
        "json array": ("array.json", b'[{"x":1},{"x":2}]', "json"),
        # One record, so "nothing was read" is unambiguous rather than partial.
        "json object": ("object.json", b'{"x":1}', "json"),
    }
    out = {}
    for label, (name, payload, fmt) in shapes.items():
        path = tmp_path / name
        path.write_bytes(payload)
        out[label] = (path, payload, fmt)
    return out


@pytest.mark.parametrize("label", ["csv", "jsonl", "json array", "json object"])
def test_max_rows_zero_reads_nothing_and_says_so(label, tmp_path):
    path, payload, fmt = _json_fixtures(tmp_path)[label]

    for transport, report in [
        ("file", dp.profile(path, max_rows=0)),
        ("bytes", dp.profile(payload, format=fmt, max_rows=0)),
    ]:
        assert report.rows == 0, f"{label} {transport}: a cap of zero is a hard cap"
        assert report.truncation_reason == "max_rows(0)", (
            f"{label} {transport}: a scan cut short before the first record must say so, "
            f"got {report.truncation_reason!r}"
        )
        assert not report.source_exhausted, f"{label} {transport}: records remained unread"


def test_max_rows_zero_on_parquet_reads_nothing_and_says_so(tmp_path):
    pa = pytest.importorskip("pyarrow", reason="pyarrow writes the fixture")
    pq = pytest.importorskip("pyarrow.parquet", reason="pyarrow writes the fixture")

    path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"x": [1, 2]}), path)

    report = dp.profile(path, max_rows=0)
    assert report.rows == 0
    assert report.truncation_reason == "max_rows(0)"


@pytest.mark.parametrize(
    ("label", "name", "payload"),
    [
        ("csv header only", "empty.csv", b"x\n"),
        ("jsonl no records", "empty.jsonl", b""),
        ("json empty array", "empty.json", b"[]"),
    ],
)
def test_an_empty_source_is_not_a_truncated_one(label, name, payload, tmp_path):
    # The counterpart that makes the assertion above meaningful: reporting
    # truncation unconditionally would satisfy those tests and lie here.
    path = tmp_path / name
    path.write_bytes(payload)

    report = dp.profile(path, max_rows=0)
    assert report.rows == 0
    assert report.truncation_reason is None, (
        f"{label}: nothing was left unread, so nothing was truncated"
    )


def test_max_rows_zero_still_reports_the_bytes_it_read(tmp_path):
    # Stopping before the first row does not mean nothing was read: a chunk came
    # off disk to discover the cap was already met. Reporting zero bytes here
    # would contradict `source_exhausted=False` — a scan that stopped early
    # having read nothing at all — which is exactly the contradiction
    # `_assert_consistent` exists to catch.
    rows = 500
    path = Path(_write_csv(tmp_path, rows))
    size = path.stat().st_size

    report = dp.profile(path, max_rows=0)

    assert report.rows == 0
    _assert_consistent(report, size, "max_rows=0")


@pytest.mark.parametrize("cap", [1, 2, 5, 9])
def test_positive_caps_are_unchanged(cap, tmp_path):
    # The zero fix must not shift any other cap by one in either direction.
    rows = 5
    csv_path = Path(_write_csv(tmp_path, rows))
    jsonl_path = tmp_path / "data.jsonl"
    jsonl_path.write_bytes(b"".join(b'{"x":%d}\n' % i for i in range(rows)))

    expected = min(cap, rows)
    assert dp.profile(csv_path, max_rows=cap).rows == expected
    assert dp.profile(jsonl_path, max_rows=cap).rows == expected
