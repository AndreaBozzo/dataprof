"""Columnar input is profiled on several threads (#1672).

``threads=`` limits them on every input path, changes nothing in the report and
is not recorded in it. ``tests/it/scan_threads.rs`` is the Rust twin, with the
wider set of options and sources.
"""

from __future__ import annotations

import json
import multiprocessing
import sys
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

ROWS = 20_000


def _cells() -> dict[str, list[Any]]:
    return {
        "id": list(range(ROWS)),
        "day": [
            f"{i % 12 + 1:02}/{(i % 28 if i > 9_000 else i % 12) + 1:02}/2024" for i in range(ROWS)
        ],
        "amount": [None if i % 9 == 0 else i / 8 for i in range(ROWS)],
        "email": [f"user{i}@example.com" for i in range(ROWS)],
    }


@pytest.fixture(scope="module")
def csv(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("threads") / "orders.csv"
    cells = _cells()
    lines = [",".join(cells)]
    lines += [
        ",".join("" if v is None else str(v) for v in row)
        for row in zip(*cells.values(), strict=True)
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _stable(report: dp.ProfileReport) -> dict[str, Any]:
    document = json.loads(report.to_json())
    for key in ("id", "timestamp"):
        del document[key]
    for key in ("scan_time_ms", "throughput_rows_sec", "memory_peak_mb"):
        document["execution"].pop(key, None)
    return document


def test_the_report_is_the_same_on_every_route(csv: Path) -> None:
    routes: dict[str, tuple[Any, dict[str, Any]]] = {
        "CSV file": (csv, {}),
        "CSV bytes": (csv.read_bytes(), {"format": "csv"}),
        "dict": (_cells(), {}),
    }
    try:
        import pyarrow as pa
    except ImportError:
        pass
    else:
        routes["Arrow table"] = (pa.table(_cells()), {})
    for name, (source, extra) in routes.items():
        default = _stable(dp.profile(source, **extra))
        for threads in (1, 2, 8):
            limited = _stable(dp.profile(source, threads=threads, **extra))
            assert limited == default, f"{name}, {threads} threads"
    assert _stable(dp.profile_file(csv, threads=2)) == _stable(dp.profile_file(csv))
    assert _stable(dp.Profiler().threads(2).profile(csv)) == _stable(dp.profile(csv))


def test_the_option_reaches_the_native_side_and_refuses_zero(csv: Path) -> None:
    config = dp._dataprof.ProfilerConfig
    assert config(threads=3).threads == 3
    assert config().threads is None
    sources: list[tuple[Any, dict[str, Any]]] = [
        (csv, {}),
        ({"a": [1]}, {}),
        (b"a\n1\n", {"format": "csv"}),
    ]
    for source, extra in sources:
        with pytest.raises(ValueError, match="threads must be at least 1"):
            dp.profile(source, threads=0, **extra)
    with pytest.raises(ValueError, match="threads must be an integer"):
        dp.profile({"a": [1]}, threads=-1)


def _rows_in_child(path: str, queue: Any) -> None:
    queue.put(dp.profile(path, threads=4).rows)


@pytest.mark.skipif(sys.platform != "linux", reason="only Linux forks safely")
def test_a_forked_child_can_profile_after_its_parent(csv: Path) -> None:
    """No thread outlives a scan, so a fork does not lose one that it needs."""
    assert dp.profile(csv, threads=4).rows == ROWS
    context: Any = multiprocessing.get_context("fork")
    queue = context.Queue()
    child = context.Process(target=_rows_in_child, args=(str(csv), queue))
    child.start()
    try:
        assert queue.get(timeout=60) == ROWS
    finally:
        child.join(timeout=10)
        if child.is_alive():
            child.kill()
