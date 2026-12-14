"""Serialized metrics for the same population across input routes (#1556)."""

from pathlib import Path

import dataprof as dp
import pyarrow as pa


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
