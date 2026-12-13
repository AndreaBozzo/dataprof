"""Logical record counts. Rust twin: tests/it/row_estimation.rs."""

from pathlib import Path

import dataprof as dp


def fixtures():
    return {
        "growing": ("a,b\n" + "".join(f"{i},{i * 2}\n" for i in range(200_000)), 200_000),
        "quoted": (
            "id,note\n" + "".join(f'{i},"{"x" * 400}\nline two {i}"\n' for i in range(30_000)),
            30_000,
        ),
        "short": ("value\n" + "123456789\n" * 20_000, 20_000),
        "wide": ("value\n" + ("7" * 100 + "\n") * 20_000, 20_000),
    }


def test_schema_pack_counts_logical_records_exactly(tmp_path: Path):
    wrong = []
    for case, (text, expected) in fixtures().items():
        path = tmp_path / f"{case}.csv"
        path.write_bytes(text.encode())
        report = dp.profile(path, metrics=["schema"])
        if report.rows != expected or not report.source_exhausted:
            wrong.append(f"{case}: {report.rows}, expected exact {expected}")
    assert not wrong, "\n".join(wrong)
