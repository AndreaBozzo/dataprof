"""Baseline rule for content that stopped changing, ``max_unchanged_days`` (#1546).

``tests/it/unchanged_content_gate.rs`` is the Rust twin and covers what counts
as the same content. Here: the input routes, ``check()`` and
``for_promotion()``, and ``python -m dataprof.check`` with ``--promote``.
"""

from __future__ import annotations

import io
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dataprof.check import __main__ as entrypoint

ROWS = {"code": ["A", "B", "C"], "amount": [1, 2, 3]}
CHANGED = {"code": ["A", "B", "C"], "amount": [1, 2, 4]}


def _csv(rows: dict[str, list[Any]]) -> str:
    body = "".join(f"{c},{a}\n" for c, a in zip(rows["code"], rows["amount"], strict=True))
    return "code,amount\n" + body


def _records(rows: dict[str, list[Any]]) -> list[dict[str, Any]]:
    return [dict(zip(rows, values, strict=True)) for values in zip(*rows.values(), strict=True)]


def _jsonl(rows: dict[str, list[Any]]) -> str:
    return "".join(json.dumps(record) + "\n" for record in _records(rows))


def _text_file(tmp: Path, suffix: str, text: str) -> Path:
    path = tmp / f"source{suffix}"
    path.write_text(text, encoding="utf-8")
    return path


def _parquet_file(tmp: Path, rows: dict[str, list[Any]]) -> Path:
    path = tmp / "source.parquet"
    pq.write_table(pa.table(rows), path)
    return path


ROUTES: dict[str, Callable[[Path, dict[str, list[Any]]], tuple[Any, dict[str, Any]]]] = {
    "csv file": lambda tmp, rows: (_text_file(tmp, ".csv", _csv(rows)), {}),
    "csv file, no digest": lambda tmp, rows: (
        _text_file(tmp, ".csv", _csv(rows)),
        {"content_digest": False},
    ),
    "jsonl file": lambda tmp, rows: (
        _text_file(tmp, ".jsonl", _jsonl(rows)),
        {"content_digest": False},
    ),
    "json file": lambda tmp, rows: (
        _text_file(tmp, ".json", json.dumps(_records(rows))),
        {"content_digest": False},
    ),
    "parquet file": lambda tmp, rows: (_parquet_file(tmp, rows), {}),
    "csv bytes": lambda tmp, rows: (io.BytesIO(_csv(rows).encode()), {"format": "csv"}),
    "dict": lambda tmp, rows: (rows, {}),
    "records": lambda tmp, rows: (_records(rows), {}),
    "pandas": lambda tmp, rows: (pd.DataFrame(rows), {}),
    "polars": lambda tmp, rows: (pl.DataFrame(rows), {}),
    "arrow table": lambda tmp, rows: (pa.table(rows), {}),
}


def _profile(route: str, tmp: Path, rows: dict[str, list[Any]], on: str) -> dp.ProfileReport:
    source, options = ROUTES[route](tmp, rows)
    return dp.profile(source, reference_date=on, **options)


def _seen(report: dp.ProfileReport) -> Any:
    return json.loads(report.to_json())["content_seen"]


def test_every_route_gives_the_same_verdict(tmp_path: Path) -> None:
    wrong = []
    for route in ROUTES:
        baseline = _profile(route, tmp_path, ROWS, "2026-06-01")
        if _seen(baseline) != {"first": "2026-06-01", "last": "2026-06-01"}:
            wrong.append((route, "content_seen", _seen(baseline)))
        for rows, status, observed, first in (
            (ROWS, "failed", 19, "2026-06-01"),
            (CHANGED, "passed", 0, "2026-06-20"),
        ):
            current = _profile(route, tmp_path, rows, "2026-06-20")
            (check,) = current.check(baseline=baseline, max_unchanged_days=10).checks
            found = (check.code, check.status, check.observed)
            if found != ("max_unchanged_days", status, observed):
                wrong.append((route, found, check.message))
            promoted = _seen(current.for_promotion(baseline))
            if promoted != {"first": first, "last": "2026-06-20"}:
                wrong.append((route, "promoted", promoted))
    assert not wrong, wrong


def test_one_route_reads_the_content_another_wrote(tmp_path: Path) -> None:
    baseline = _profile("arrow table", tmp_path, ROWS, "2026-06-01")
    current = _profile("csv file", tmp_path, ROWS, "2026-06-20")
    (check,) = current.check(baseline=baseline, max_unchanged_days=10).checks
    assert (check.status, check.observed) == ("failed", 19)


def test_flat_summary_baseline_decides_only_a_change(tmp_path: Path) -> None:
    baseline = dp.ProfileReport.from_dict(
        _profile("csv file", tmp_path, ROWS, "2026-06-01").to_dict()
    )
    same = _profile("csv file", tmp_path, ROWS, "2026-06-20")
    (check,) = same.check(baseline=baseline, max_unchanged_days=10).checks
    assert check.reason == {"reason": "not_in_baseline"}
    changed = _profile("csv file", tmp_path, CHANGED, "2026-06-20")
    assert changed.check(baseline=baseline, max_unchanged_days=10).passed


@pytest.mark.parametrize("limit", [-1, 1.5, True, "3", {"*": 3}, 1 << 32])
def test_the_limit_is_a_whole_number_of_days(tmp_path: Path, limit: Any) -> None:
    report = _profile("csv file", tmp_path, ROWS, "2026-06-01")
    with pytest.raises(ValueError, match="max_unchanged_days must be a whole number of days"):
        report.check(baseline=report, max_unchanged_days=limit)
    with pytest.raises(ValueError, match="needs a baseline"):
        report.check(max_unchanged_days=1)


@pytest.mark.parametrize("from_policy_file", [False, True])
def test_the_command_line_fails_a_frozen_file_across_promotions(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], from_policy_file: bool
) -> None:
    accepted = tmp_path / "accepted.json"
    source = _text_file(tmp_path, ".csv", _csv(ROWS))
    rule = ["--max-unchanged-days", "2"]
    if from_policy_file:
        policy = tmp_path / "policy.json"
        policy.write_text(json.dumps({"max_unchanged_days": 2}), encoding="utf-8")
        rule = ["--policy", str(policy)]

    def run(on: str) -> int:
        code = entrypoint.main(
            [str(source), *rule, "--baseline", str(accepted), "--promote", str(accepted)]
            + ["--allow-missing-baseline", "--reference-date", on]
        )
        capsys.readouterr()
        return code

    def first() -> str:
        return json.loads(accepted.read_text(encoding="utf-8"))["content_seen"]["first"]

    assert [run("2026-06-01"), run("2026-06-02"), run("2026-06-03")] == [0, 0, 0]
    assert first() == "2026-06-01"
    assert run("2026-06-04") == 1
    _text_file(tmp_path, ".csv", _csv(CHANGED))
    assert run("2026-06-04") == 0
    assert first() == "2026-06-04"
