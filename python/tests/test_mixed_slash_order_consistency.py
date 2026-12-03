"""Mixed slash-date order fails consistency (#1451).

When a column mixes forced day-first (``13/02/2026``) and forced month-first
(``02/13/2026``) slash dates, ``slash_date_order`` reports ``"mixed"`` and the
forced values contradicting the majority forced order (ties broken in favor of
day-first) fail inside ``mixed_date_formats`` on every route, with identical
serialized numbers.

``tests/it/mixed_slash_order_consistency.rs`` is the Rust twin.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

try:
    import dataprof as dp
    from dataprof import _dataprof
except ImportError:
    pytest.skip(
        "dataprof native extension not built. Run: maturin develop",
        allow_module_level=True,
    )

COL = "d"
EXAMPLE_VALUES = ["13/02/2026"] * 9 + ["02/13/2026"]

Route = Callable[[str, list[str]], Any]


def _csv_text(values: list[str]) -> str:
    return "\n".join([COL, *values]) + "\n"


def _routes(tmp_path: Path) -> dict[str, Route]:
    """Every synchronous Python input route profiling one string column."""

    def csv_file(engine: str) -> Route:
        def run(label: str, values: list[str]) -> Any:
            path = tmp_path / f"{label}-{engine}.csv"
            path.write_text(_csv_text(values), encoding="utf-8")
            return dp.profile(str(path), engine=engine)

        return run

    def csv_bytes(label: str, values: list[str]) -> Any:
        return dp.profile(_csv_text(values).encode("utf-8"), format="csv")

    def json_file(label: str, values: list[str]) -> Any:
        path = tmp_path / f"{label}.json"
        path.write_text(json.dumps([{COL: v} for v in values]), encoding="utf-8")
        return dp.profile(str(path))

    def jsonl_file(label: str, values: list[str]) -> Any:
        path = tmp_path / f"{label}.jsonl"
        path.write_text(
            "\n".join(json.dumps({COL: v}) for v in values) + "\n",
            encoding="utf-8",
        )
        return dp.profile(str(path))

    def parquet_file(label: str, values: list[str]) -> Any:
        import pyarrow as pa
        import pyarrow.parquet as pq

        path = tmp_path / f"{label}.parquet"
        pq.write_table(pa.table({COL: pa.array(values, pa.string())}), path)
        return dp.profile(str(path))

    def arrow_table(label: str, values: list[str]) -> Any:
        import pyarrow as pa

        return dp.profile(pa.table({COL: pa.array(values, pa.string())}))

    def arrow_record_batches(label: str, values: list[str]) -> Any:
        import pyarrow as pa

        mid = len(values) // 2
        schema = pa.schema([(COL, pa.string())])
        batches = [
            pa.record_batch([pa.array(values[:mid], pa.string())], schema=schema),
            pa.record_batch([pa.array(values[mid:], pa.string())], schema=schema),
        ]
        reader = pa.RecordBatchReader.from_batches(schema, batches)
        return dp.profile(reader)

    def pandas_df(label: str, values: list[str]) -> Any:
        import pandas as pd

        return dp.profile(pd.DataFrame({COL: values}))

    def polars_df(label: str, values: list[str]) -> Any:
        import polars as pl

        return dp.profile(pl.DataFrame({COL: values}))

    routes: dict[str, Route] = {
        "csv_auto": csv_file("auto"),
        "csv_incremental": csv_file("incremental"),
        "csv_columnar": csv_file("columnar"),
        "csv_bytes": csv_bytes,
        "json": json_file,
        "jsonl": jsonl_file,
        "dict": lambda label, values: dp.profile({COL: values}),
        "rows": lambda label, values: dp.profile([{COL: v} for v in values]),
    }
    optional = {
        "parquet": ("pyarrow", parquet_file),
        "arrow_table": ("pyarrow", arrow_table),
        "arrow_record_batches": ("pyarrow", arrow_record_batches),
        "pandas": ("pandas", pandas_df),
        "polars": ("polars", polars_df),
    }
    for label, (module, route) in optional.items():
        if importlib.util.find_spec(module) is not None:
            routes[label] = route
    return routes


def _find_entry(entries: list[dict[str, Any]], component: str) -> dict[str, Any] | None:
    return next(
        (e for e in entries if e["component"] == component and e["column"] == COL),
        None,
    )


def _check_example_report(label: str, report: dp.ProfileReport) -> list[str]:
    wrong: list[str] = []
    summary = report.to_dict()
    canonical = json.loads(report.to_json())

    # Canonical Rust dialect checks.
    stats = canonical["column_profiles"][0]["stats"]["DateTime"]
    if stats.get("slash_date_order") != "mixed":
        wrong.append(f"[{label}] canonical slash_date_order={stats.get('slash_date_order')!r}")
    if canonical["metric_semantics"].get("slash_date_consistency") != "majority_order":
        wrong.append(f"[{label}] canonical metric_semantics={canonical['metric_semantics']!r}")
    if canonical["quality"]["scores"]["dimension_scores"]["consistency"] != 90.0:
        wrong.append(
            f"[{label}] canonical consistency="
            f"{canonical['quality']['scores']['dimension_scores']['consistency']!r}"
        )

    # Flat Python summary dialect checks.
    if (report.metric_semantics or {}).get("slash_date_consistency") != "majority_order":
        wrong.append(f"[{label}] python metric_semantics={report.metric_semantics!r}")
    q = summary["quality"]
    if q["dimension_scores"]["consistency"] != 90.0:
        wrong.append(f"[{label}] summary consistency={q['dimension_scores']['consistency']!r}")
    c = q["consistency"]
    if (c["format_violations"], c["values_checked"]) != (1, 10):
        wrong.append(
            f"[{label}] format_violations={c['format_violations']} of {c['values_checked']}"
        )
    mdf = _find_entry(c["contributions"], "mixed_date_formats")
    if mdf != {
        "column": COL,
        "component": "mixed_date_formats",
        "checked": 10,
        "failing": 1,
        "scored": True,
        "rule": {
            "dominant_format": "DD/MM/YYYY",
            "dominant_slash_order": "day_first",
        },
        "coverage": "complete",
    }:
        wrong.append(f"[{label}] mixed_date_formats={mdf!r}")
    inv = _find_entry(c["contributions"], "invalid_dates")
    if inv is None or (inv["checked"], inv["failing"]) != (10, 0):
        wrong.append(f"[{label}] invalid_dates={inv!r}")

    # Explain names the column, failing count, and majority order.
    explanation = report.explain("consistency")
    expected_line = "d, 1 of 10 dates in a minority format (majority day-first order)"
    if expected_line not in explanation:
        wrong.append(f"[{label}] explain('consistency') missing {expected_line!r}: {explanation!r}")

    return wrong


def test_example_column_fails_1_of_10_on_every_sync_route(tmp_path: Path) -> None:
    wrong: list[str] = []
    first_snapshot: tuple[str, dict[str, Any]] | None = None

    for label, route in _routes(tmp_path).items():
        report = route("example", EXAMPLE_VALUES)
        wrong.extend(_check_example_report(label, report))

        summary = report.to_dict()
        snapshot = {
            "consistency_score": summary["quality"]["dimension_scores"]["consistency"],
            "consistency": summary["quality"]["consistency"],
            "slash_date_consistency": summary["metric_semantics"]["slash_date_consistency"],
        }
        if first_snapshot is None:
            first_snapshot = (label, snapshot)
        elif snapshot != first_snapshot[1]:
            wrong.append(
                f"[{label}] summary disagreed with [{first_snapshot[0]}]: "
                f"{snapshot!r} != {first_snapshot[1]!r}"
            )

    assert not wrong, "\n".join(wrong)


def test_async_file_and_sqlite_routes(tmp_path: Path) -> None:
    """Async file route (and SQLite when compiled with database/sqlite)."""
    wrong: list[str] = []
    csv_path = tmp_path / "async_example.csv"
    csv_path.write_text(_csv_text(EXAMPLE_VALUES), encoding="utf-8")

    async def _run_async() -> list[tuple[str, dp.ProfileReport]]:
        out: list[tuple[str, dp.ProfileReport]] = []
        out.append(("async_file", await dp.asyncio.profile_file(str(csv_path))))
        out.append(
            (
                "async_bytes",
                await dp.asyncio.profile_bytes(
                    _csv_text(EXAMPLE_VALUES).encode("utf-8"), format="csv"
                ),
            )
        )

        # The database bindings can be compiled without the SQLite connector.
        if not _dataprof._compiled_capabilities["sqlite"]:
            return out
        from dataprof._dataprof import analyze_database_async

        db_path = tmp_path / "slash_consistency.db"
        conn = sqlite3.connect(db_path)
        try:
            conn.execute(f"CREATE TABLE t ({COL} TEXT)")
            conn.executemany(
                f"INSERT INTO t ({COL}) VALUES (?)",
                [(v,) for v in EXAMPLE_VALUES],
            )
            conn.commit()
        finally:
            conn.close()

        rust_report = await analyze_database_async(str(db_path), f"SELECT {COL} FROM t")
        out.append(("sqlite", dp.ProfileReport(rust_report)))
        return out

    for label, report in asyncio.run(_run_async()):
        wrong.extend(_check_example_report(label, report))

    assert not wrong, "\n".join(wrong)


def test_majority_tie_ambiguous_non_mixed_and_no_double_counting() -> None:
    cases = [
        (
            "month_first majority + ambiguous",
            ["02/13/2026"] * 7 + ["13/02/2026"] * 2 + ["03/04/2026"],
            2,
            10,
            80.0,
            "MM/DD/YYYY",
            "month_first",
        ),
        (
            "equal forced counts: month_first fails",
            ["13/02/2026"] * 5 + ["02/13/2026"] * 5,
            5,
            10,
            50.0,
            "DD/MM/YYYY",
            "day_first",
        ),
        (
            "ambiguous only",
            ["03/04/2026", "05/06/2026", "01/02/2026", "11/12/2026"],
            0,
            4,
            100.0,
            "DD/MM/YYYY",
            None,
        ),
        (
            "only day_first",
            ["13/02/2026", "25/02/2026", "03/04/2026", "05/06/2026"],
            0,
            4,
            100.0,
            "DD/MM/YYYY",
            None,
        ),
        (
            "only month_first",
            ["02/13/2026", "02/25/2026", "03/04/2026", "05/06/2026"],
            0,
            4,
            100.0,
            "MM/DD/YYYY",
            None,
        ),
        (
            "iso dominant + mixed slash minority (no double counting)",
            ["2026-02-01"] * 7 + ["13/02/2026"] * 2 + ["02/13/2026"],
            3,
            10,
            70.0,
            "YYYY-MM-DD",
            None,
        ),
        (
            "slash dominant + iso minority",
            ["13/02/2026"] * 6 + ["02/13/2026"] * 2 + ["2026-02-01"] * 2,
            4,
            10,
            60.0,
            "DD/MM/YYYY",
            "day_first",
        ),
        (
            "slash datetimes with seconds",
            ["13/02/2026 10:30:00"] * 9 + ["02/13/2026 10:30:00"],
            1,
            10,
            90.0,
            None,
            "day_first",
        ),
    ]

    wrong: list[str] = []
    for label, values, exp_failing, exp_checked, exp_score, exp_fmt, exp_order in cases:
        report = dp.profile({COL: values})
        q = report.to_dict()["quality"]
        c = q["consistency"]
        score = q["dimension_scores"]["consistency"]
        mdf = _find_entry(c["contributions"], "mixed_date_formats")
        if score != exp_score or c["format_violations"] != exp_failing:
            wrong.append(
                f"[{label}] score={score!r} (exp {exp_score}), "
                f"violations={c['format_violations']} (exp {exp_failing})"
            )
        if mdf is None:
            wrong.append(f"[{label}] missing mixed_date_formats")
            continue
        if (mdf["checked"], mdf["failing"]) != (exp_checked, exp_failing):
            wrong.append(f"[{label}] mdf={mdf!r}")
        if mdf["rule"].get("dominant_format") != exp_fmt:
            wrong.append(
                f"[{label}] dominant_format={mdf['rule'].get('dominant_format')!r} "
                f"(exp {exp_fmt!r})"
            )
        if mdf["rule"].get("dominant_slash_order") != exp_order:
            wrong.append(
                f"[{label}] dominant_slash_order={mdf['rule'].get('dominant_slash_order')!r} "
                f"(exp {exp_order!r})"
            )

    assert not wrong, "\n".join(wrong)


@pytest.mark.parametrize(
    "values",
    [
        ["13/2/5", "2/13/7", "14/3/9", "3/15/2"],
        ["13/02/26", "02/13/26", "14/03/26", "03/15/26"],
    ],
    ids=["codes", "two_digit_years"],
)
def test_values_without_a_four_digit_year_are_not_mixed_dates(
    values: list[str], tmp_path: Path
) -> None:
    wrong = {}
    for label, route in _routes(tmp_path).items():
        score = route(label, values).to_dict()["quality"]["dimension_scores"]["consistency"]
        if score != 100.0:
            wrong[label] = score
    assert not wrong


def test_invalid_dates_stay_separate_and_gate_and_legacy_baseline(tmp_path: Path) -> None:
    # Invalid date stays in invalid_dates, contradicting slash in mixed_date_formats.
    mixed_plus_invalid = dp.profile({COL: ["13/02/2026"] * 8 + ["02/13/2026", "99/99/2026"]})
    c = mixed_plus_invalid.to_dict()["quality"]["consistency"]
    mdf = _find_entry(c["contributions"], "mixed_date_formats")
    inv = _find_entry(c["contributions"], "invalid_dates")
    assert mdf is not None and (mdf["checked"], mdf["failing"]) == (10, 1)
    assert inv is not None and (inv["checked"], inv["failing"]) == (10, 1)
    assert c["format_violations"] == 2
    assert mixed_plus_invalid.to_dict()["quality"]["dimension_scores"]["consistency"] == 80.0

    # Gate names the failing values and majority order.
    report = dp.profile({COL: EXAMPLE_VALUES})
    gate = report.check(min_dimension_scores={"consistency": 95.0})
    assert gate.verdict == "fail"
    assert (
        "d, 1 of 10 dates in a minority format (majority day-first order)" in gate.checks[0].message
    )

    # Legacy baseline (missing slash_date_consistency, consistency=100) is
    # reported as definition_not_comparable, not as a score drop.
    legacy_doc = json.loads(report.to_json())
    assert legacy_doc["metric_semantics"].pop("slash_date_consistency") == "majority_order"
    legacy_doc["quality"]["scores"]["dimension_scores"]["consistency"] = 100.0
    legacy_doc["quality"]["scores"]["overall_score"] = 100.0
    legacy_doc["quality"]["metrics"]["consistency"]["format_violations"] = 0
    legacy = dp.ProfileReport.from_json(json.dumps(legacy_doc))

    delta = legacy.compare(report)
    assert delta["metric_semantics"]["comparable"] is None

    result = report.check(
        baseline=legacy,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"consistency": 0.0, "completeness": 0.0},
    )
    by_dim = {check.dimension: check for check in result.checks}
    for dim in (None, "consistency"):
        check = by_dim[dim]
        assert check.status == "not_evaluated", f"{dim}: {check}"
        assert check.reason == {
            "reason": "definition_not_comparable",
            "definition": "slash_date_consistency",
        }, f"{dim}: {check.reason}"
    assert by_dim["completeness"].status == "passed"
