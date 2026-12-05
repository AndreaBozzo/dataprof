"""Distinct-value ratios divide a column's distinct count by its non-null values (#1050).

Both ``uniqueness_ratio`` and ``high_cardinality_warning`` used to divide by
every row, nulls included, so a nullable column whose non-null values were all
distinct read below 1.0 and stopped raising the high-cardinality warning. A
column with no non-null values has no ratio (``None``) and raises no warning.

``tests/it/distinct_ratio_units.rs`` is the Rust twin.
"""

from __future__ import annotations

import importlib.util
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

try:
    import dataprof as dp
except ImportError:
    pytest.skip(
        "dataprof native extension not built. Run: maturin develop",
        allow_module_level=True,
    )

ROWS = 200

#: Name, ``note`` value per row, expected ``uniqueness_ratio`` and expected
#: ``high_cardinality_warning``. ``bucket`` repeats (``row % 10``) so it raises
#: no high-cardinality warning of its own.
CASES: list[tuple[str, Callable[[int], str | None], float | None, bool]] = [
    ("issue 0 nulls", lambda row: f"n{row}", 1.0, True),
    ("issue 100 nulls", lambda row: f"n{row}" if row >= 100 else None, 1.0, True),
    ("all nulls", lambda row: None, None, False),
    ("repeats among non-null", lambda row: f"n{row % 50}" if row >= 100 else None, 0.5, False),
    (
        "threshold edge at 95%",
        lambda row: f"n{min(row - 100, 94)}" if row >= 100 else None,
        0.95,
        False,
    ),
    (
        "threshold edge just below 95%",
        lambda row: f"n{min(row - 100, 93)}" if row >= 100 else None,
        0.94,
        False,
    ),
    (
        "threshold edge just above 95%",
        lambda row: f"n{min(row - 100, 95)}" if row >= 100 else None,
        0.96,
        True,
    ),
]

Table = dict[str, list[Any]]
Route = Callable[[Table, dict[str, int] | None], Any]


def _rows(table: Table) -> list[dict[str, Any]]:
    return [dict(zip(table, values, strict=True)) for values in zip(*table.values(), strict=True)]


def _write_csv(path: Path, table: Table) -> Path:
    lines = [
        "note,bucket",
        *(f"{row['note'] or ''},{row['bucket']}" for row in _rows(table)),
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _write_json(path: Path, table: Table) -> Path:
    path.write_text(json.dumps(_rows(table)), encoding="utf-8")
    return path


def _write_jsonl(path: Path, table: Table) -> Path:
    path.write_text("\n".join(json.dumps(row) for row in _rows(table)) + "\n", encoding="utf-8")
    return path


def _arrow_table(table: Table) -> Any:
    import pyarrow as pa

    return pa.table(
        {
            "note": pa.array(table["note"], pa.string()),
            "bucket": pa.array(table["bucket"], pa.int64()),
        }
    )


def _write_parquet(path: Path, table: Table) -> Path:
    import pyarrow.parquet as pq

    pq.write_table(_arrow_table(table), path)
    return path


def _profile_routes(tmp_path: Path) -> dict[str, Route]:
    def kwargs(limits: dict[str, int] | None) -> dict[str, Any]:
        return {"unique_count_exact_limits": limits} if limits is not None else {}

    def csv_route(engine: str) -> Route:
        def run(table: Table, limits: dict[str, int] | None) -> Any:
            path = _write_csv(tmp_path / f"{engine}.csv", table)
            return dp.profile(str(path), engine=engine, **kwargs(limits))

        return run

    def json_route(table: Table, limits: dict[str, int] | None) -> Any:
        path = _write_json(tmp_path / "notes.json", table)
        return dp.profile(str(path), **kwargs(limits))

    def jsonl_route(table: Table, limits: dict[str, int] | None) -> Any:
        path = _write_jsonl(tmp_path / "notes.jsonl", table)
        return dp.profile(str(path), **kwargs(limits))

    def parquet_route(table: Table, limits: dict[str, int] | None) -> Any:
        path = _write_parquet(tmp_path / "notes.parquet", table)
        return dp.profile(str(path), **kwargs(limits))

    def pandas_route(table: Table, limits: dict[str, int] | None) -> Any:
        import pandas as pd

        return dp.profile(pd.DataFrame(table), **kwargs(limits))

    def polars_route(table: Table, limits: dict[str, int] | None) -> Any:
        import polars as pl

        return dp.profile(
            pl.DataFrame(table, schema={"note": pl.String, "bucket": pl.Int64}),
            **kwargs(limits),
        )

    routes: dict[str, Route] = {
        "csv_auto": csv_route("auto"),
        "csv_incremental": csv_route("incremental"),
        "csv_columnar": csv_route("columnar"),
        "json": json_route,
        "jsonl": jsonl_route,
        "dict": lambda table, limits: dp.profile(table, **kwargs(limits)),
        "rows": lambda table, limits: dp.profile(_rows(table), **kwargs(limits)),
    }
    optional = {
        "parquet": (("pyarrow",), parquet_route),
        "arrow": (
            ("pyarrow",),
            lambda table, limits: dp.profile(_arrow_table(table), **kwargs(limits)),
        ),
        # The pandas adapter reads through pyarrow.
        "pandas": (("pandas", "pyarrow"), pandas_route),
        "polars": (("polars",), polars_route),
    }
    for label, (modules, route) in optional.items():
        if all(importlib.util.find_spec(module) is not None for module in modules):
            routes[label] = route
    return routes


def _ratio_matches(observed: float | None, expected: float | None, tol: float = 1e-12) -> bool:
    if expected is None:
        return observed is None
    return observed is not None and abs(observed - expected) <= tol


def test_distinct_value_ratios_count_over_non_null_values_on_every_route(tmp_path: Path):
    has_pyarrow = importlib.util.find_spec("pyarrow") is not None
    wrong: list[str] = []

    for name, note_fn, expected_ratio, expected_warning in CASES:
        table: Table = {
            "note": [note_fn(row) for row in range(ROWS)],
            "bucket": [row % 10 for row in range(ROWS)],
        }

        for route, run in _profile_routes(tmp_path).items():
            report = run(table, None)
            col = report["note"]
            if not _ratio_matches(col.uniqueness_ratio, expected_ratio):
                wrong.append(
                    f"[{route}] {name}: ColumnProfile.uniqueness_ratio={col.uniqueness_ratio!r}, "
                    f"want {expected_ratio!r}"
                )

            warning = report.quality.uniqueness["high_cardinality_warning"]
            if warning is not expected_warning:
                wrong.append(
                    f"[{route}] {name}: high_cardinality_warning={warning!r}, "
                    f"want {expected_warning!r}"
                )

            summary = report.to_dict()
            summary_note = next(c for c in summary["columns"] if c["name"] == "note")
            if not _ratio_matches(summary_note["uniqueness_ratio"], expected_ratio, tol=5e-5):
                wrong.append(
                    f"[{route}] {name}: to_dict() uniqueness_ratio="
                    f"{summary_note['uniqueness_ratio']!r}, want {expected_ratio!r}"
                )
            if summary["quality"]["uniqueness"]["high_cardinality_warning"] is not expected_warning:
                wrong.append(
                    f"[{route}] {name}: to_dict() high_cardinality_warning="
                    f"{summary['quality']['uniqueness']['high_cardinality_warning']!r}"
                )
            if (report.metric_semantics or {}).get("distinct_ratio_units") != "non_null_values":
                wrong.append(
                    f"[{route}] {name}: metric_semantics.distinct_ratio_units="
                    f"{(report.metric_semantics or {}).get('distinct_ratio_units')!r}"
                )
            canonical = json.loads(report.to_json())
            if canonical["metric_semantics"].get("distinct_ratio_units") != "non_null_values":
                wrong.append(
                    f"[{route}] {name}: canonical distinct_ratio_units="
                    f"{canonical['metric_semantics'].get('distinct_ratio_units')!r}"
                )

            if has_pyarrow:
                arrow_tbl = report.to_arrow()
                idx = arrow_tbl.column("name").to_pylist().index("note")
                exported_ratio = arrow_tbl.column("uniqueness_ratio").to_pylist()[idx]
                if not _ratio_matches(exported_ratio, expected_ratio, tol=5e-5):
                    wrong.append(
                        f"[{route}:to_arrow] {name}: uniqueness_ratio={exported_ratio!r}, "
                        f"want {expected_ratio!r}"
                    )

        # Direct Rust-to-Arrow profile export (`profiles_to_record_batch`).
        if has_pyarrow:
            import dataprof.interop as interop
            import pyarrow as pa

            csv_path = _write_csv(tmp_path / "direct_export.csv", table)
            pq_path = _write_parquet(tmp_path / "direct_export.parquet", table)
            for export_label, batch_obj in [
                ("analyze_csv_to_arrow", interop.analyze_csv_to_arrow(str(csv_path))),
                ("analyze_parquet_to_arrow", interop.analyze_parquet_to_arrow(str(pq_path))),
            ]:
                batch = pa.record_batch(batch_obj)
                idx = batch.column("column_name").to_pylist().index("note")
                ratio = batch.column("uniqueness_ratio").to_pylist()[idx]
                if not _ratio_matches(ratio, expected_ratio):
                    wrong.append(
                        f"[{export_label}] {name}: uniqueness_ratio={ratio!r}, "
                        f"want {expected_ratio!r}"
                    )

        # `analyze_structure` on CSV, JSON, JSONL (and Parquet has None).
        struct_files = [
            ("structure_csv", _write_csv(tmp_path / "struct.csv", table)),
            ("structure_json", _write_json(tmp_path / "struct.json", table)),
            ("structure_jsonl", _write_jsonl(tmp_path / "struct.jsonl", table)),
        ]
        for label, path in struct_files:
            structure = dp.analyze_structure(str(path))
            col = next(c for c in structure.columns if c.name == "note")
            if not _ratio_matches(col.uniqueness_ratio, expected_ratio):
                wrong.append(
                    f"[{label}] {name}: StructureColumnSummary.uniqueness_ratio="
                    f"{col.uniqueness_ratio!r}, want {expected_ratio!r}"
                )
        if has_pyarrow:
            pq_path = _write_parquet(tmp_path / "struct.parquet", table)
            structure = dp.analyze_structure(str(pq_path))
            col = next(c for c in structure.columns if c.name == "note")
            if col.unique_count is not None or col.uniqueness_ratio is not None:
                wrong.append(
                    f"[structure_parquet] {name}: expected None distinct stats, "
                    f"got count={col.unique_count!r} ratio={col.uniqueness_ratio!r}"
                )

    assert not wrong, "\n".join(wrong)


def test_estimated_distinct_counts_use_non_null_denominator_on_every_route(tmp_path: Path):
    """When HLL estimates ``unique_count``, both the ratio and warning still divide by non-nulls."""
    _, note_fn, _, _ = CASES[1]  # issue 100 nulls
    table: Table = {
        "note": [note_fn(row) for row in range(ROWS)],
        "bucket": [row % 10 for row in range(ROWS)],
    }
    limits = {"note": 50}
    wrong: list[str] = []

    for route, run in _profile_routes(tmp_path).items():
        report = run(table, limits)
        col = report["note"]
        if col.unique_count_is_approximate is not True:
            wrong.append(
                f"[{route}]: expected unique_count_is_approximate=True, "
                f"got {col.unique_count_is_approximate!r}"
            )
            continue
        non_null = col.total_count - col.null_count
        if non_null != 100 or col.unique_count is None:
            wrong.append(
                f"[{route}]: unexpected non_null={non_null} unique_count={col.unique_count!r}"
            )
            continue
        expected_ratio = col.unique_count / non_null
        if not _ratio_matches(col.uniqueness_ratio, expected_ratio):
            wrong.append(
                f"[{route}]: uniqueness_ratio={col.uniqueness_ratio!r} != {expected_ratio!r}"
            )
        expected_warning = expected_ratio > 0.95
        if not expected_warning:
            wrong.append(f"[{route}]: HLL estimate {col.unique_count}/{non_null} <= 0.95")
        warning = report.quality.uniqueness["high_cardinality_warning"]
        if warning is not expected_warning:
            wrong.append(
                f"[{route}]: high_cardinality_warning={warning!r}, want {expected_warning!r}"
            )

    assert not wrong, "\n".join(wrong)


def test_baseline_without_distinct_ratio_units_in_both_report_forms():
    _, note_fn, _, _ = CASES[1]
    table: Table = {
        "note": [note_fn(row) for row in range(ROWS)],
        "bucket": [row % 10 for row in range(ROWS)],
    }
    current = dp.profile(table)
    assert current.metric_semantics is not None
    assert current.metric_semantics["distinct_ratio_units"] == "non_null_values"

    legacy_canonical = json.loads(current.to_json())
    assert legacy_canonical["metric_semantics"].pop("distinct_ratio_units") == "non_null_values"
    canonical_baseline = dp.ProfileReport.from_json(json.dumps(legacy_canonical))
    assert canonical_baseline.metric_semantics is not None
    assert "distinct_ratio_units" not in canonical_baseline.metric_semantics

    legacy_summary = current.to_dict()
    assert legacy_summary["metric_semantics"].pop("distinct_ratio_units") == "non_null_values"
    summary_baseline = dp.ProfileReport.from_dict(legacy_summary)
    assert summary_baseline.metric_semantics is not None
    assert "distinct_ratio_units" not in summary_baseline.metric_semantics

    wrong: list[str] = []
    for form, baseline in [("canonical", canonical_baseline), ("summary", summary_baseline)]:
        delta = baseline.compare(current)
        if delta["metric_semantics"]["comparable"] is not None:
            comp = delta["metric_semantics"]["comparable"]
            wrong.append(f"[{form}]: expected comparable=None, got {comp!r}")
        gate = current.check(
            baseline=baseline,
            max_quality_score_drop=0.0,
            max_dimension_score_drops={"uniqueness": 0.0},
        )
        if not gate.passed:
            wrong.append(f"[{form}]: gate failed on identical data: {gate.to_dict()!r}")

    # Matching definitions compare as True in both forms.
    for form, same in [
        ("canonical", dp.ProfileReport.from_json(current.to_json())),
        ("summary", dp.ProfileReport.from_dict(current.to_dict())),
    ]:
        delta = same.compare(current)
        if delta["metric_semantics"]["comparable"] is not True:
            wrong.append(
                f"[{form}]: expected comparable=True with matching definition, "
                f"got {delta['metric_semantics']['comparable']!r}"
            )

    assert not wrong, "\n".join(wrong)
