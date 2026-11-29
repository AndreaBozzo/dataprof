"""Step 5 of #788: shrunk ``score_bounds``, exact-dimension absence, and #1422 parity.

``tests/shrunk_score_bounds.rs`` is the Rust twin. Here we verify 40,000-row
parity across CSV (every engine), JSON, JSONL, Parquet file and bytes, Arrow,
pandas, polars, Python containers, and CSV bytes, plus the quality-only Parquet
union-bound split and comment #1 of #788.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pd = pytest.importorskip("pandas")

ROWS = 40_000
REFERENCE = "2024-06-01"


def _write_csv(path: Path, columns: dict[str, list[str | None]]) -> None:
    headers = list(columns)
    lines = [",".join(headers)]
    for i in range(len(next(iter(columns.values())))):
        lines.append(",".join("" if columns[h][i] is None else str(columns[h][i]) for h in headers))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_jsonl(path: Path, columns: dict[str, list[str | None]]) -> None:
    headers = list(columns)
    lines = [
        json.dumps({h: columns[h][i] for h in headers})
        for i in range(len(next(iter(columns.values()))))
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_json(path: Path, columns: dict[str, list[str | None]]) -> None:
    headers = list(columns)
    records = [
        {h: columns[h][i] for h in headers} for i in range(len(next(iter(columns.values()))))
    ]
    path.write_text(json.dumps(records), encoding="utf-8")


def _write_parquet(path: Path, columns: dict[str, list[str | None]]) -> bytes:
    table = pa.table({k: pa.array(v, type=pa.string()) for k, v in columns.items()})
    pq.write_table(table, path)
    return path.read_bytes()


def _routes(
    tmp_path: Path,
    columns: dict[str, list[str | None]],
    **kwargs: Any,
) -> dict[str, Callable[[], dp.ProfileReport]]:
    csv_path = tmp_path / "data.csv"
    jsonl_path = tmp_path / "data.jsonl"
    json_path = tmp_path / "data.json"
    pq_path = tmp_path / "data.parquet"

    _write_csv(csv_path, columns)
    _write_jsonl(jsonl_path, columns)
    _write_json(json_path, columns)
    pq_bytes = _write_parquet(pq_path, columns)
    csv_bytes = csv_path.read_bytes()
    arrow_table = pa.table({k: pa.array(v, type=pa.string()) for k, v in columns.items()})
    df_pd = pd.DataFrame(columns)
    headers = list(columns)
    list_of_dicts = [
        {h: columns[h][i] for h in headers} for i in range(len(next(iter(columns.values()))))
    ]

    routes: dict[str, Callable[[], dp.ProfileReport]] = {
        "csv_auto": lambda: dp.profile(str(csv_path), engine="auto", **kwargs),
        "csv_incremental": lambda: dp.profile(str(csv_path), engine="incremental", **kwargs),
        "csv_columnar": lambda: dp.profile(str(csv_path), engine="columnar", **kwargs),
        "json": lambda: dp.profile(str(json_path), **kwargs),
        "jsonl": lambda: dp.profile(str(jsonl_path), **kwargs),
        "parquet_file": lambda: dp.profile(str(pq_path), **kwargs),
        "parquet_bytes": lambda: dp.profile(pq_bytes, format="parquet", **kwargs),
        "arrow": lambda: dp.profile(arrow_table, **kwargs),
        "pandas": lambda: dp.profile(df_pd, **kwargs),
        "dict": lambda: dp.profile(columns, **kwargs),
        "list_of_dicts": lambda: dp.profile(list_of_dicts, **kwargs),
        "csv_bytes": lambda: dp.profile(csv_bytes, format="csv", **kwargs),
    }
    try:
        import polars as pl

        df_pl = pl.DataFrame(columns)
        routes["polars"] = lambda: dp.profile(df_pl, **kwargs)
    except ImportError:
        pass
    return routes


def _provenance(report: dp.ProfileReport) -> dict[str, Any]:
    doc = json.loads(report.to_json())
    summary = report.to_dict()
    return {
        "value_facts": (report.metric_semantics or {}).get("value_facts"),
        "exact_dimensions": summary["quality"].get("exact_dimensions"),
        "sampled_dimensions": report.quality_sampled_dimensions,
        "score_bounds": report.quality_score_bounds,
        "doc_score_bounds": doc["quality"].get("score_bounds"),
    }


def test_40k_parity_across_every_python_route_with_no_outlier_or_validity_work(
    tmp_path: Path,
) -> None:
    """A fully read 40,000-row source with no outlier or validity work reports
    identical exact_dimensions, sampled_dimensions == [], and no score_bounds
    across every route (#788 step 5, #1422)."""
    columns: dict[str, list[str | None]] = {
        "label": [f"label_{i % 50}" for i in range(ROWS)],
        "flag": ["true" if i % 2 == 0 else "false" for i in range(ROWS)],
        "mixed_positive": [
            "-5" if i >= 39_950 else ("10" if i >= 39_900 else "text") for i in range(ROWS)
        ],
        "sparse_int": [str((i % 40) + 10) if i < 200 else None for i in range(ROWS)],
    }

    expected = {
        "value_facts": "every_value_sampled_bounds",
        "exact_dimensions": [
            "completeness",
            "consistency",
            "duplicate_rows",
            "accuracy",
        ],
        "sampled_dimensions": [],
        "score_bounds": None,
        "doc_score_bounds": None,
    }

    wrong: list[str] = []
    for name, run in _routes(
        tmp_path,
        columns,
        reference_date=REFERENCE,
        positive_columns=["mixed_positive"],
    ).items():
        report = run()
        got = _provenance(report)
        if got != expected:
            wrong.append(f"[{name}] {got} != {expected}")
        delta = report.compare(report)
        if delta["quality_score"]["evidence"]["a"] != {"coverage": "complete"}:
            wrong.append(
                f"[{name}] overall compare evidence={delta['quality_score']['evidence']['a']}"
            )
        for dim_name, change in delta["dimensions"].items():
            if change["evidence"]["a"] != {"coverage": "complete"}:
                wrong.append(f"[{name}] {dim_name} compare evidence={change['evidence']['a']}")
        gate = report.check(
            min_quality_score=40.0,
            min_dimension_scores={"consistency": 50.0, "accuracy": 50.0},
        )
        for check in gate.checks:
            if check.status != "passed" or check.bounds is not None:
                wrong.append(f"[{name}] gate check {check.code}: {check.status}, {check.bounds}")

    assert not wrong, "\n".join(wrong)


def test_40k_sample_dependent_components_listed_alike_on_every_route(
    tmp_path: Path,
) -> None:
    """Past the column sample, the outlier fences and the pattern checks are
    listed as sampled on every route, including those that hold every value
    (bytes, Python containers), so compare() and the gate read one record (#1422)."""
    columns: dict[str, list[str | None]] = {
        "amount": [str(i % 997) for i in range(ROWS)],
        "email": ["not an email" if i % 10 == 0 else f"user{i}@example.com" for i in range(ROWS)],
    }
    lists: dict[str, tuple[Any, Any]] = {}
    for name, run in _routes(tmp_path, columns, reference_date=REFERENCE).items():
        summary = run().to_dict()["quality"]
        lists[name] = (summary.get("exact_dimensions"), summary.get("sampled_dimensions"))
    assert lists["csv_auto"][1] == ["accuracy", "validity"]
    wrong = {name: got for name, got in lists.items() if got != lists["csv_auto"]}
    assert not wrong, f"{lists['csv_auto']} on csv_auto, but {wrong}"


def test_40k_identical_numbers_leave_accuracy_unlisted_on_every_route(
    tmp_path: Path,
) -> None:
    """Coinciding quartiles leave accuracy unassessed once a full scan agrees, so
    no route lists it as sampled, including those that hold every value."""
    columns: dict[str, list[str | None]] = {"v": ["7"] * ROWS}
    wrong = {}
    for name, run in _routes(tmp_path, columns, reference_date=REFERENCE).items():
        summary = run().to_dict()["quality"]
        if "accuracy" in (summary.get("sampled_dimensions") or []):
            wrong[name] = summary.get("sampled_dimensions")
    assert not wrong, f"accuracy listed as sampled on {wrong}"


def test_40k_sampled_routes_agree_on_bounds_and_omit_exact_dimension_intervals(
    tmp_path: Path,
) -> None:
    """Across every reservoir route at 40,000 rows, sampled_dimensions holds
    only accuracy and validity, exact dimensions carry None in score_bounds and
    no quality_sampled evidence in compare(), and serialized bounds match."""
    columns: dict[str, list[str | None]] = {
        "amount": [
            f"{50_000 + i}.50" if i % 100 == 0 else f"{10 + (i % 50)}.{i % 100:02d}"
            for i in range(ROWS)
        ],
        "email": ["not-an-email" if i % 50 == 0 else f"user{i}@example.com" for i in range(ROWS)],
        "event_date": [f"2024-03-{1 + (i % 28):02d}" for i in range(ROWS)],
    }

    reservoir_routes = {
        name: run
        for name, run in _routes(tmp_path, columns, reference_date=REFERENCE).items()
        if name not in {"dict", "list_of_dicts", "csv_bytes"}
    }

    baseline: dict[str, Any] | None = None
    wrong: list[str] = []
    exact_dims = ("completeness", "consistency", "uniqueness", "timeliness", "precision")

    for name, run in reservoir_routes.items():
        report = run()
        got = _provenance(report)
        if got["sampled_dimensions"] != ["accuracy", "validity"]:
            wrong.append(f"[{name}] sampled_dimensions={got['sampled_dimensions']}")
        if got["exact_dimensions"] != [
            "completeness",
            "consistency",
            "duplicate_rows",
            "timeliness",
            "precision",
        ]:
            wrong.append(f"[{name}] exact_dimensions={got['exact_dimensions']}")
        bounds = got["score_bounds"]
        if bounds is None:
            wrong.append(f"[{name}] score_bounds is None")
            continue
        for dim in exact_dims:
            if bounds["dimension_scores"][dim] is not None:
                wrong.append(f"[{name}] exact {dim} has interval {bounds['dimension_scores'][dim]}")
        for dim in ("accuracy", "validity"):
            if bounds["dimension_scores"][dim] is None:
                wrong.append(f"[{name}] sampled {dim} missing interval")
        if baseline is None:
            baseline = got
        elif got != baseline:
            wrong.append(f"[{name}] provenance differs:\n  got: {got}\n  ref: {baseline}")

        delta = report.compare(report)
        for dim in exact_dims:
            if delta["dimensions"][dim]["evidence"]["a"] != {"coverage": "complete"}:
                wrong.append(
                    f"[{name}] exact {dim} compare evidence="
                    f"{delta['dimensions'][dim]['evidence']['a']}"
                )
        for dim in ("accuracy", "validity"):
            if delta["dimensions"][dim]["evidence"]["a"] != {
                "coverage": "incomplete",
                "reason": "quality_sampled",
            }:
                wrong.append(
                    f"[{name}] sampled {dim} compare evidence="
                    f"{delta['dimensions'][dim]['evidence']['a']}"
                )

    assert not wrong, "\n".join(wrong)


def test_quality_only_parquet_union_bound_split_and_csv_parity(tmp_path: Path) -> None:
    """Quality-only Parquet omits validity (patterns skipped), splits the
    error budget across accuracy alone, matches quality-only CSV, and does not
    spend validity error budget on non-patterned columns."""
    columns: dict[str, list[str | None]] = {
        "amount": [str(10_000 + i) if i % 80 == 0 else str(10 + (i % 50)) for i in range(ROWS)],
        "email": ["bad" if i % 40 == 0 else f"u{i}@example.com" for i in range(ROWS)],
        "note1": [f"note_a_{i}" for i in range(ROWS)],
        "note2": [f"note_b_{i}" for i in range(ROWS)],
    }
    pq_path = tmp_path / "full.parquet"
    csv_path = tmp_path / "full.csv"
    _write_parquet(pq_path, columns)
    _write_csv(csv_path, columns)

    pq_full = dp.profile(str(pq_path))
    pq_q = dp.profile(str(pq_path), metrics=["quality"])
    csv_q = dp.profile(str(csv_path), metrics=["quality"])

    assert pq_q.quality_sampled_dimensions == ["accuracy"]
    assert pq_q.quality_score_bounds is not None
    assert pq_q.quality_score_bounds["dimension_scores"]["validity"] is None
    assert _provenance(pq_q) == _provenance(csv_q)

    assert pq_full.quality_sampled_dimensions == ["accuracy", "validity"]
    assert pq_full.quality_score_bounds is not None
    acc_q = pq_q.quality_score_bounds["dimension_scores"]["accuracy"]
    acc_full = pq_full.quality_score_bounds["dimension_scores"]["accuracy"]
    assert acc_q["lower"] >= acc_full["lower"] and acc_q["upper"] <= acc_full["upper"]

    narrow_pq = tmp_path / "narrow.parquet"
    _write_parquet(narrow_pq, {"amount": columns["amount"], "email": columns["email"]})
    pq_narrow = dp.profile(str(narrow_pq))
    assert pq_narrow.quality_score_bounds is not None
    assert (
        pq_full.quality_score_bounds["dimension_scores"]["validity"]
        == pq_narrow.quality_score_bounds["dimension_scores"]["validity"]
    )
    assert (
        pq_full.quality_score_bounds["dimension_scores"]["accuracy"]
        == pq_narrow.quality_score_bounds["dimension_scores"]["accuracy"]
    )


def test_small_source_with_null_in_every_column_is_exact(tmp_path: Path) -> None:
    """Reproducer from comment #1 of #788: a 4-row CSV with a null in every
    column stays Exact with no sampled dimensions and no score_bounds."""
    path = tmp_path / "t.csv"
    path.write_text("email,x\na@b.com,1\n,2\n,3\ne@f.com,\n", encoding="utf-8")
    report = dp.profile(str(path))
    assert report.quality_sampled_dimensions == []
    assert report.quality_score_bounds is None
    assert json.loads(report.to_json())["quality"]["confidence"] == "Exact"
