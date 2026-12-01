"""Quality dimension contributions, recompute test, 40k parity, Python API, and gates."""

from __future__ import annotations

import json
import random
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from dataprof._accessors import QualityContribution
from dataprof._rounding import _r2

DIMENSIONS = (
    "completeness",
    "consistency",
    "uniqueness",
    "accuracy",
    "timeliness",
    "validity",
    "precision",
)

ROWS = 40_000
REFERENCE = "2026-06-10"


def _coverage_scale(coverage: Any) -> float:
    if isinstance(coverage, dict) and "sampled" in coverage:
        sampled = coverage["sampled"]
        sample_size = sampled["sample_size"]
        population = sampled["population"]
        if sample_size > 0 and sample_size < population:
            return population / sample_size
    return 1.0


def _any_scaled_scored(entries: list[dict[str, Any]]) -> bool:
    return any(entry["scored"] and _coverage_scale(entry["coverage"]) > 1.0 for entry in entries)


def _sum_scored(entries: list[dict[str, Any]], component: str) -> tuple[int, int]:
    checked = 0
    failing = 0
    for entry in entries:
        if entry["scored"] and entry["component"] == component:
            checked += entry["checked"]
            failing += entry["failing"]
    return checked, failing


def _sum_scored_weighted(entries: list[dict[str, Any]], component: str) -> tuple[float, float]:
    checked = 0.0
    failing = 0.0
    for entry in entries:
        if entry["scored"] and entry["component"] == component:
            scale = _coverage_scale(entry["coverage"])
            checked += entry["checked"] * scale
            failing += entry["failing"] * scale
    return checked, failing


def _clamp(value: float) -> float:
    return max(0.0, min(100.0, value))


def _recompute_dimension_score(dimension: str, entries: list[dict[str, Any]]) -> float | None:
    """Rebuild one dimension score strictly from its serialized `contributions` list
    (with no `column_profiles`)."""
    if _any_scaled_scored(entries):
        if dimension == "accuracy":
            out_checked, out_failing = _sum_scored_weighted(entries, "outliers")
            range_checked, range_failing = _sum_scored_weighted(entries, "range_rule")
            sign_checked, sign_failing = _sum_scored_weighted(entries, "sign_rule")
            rule_checked = range_checked + sign_checked
            rule_failing = range_failing + sign_failing
            if out_checked == 0.0 and rule_checked == 0.0:
                return None
            outlier_share = (out_failing / out_checked) if out_checked > 0.0 else 0.0
            rule_share = (rule_failing / rule_checked) if rule_checked > 0.0 else 0.0
            return _clamp(100.0 - 100.0 * (outlier_share + rule_share))

        if dimension == "timeliness":
            stale_checked, stale_failing = _sum_scored_weighted(entries, "stale_dates")
            future_checked, future_failing = _sum_scored_weighted(entries, "future_dates")
            invalid_checked, invalid_failing = _sum_scored_weighted(entries, "invalid_dates")
            order_checked, order_failing = _sum_scored_weighted(entries, "ordering")
            date_checked = max(future_checked, invalid_checked)
            if date_checked == 0.0:
                return None
            stale_share = (stale_failing / stale_checked) if stale_checked > 0.0 else 0.0
            value_share = (future_failing + invalid_failing) / date_checked
            order_share = (order_failing / order_checked) if order_checked > 0.0 else 0.0
            return _clamp(100.0 - 100.0 * (stale_share + value_share + order_share))

        if dimension == "validity":
            checked, failing = _sum_scored_weighted(entries, "pattern_mismatch")
            return None if checked == 0.0 else _clamp(100.0 - 100.0 * (failing / checked))

    if dimension == "completeness":
        cell_checked, cell_failing = _sum_scored(entries, "null_cells")
        if cell_checked == 0:
            return None
        cell_score = _clamp(100.0 - cell_failing / cell_checked * 100.0)
        row_checked, row_failing = _sum_scored(entries, "incomplete_rows")
        if row_checked == 0:
            return cell_score
        row_score = _clamp((row_checked - row_failing) / row_checked * 100.0)
        return _clamp((cell_score + row_score) / 2.0)

    if dimension == "consistency":
        values_checked, type_failing = _sum_scored(entries, "type_mismatch")
        if values_checked == 0:
            return None
        type_score = (values_checked - type_failing) / values_checked * 100.0
        fmt_failing = (
            _sum_scored(entries, "mixed_date_formats")[1]
            + _sum_scored(entries, "mixed_decimal_separators")[1]
            + _sum_scored(entries, "invalid_dates")[1]
        )
        enc_failing = _sum_scored(entries, "encoding_artifacts")[1]
        violation_ratio = (fmt_failing + enc_failing) / values_checked
        return _clamp(type_score - violation_ratio * 100.0)

    if dimension == "uniqueness":
        dup_checked, dup_failing = _sum_scored(entries, "duplicate_rows")
        key_checked, key_failing = _sum_scored(entries, "key_duplicates")
        components: list[float] = []
        if dup_checked > 0:
            components.append((1.0 - dup_failing / dup_checked) * 100.0)
        if key_checked > 0:
            components.append((key_checked - key_failing) / key_checked * 100.0)
        return None if not components else _clamp(sum(components) / len(components))

    if dimension == "accuracy":
        out_checked, out_failing = _sum_scored(entries, "outliers")
        range_checked, range_failing = _sum_scored(entries, "range_rule")
        sign_checked, sign_failing = _sum_scored(entries, "sign_rule")
        rule_checked = range_checked + sign_checked
        rule_failing = range_failing + sign_failing
        if out_checked == 0 and rule_checked == 0:
            return None
        outlier_ratio = (out_failing / out_checked * 100.0) if out_checked > 0 else 0.0
        rule_ratio = (rule_failing / rule_checked) if rule_checked > 0 else 0.0
        return _clamp(100.0 - outlier_ratio - rule_ratio * 100.0)

    if dimension == "timeliness":
        stale_checked, stale_failing = _sum_scored(entries, "stale_dates")
        future_checked, future_failing = _sum_scored(entries, "future_dates")
        invalid_checked, invalid_failing = _sum_scored(entries, "invalid_dates")
        order_checked, order_failing = _sum_scored(entries, "ordering")
        date_checked = max(future_checked, invalid_checked)
        if date_checked == 0:
            return None
        stale_ratio = (stale_failing / stale_checked * 100.0) if stale_checked > 0 else 0.0
        value_ratio = (future_failing + invalid_failing) / date_checked
        order_ratio = (order_failing / order_checked) if order_checked > 0 else 0.0
        return _clamp(100.0 - stale_ratio - (value_ratio + order_ratio) * 100.0)

    if dimension == "validity":
        checked, failing = _sum_scored(entries, "pattern_mismatch")
        return None if checked == 0 else _clamp((checked - failing) / checked * 100.0)

    if dimension == "precision":
        checked, failing = _sum_scored(entries, "decimal_scale")
        return None if checked == 0 else _clamp((checked - failing) / checked * 100.0)

    raise AssertionError(f"Unknown dimension {dimension}")


def _assert_recompute_matches(report: dp.ProfileReport, label: str = "") -> None:
    """Assert every assessed dimension score rebuilds identically from both
    the canonical `to_json()` and flat `to_dict()` serialized contributions."""
    doc = json.loads(report.to_json())
    summary = report.to_dict()
    doc_metrics = doc["quality"]["metrics"]
    doc_scores = doc["quality"]["scores"]["dimension_scores"]
    summary_quality = summary["quality"]
    summary_scores = summary_quality["dimension_scores"]

    for dim in DIMENSIONS:
        reported = doc_scores.get(dim)
        summary_reported = summary_scores.get(dim)
        assert reported == summary_reported, (
            f"[{label}] {dim}: json={reported} dict={summary_reported}"
        )
        if reported is None:
            assert report.quality is not None
            contribs = report.quality.contributions(dim)
            if contribs is not None:
                # Diagnostic-only dimension (all contributions unscored, e.g. precision).
                doc_entries = doc_metrics[dim]["contributions"]
                summary_entries = summary_quality[dim]["contributions"]
                assert doc_entries == summary_entries, (
                    f"[{label}] {dim}: json vs dict contributions differ"
                )
                assert all(not c.scored for c in contribs), (
                    f"[{label}] {dim}: unscored dimension had scored contributions"
                )
                assert _recompute_dimension_score(dim, doc_entries) is None
            continue

        doc_entries = doc_metrics[dim]["contributions"]
        summary_entries = summary_quality[dim]["contributions"]
        assert doc_entries == summary_entries, f"[{label}] {dim}: json vs dict contributions differ"

        recomputed = _recompute_dimension_score(dim, doc_entries)
        assert recomputed is not None, f"[{label}] {dim}: recompute returned None"
        assert _r2(recomputed) == reported, (
            f"[{label}] {dim}: recomputed={_r2(recomputed)} != reported={reported}\n"
            f"contributions={doc_entries}"
        )


def _design_cases() -> list[tuple[str, bytes]]:
    n = 1000
    rnd = random.Random(1)

    def _csv(header: str, rows: list[str]) -> bytes:
        return (header + "\n" + "\n".join(rows) + "\n").encode()

    return [
        (
            "healthy reference",
            _csv(
                "id,name,amount,ordered_at",
                [
                    f"{i},name{i},{10 + i % 50}.{i % 100:02d},2026-11-{1 + i % 20:02d}"
                    for i in range(n)
                ],
            ),
        ),
        (
            "healthy, historical hire_date",
            _csv(
                "id,name,hire_date",
                [f"{i},name{i},2019-{1 + i % 12:02d}-{1 + i % 28:02d}" for i in range(n)],
            ),
        ),
        (
            "healthy, optional column 60% empty",
            _csv(
                "id," + ",".join(f"c{j}" for j in range(8)) + ",coupon",
                [
                    ",".join([str(i)] + [f"v{i}"] * 8 + ["" if i % 10 < 6 else "SAVE10"])
                    for i in range(n)
                ],
            ),
        ),
        (
            "healthy, heavy-tailed amounts",
            _csv("id,amount", [f"{i},{rnd.lognormvariate(3, 1.2):.2f}" for i in range(n)]),
        ),
        (
            "healthy, varying decimals",
            _csv(
                "id,weight_kg",
                [f"{i},{rnd.choice(['12.5', '12.25', '13', '12.125', '11.75'])}" for i in range(n)],
            ),
        ),
        (
            "corrupt, 30% ERR in amount",
            _csv(
                "id,amount", [f"{i},{'ERR' if i % 10 < 3 else f'{i * 1.5:.1f}'}" for i in range(n)]
            ),
        ),
        (
            "corrupt, customer_id all C001",
            _csv("order_id,customer_id,amount", [f"{i},C001,{i * 2}" for i in range(n)]),
        ),
        (
            "corrupt, 20% negative age",
            _csv("id,age", [f"{i},{-5 if i % 5 == 0 else 30}" for i in range(n)]),
        ),
        (
            "corrupt, every row twice",
            _csv("id,name", [f"{i % (n // 2)},name{i % (n // 2)}" for i in range(n)]),
        ),
        (
            "corrupt, order_id reused 40%",
            _csv(
                "order_id,amount",
                [f"{i if i % 5 > 1 else i - i % 5},{i}" for i in range(n)],
            ),
        ),
    ]


def test_recompute_scores_over_all_design_cases() -> None:
    """Every dimension score rebuilds from serialized contributions across all 10 design cases."""
    for name, payload in _design_cases():
        report = dp.profile(payload, format="csv", reference_date=REFERENCE)
        _assert_recompute_matches(report, label=name)

        # Round trips via JSON and dict keep contributions identical.
        from_json = dp.ProfileReport.from_json(report.to_json())
        from_dict = dp.ProfileReport.from_dict(report.to_dict())
        assert report.quality is not None
        assert from_json.quality is not None
        assert from_dict.quality is not None
        for dim in DIMENSIONS:
            assert from_json.quality.contributions(dim) == report.quality.contributions(dim)
            assert from_dict.quality.contributions(dim) == report.quality.contributions(dim)


def _write_csv(path: Path, columns: dict[str, list[str | None]]) -> None:
    headers = list(columns)
    lines = [",".join(headers)]
    n = len(next(iter(columns.values())))
    for i in range(n):
        row = []
        for h in headers:
            v = columns[h][i]
            if v is None:
                row.append("")
            elif "," in v:
                row.append(f'"{v}"')
            else:
                row.append(v)
        lines.append(",".join(row))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _all_routes(
    tmp_path: Path,
    columns: dict[str, list[str | None]],
    **kwargs: Any,
) -> dict[str, Callable[[], dp.ProfileReport]]:
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    pd = pytest.importorskip("pandas")

    csv_path = tmp_path / "parity.csv"
    json_path = tmp_path / "parity.json"
    jsonl_path = tmp_path / "parity.jsonl"
    pq_path = tmp_path / "parity.parquet"

    _write_csv(csv_path, columns)
    headers = list(columns)
    n = len(next(iter(columns.values())))
    records = [{h: columns[h][i] for h in headers} for i in range(n)]
    json_path.write_text(json.dumps(records), encoding="utf-8")
    jsonl_path.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
    arrow_table = pa.table({k: pa.array(v, type=pa.string()) for k, v in columns.items()})
    pq.write_table(arrow_table, pq_path)
    pq_bytes = pq_path.read_bytes()
    csv_bytes = csv_path.read_bytes()
    df_pd = pd.DataFrame(columns)

    routes: dict[str, Callable[[], dp.ProfileReport]] = {
        "csv_auto": lambda: dp.profile(str(csv_path), engine="auto", **kwargs),
        "csv_incremental": lambda: dp.profile(str(csv_path), engine="incremental", **kwargs),
        "csv_columnar": lambda: dp.profile(str(csv_path), engine="columnar", **kwargs),
        "csv_bytes": lambda: dp.profile(csv_bytes, format="csv", **kwargs),
        "json": lambda: dp.profile(str(json_path), **kwargs),
        "jsonl": lambda: dp.profile(str(jsonl_path), **kwargs),
        "parquet_file": lambda: dp.profile(str(pq_path), **kwargs),
        "parquet_bytes": lambda: dp.profile(pq_bytes, format="parquet", **kwargs),
        "arrow": lambda: dp.profile(arrow_table, **kwargs),
        "pandas": lambda: dp.profile(df_pd, **kwargs),
        "dict": lambda: dp.profile(columns, **kwargs),
        "list_of_dicts": lambda: dp.profile(records, **kwargs),
    }
    try:
        import polars as pl

        df_pl = pl.DataFrame(columns)
        routes["polars"] = lambda: dp.profile(df_pl, **kwargs)
    except ImportError:
        pass
    return routes


def test_40k_parity_across_all_routes_and_recompute(tmp_path: Path) -> None:
    """At 40,000 rows, every input route produces identical serialized contributions
    across all 7 dimensions and recomputes every dimension score identically."""
    # Sample-dependent columns (`sparse_amount` for outliers, `email` for validity)
    # stay within the 10,000-value exact window so every route agrees bit-for-bit,
    # while dense columns put defects past row 39,900.
    id_col: list[str | None] = [f"ID{i:05d}" for i in range(ROWS)]
    id_col[39_999] = id_col[39_998]  # duplicate key & duplicate row past sample

    # Zero-IQR dense ruled column (`age`: 39,950 values of 30, 50 negative past sample)
    age_col: list[str | None] = ["30"] * ROWS
    for i in range(39_950, ROWS):
        age_col[i] = "-5"

    # Sparse numeric column with outliers (200 non-null values => complete on every route)
    sparse_amount: list[str | None] = [None] * ROWS
    for i in range(200):
        sparse_amount[i] = "9999" if i < 5 else str(10 + (i % 20))

    # Dense float column with mixed decimal scale past sample
    price_col: list[str | None] = ["10.25"] * ROWS
    for i in range(39_900, 39_980):
        price_col[i] = "10.125"

    # Sparse patterned column (200 non-null values => complete on every route)
    email_col: list[str | None] = [None] * ROWS
    for i in range(200):
        email_col[i] = "bad-email" if i < 10 else f"u{i}@example.com"

    # Dense temporal columns with stale, future, invalid, and ordering defects past sample.
    # Single-digit month/day with `temporal_columns` keeps timeliness exact over all 40,000 rows
    # without turning these columns into dense sampled ISO-date pattern columns in validity.
    start_date: list[str | None] = ["2024-3-1"] * ROWS
    end_date: list[str | None] = ["2024-3-10"] * ROWS
    for i in range(39_900, 39_920):
        start_date[i] = "2015-1-1"  # stale
    for i in range(39_920, 39_930):
        start_date[i] = "2029-1-1"  # future + ordering violation
    for i in range(39_930, 39_940):
        start_date[i] = "bad-date"  # invalid date

    # Dense string column with mixed types & minority date format past sample
    note_col: list[str | None] = ["ok"] * ROWS
    for i in range(39_900, 39_950):
        note_col[i] = "12345"

    # Make row 39,999 an exact duplicate of row 39,998 across all columns.
    for col in (age_col, sparse_amount, price_col, email_col, start_date, end_date, note_col):
        col[39_999] = col[39_998]

    columns = {
        "id": id_col,
        "age": age_col,
        "sparse_amount": sparse_amount,
        "price": price_col,
        "email": email_col,
        "start_date": start_date,
        "end_date": end_date,
        "note": note_col,
    }

    routes = _all_routes(
        tmp_path,
        columns,
        identifier_columns=["id"],
        temporal_columns=["start_date", "end_date"],
        reference_date=REFERENCE,
    )
    baseline_name: str | None = None
    baseline_contribs: dict[str, Any] | None = None

    for name, run in routes.items():
        report = run()
        _assert_recompute_matches(report, label=name)
        doc = json.loads(report.to_json())
        contribs = {dim: doc["quality"]["metrics"][dim]["contributions"] for dim in DIMENSIONS}
        if baseline_contribs is None:
            baseline_name = name
            baseline_contribs = contribs
        else:
            assert contribs == baseline_contribs, (
                f"[{name}] contributions diverged from [{baseline_name}]"
            )


def test_40k_sampled_coverage_matches_sampled_dimensions_on_every_route(tmp_path: Path) -> None:
    """Past the 10,000-value column sample, unscored `outliers` reports `sampled`
    coverage and lists `accuracy` in `sampled_dimensions`, while score confidence
    stays `Exact` and scan-tallied `pattern_mismatch` reports `complete` coverage."""
    columns: dict[str, list[str | None]] = {
        "amount": [str(10 + (i % 50)) if i % 100 else "99999" for i in range(ROWS)],
        "email": ["bad" if i % 20 == 0 else f"user{i}@example.com" for i in range(ROWS)],
    }
    routes = _all_routes(tmp_path, columns, reference_date=REFERENCE)
    reservoir_baseline: dict[str, Any] | None = None
    for name, run in routes.items():
        report = run()
        assert report.quality is not None
        sampled_dims = set(report.quality_sampled_dimensions or [])
        exact_dims = set(report.to_dict()["quality"]["exact_dimensions"])
        assert sampled_dims == {"accuracy"}, (
            f"[{name}] unexpected sampled_dimensions={sampled_dims}"
        )
        assert "accuracy" not in exact_dims, f"[{name}] sampled accuracy in exact_dimensions"
        assert "validity" in exact_dims, f"[{name}] validity not in exact_dimensions"
        assert json.loads(report.to_json())["quality"]["confidence"] == "Exact"
        assert report.quality_score_bounds is None
        assert report.quality.dimension_scores()["accuracy"] is None

        acc_out = [
            c for c in (report.quality.contributions("accuracy") or []) if c.component == "outliers"
        ]
        val_pat = [
            c
            for c in (report.quality.contributions("validity") or [])
            if c.component == "pattern_mismatch"
        ]
        assert len(acc_out) == 1
        assert len(val_pat) == 1
        assert acc_out[0].scored is False
        assert isinstance(acc_out[0].coverage, dict) and "sampled" in acc_out[0].coverage, (
            f"[{name}] expected sampled coverage for outliers, got {acc_out[0].coverage!r}"
        )
        assert acc_out[0].coverage["sampled"]["population"] == ROWS, (
            f"[{name}] expected population={ROWS}, got {acc_out[0].coverage!r}"
        )
        assert val_pat[0].coverage == "complete", (
            f"[{name}] expected complete coverage for pattern_mismatch, got {val_pat[0].coverage!r}"
        )
        assert val_pat[0].checked == ROWS
        assert val_pat[0].failing == ROWS // 20
        _assert_recompute_matches(report, label=name)

        # Reservoir routes agree bit-for-bit on sampled contributions as well.
        if name not in {"dict", "list_of_dicts", "csv_bytes"}:
            doc = json.loads(report.to_json())
            snap = {
                dim: doc["quality"]["metrics"][dim]["contributions"]
                for dim in ("completeness", "consistency", "uniqueness", "accuracy", "validity")
            }
            if reservoir_baseline is None:
                reservoir_baseline = snap
            else:
                assert snap == reservoir_baseline, f"[{name}] reservoir contributions diverged"


def test_40k_mixed_population_sampled_recompute_on_every_route(tmp_path: Path) -> None:
    """Unscored `outliers` preserves per-column complete vs sampled coverage metadata
    across unequal populations and recomputes to None without `column_profiles`."""
    sparse_amount: list[str | None] = [None] * ROWS
    for i in range(1_000):
        sparse_amount[i] = "99999" if i < 150 else str(10 + (i % 20))

    dense_amount: list[str | None] = [None] * ROWS
    for i in range(30_000):
        dense_amount[i] = "99999" if i % 100 == 0 else str(10 + (i % 50))

    columns = {
        "sparse_amount": sparse_amount,
        "dense_amount": dense_amount,
    }
    routes = _all_routes(tmp_path, columns, reference_date=REFERENCE)
    reservoir_baseline: list[dict[str, Any]] | None = None

    for name, run in routes.items():
        report = run()
        assert report.quality is not None
        assert set(report.quality_sampled_dimensions or []) == {"accuracy"}
        assert report.quality_score_bounds is None

        # Strip `column_profiles` from both serialized dialects and recompute strictly
        # from `contributions`.
        doc = json.loads(report.to_json())
        assert doc["quality"]["confidence"] == "Exact"
        summary = report.to_dict()
        doc.pop("column_profiles", None)
        summary.pop("columns", None)

        entries = doc["quality"]["metrics"]["accuracy"]["contributions"]
        summary_entries = summary["quality"]["accuracy"]["contributions"]
        assert entries == summary_entries, f"[{name}] json vs dict accuracy contributions differ"

        reported = doc["quality"]["scores"]["dimension_scores"]["accuracy"]
        assert reported is None
        assert summary["quality"]["dimension_scores"]["accuracy"] is None
        assert _recompute_dimension_score("accuracy", entries) is None

        by_col = {e["column"]: e for e in entries}
        assert by_col["sparse_amount"]["scored"] is False
        assert by_col["dense_amount"]["scored"] is False
        assert by_col["sparse_amount"]["coverage"] == "complete"
        dense_cov = by_col["dense_amount"]["coverage"]
        assert isinstance(dense_cov, dict) and "sampled" in dense_cov
        if name in {"dict", "list_of_dicts", "csv_bytes"}:
            sample_size = dense_cov["sampled"]["sample_size"]
            population = dense_cov["sampled"]["population"]
            assert sample_size == population
            assert population in {30_000, ROWS}
            assert f"sampled: {sample_size} of {population}" in report.explain("accuracy")
        else:
            assert dense_cov["sampled"] == {"sample_size": 10_000, "population": 30_000}
            assert "sampled: 10000 of 30000" in report.explain("accuracy")
            if reservoir_baseline is None:
                reservoir_baseline = entries
            else:
                assert entries == reservoir_baseline, f"[{name}] reservoir contributions diverged"

        # Round trips preserve `population` and `explain()` wording.
        for restored in (
            dp.ProfileReport.from_json(report.to_json()),
            dp.ProfileReport.from_dict(report.to_dict()),
        ):
            assert restored.quality is not None
            assert restored.quality.contributions("accuracy") == report.quality.contributions(
                "accuracy"
            )
            assert restored.explain("accuracy") == report.explain("accuracy")

    # `from_dict` rejects sampled coverage missing `population` or with invalid types.
    sample_report = routes["csv_auto"]()
    for bad_cov in (
        {"sampled": {"sample_size": 10_000}},
        {"sampled": {"sample_size": 10_000, "population": -1}},
        {"sampled": {"sample_size": 10_000, "population": True}},
        {"sampled": {"sample_size": 10_000, "population": "30000"}},
    ):
        bad_dict = sample_report.to_dict()
        bad_dict["quality"]["accuracy"]["contributions"][1]["coverage"] = bad_cov
        with pytest.raises(ValueError, match="coverage"):
            dp.ProfileReport.from_dict(bad_dict)


def test_python_contributions_api_and_explain() -> None:
    csv_bytes = (
        "id,hire_date,col_a,col_b\n"
        + "\n".join(
            f"{i},2015-01-{i:02d},{'' if i <= 12 else 'x'},{'' if i <= 3 else 'y'}"
            for i in range(1, 16)
        )
        + "\n"
    ).encode()
    report = dp.profile(
        csv_bytes, format="csv", temporal_columns=["hire_date"], reference_date=REFERENCE
    )
    assert report.quality is not None

    # `report.quality.contributions(dim)` returns read-only QualityContribution objects.
    timeliness = report.quality.contributions("timeliness")
    assert timeliness is not None
    assert all(isinstance(c, QualityContribution) for c in timeliness)
    all_contribs = report.quality.contributions()
    assert all_contribs["timeliness"] == timeliness
    assert all_contribs["precision"] is None
    stale = [c for c in timeliness if c.component == "stale_dates"]
    assert len(stale) == 1
    assert stale[0].column == "hire_date"
    assert stale[0].checked == 15
    assert stale[0].failing == 15
    assert stale[0].scored is True
    assert stale[0].rule["max_data_age_years"] == 5
    assert stale[0].coverage == "complete"
    with pytest.raises(AttributeError):
        setattr(stale[0], "failing", 0)

    # Unassessed dimension returns None; unknown dimension raises ValueError.
    assert report.quality.contributions("precision") is None
    with pytest.raises(ValueError, match="Unknown quality dimension"):
        report.quality.contributions("nonexistent")

    # `report.explain()` lists failing contributions worst share first.
    explained = report.explain()
    assert "timeliness: 0.0" in explained
    assert "hire_date, 15 of 15 dates older than 5 years" in explained
    assert explained.index("col_a, 12 of 15 null cells") < explained.index(
        "col_b, 3 of 15 null cells"
    )
    assert "timeliness: 0.0" in report.explain("timeliness")
    assert "completeness" not in report.explain("timeliness")
    assert report.explain("precision") == "precision: not assessed"
    with pytest.raises(ValueError, match="Unknown quality dimension"):
        report.explain("nonexistent")

    # Identical on reloaded reports (canonical JSON and flat dict).
    for restored in (
        dp.ProfileReport.from_json(report.to_json()),
        dp.ProfileReport.from_dict(report.to_dict()),
    ):
        assert restored.explain() == explained
        assert restored.quality is not None
        assert restored.quality.contributions("timeliness") == timeliness

    # Legacy flat dict without `contributions` returns None and rejects explicit null.
    legacy = report.to_dict()
    for dim in DIMENSIONS:
        if isinstance(legacy["quality"].get(dim), dict):
            legacy["quality"][dim].pop("contributions", None)
    legacy_report = dp.ProfileReport.from_dict(legacy)
    assert legacy_report.quality is not None
    assert legacy_report.quality.contributions("timeliness") is None
    assert "no contributions recorded" in legacy_report.explain("timeliness")

    bad_null = report.to_dict()
    bad_null["quality"]["timeliness"]["contributions"] = None
    with pytest.raises(ValueError, match="contributions"):
        dp.ProfileReport.from_dict(bad_null)

    # Gate failure messages include the top 3 failing scored contributions.
    gate = report.check(
        min_dimension_scores={"timeliness": 90.0},
        min_quality_score=99.0,
    )
    assert gate.verdict == "fail"
    by_code = {c.code: c for c in gate.checks}
    assert "timeliness 0.0: hire_date, 15 of 15 dates older than 5 years" in (
        by_code["min_dimension_score"].message
    )
    assert "timeliness 0.0: hire_date, 15 of 15 dates older than 5 years" in (
        by_code["min_quality_score"].message
    )


def test_explain_survives_a_restored_report_missing_a_score_key() -> None:
    """A restored report whose scores omit a dimension still explains its contributions."""
    report = dp.profile(b"id,a\n1,\n2,x\n3,y\n", format="csv", reference_date=REFERENCE)
    document = report.to_dict()
    del document["quality"]["dimension_scores"]["completeness"]
    restored = dp.ProfileReport.from_dict(document)

    text = restored.explain()
    assert "completeness" in text
