"""Guards for quality step 4 (`scored` flips and column restrictions).

Rust twin: `tests/it/quality_scored_flips.rs`.
"""

from __future__ import annotations

import csv
import io
import json
import random
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

REFERENCE = "2026-11-22"


def _historical_hire_date_csv() -> bytes:
    rows = [f"{i},name{i},2019-{1 + i % 12:02d}-{1 + i % 28:02d}" for i in range(1_000)]
    return ("id,name,hire_date\n" + "\n".join(rows) + "\n").encode()


def test_timeliness_staleness_counts_only_on_declared_temporal_columns() -> None:
    data = _historical_hire_date_csv()

    # Inferred date column (cases.py: "healthy, historical hire_date"): no staleness penalty.
    inferred = dp.profile(data, format="csv", reference_date=REFERENCE)
    assert inferred.quality is not None
    assert inferred.quality.dimension_scores()["timeliness"] == 100.0
    assert inferred.quality.timeliness is not None
    assert inferred.quality.timeliness["stale_data_ratio"] == 0.0
    contribs = inferred.quality.contributions("timeliness")
    assert contribs is not None
    assert not any(c.component == "stale_dates" for c in contribs)
    assert any(
        c.component == "future_dates" and c.checked == 1_000 and c.failing == 0 and c.scored
        for c in contribs
    )
    assert (inferred.metric_semantics or {}).get("timeliness_staleness") == "declared_only"
    assert "stale_dates" not in inferred.explain("timeliness")

    # Declaring `hire_date` in `temporal_columns` enables staleness checking.
    declared = dp.profile(
        data,
        format="csv",
        temporal_columns=["hire_date"],
        reference_date=REFERENCE,
    )
    assert declared.quality is not None
    assert declared.quality.dimension_scores()["timeliness"] == 0.0
    assert declared.quality.timeliness is not None
    assert declared.quality.timeliness["stale_data_ratio"] == 100.0
    d_contribs = declared.quality.contributions("timeliness")
    assert d_contribs is not None
    stale = [c for c in d_contribs if c.component == "stale_dates" and c.column == "hire_date"]
    assert len(stale) == 1
    assert (stale[0].checked, stale[0].failing, stale[0].scored) == (1_000, 1_000, True)
    assert "hire_date, 1000 of 1000 dates older than 5 years" in declared.explain("timeliness")

    # Future dates and ordering still apply to inferred date columns.
    ordering_csv = (
        b"start_date,end_date\n"
        b"2024-01-10,2024-01-20\n"
        b"2024-02-10,2024-02-20\n"
        b"2024-03-10,2024-03-01\n"
        b"2029-01-01,2029-01-10\n"
    )
    ordering_report = dp.profile(ordering_csv, format="csv", reference_date=REFERENCE)
    assert ordering_report.quality is not None
    assert ordering_report.quality.timeliness is not None
    assert ordering_report.quality.timeliness["future_dates_count"] == 2
    assert ordering_report.quality.timeliness["temporal_violations"] == 1
    assert ordering_report.quality.timeliness["stale_data_ratio"] == 0.0
    timeliness_score = ordering_report.quality.dimension_scores()["timeliness"]
    assert timeliness_score is not None and timeliness_score < 100.0


def test_inferred_invalid_dates_move_to_consistency() -> None:
    csv_bytes = (
        b"observed_on\n"
        b"2024-01-01\n2024-02-02\n2024-03-03\n2024-04-04\n2024-05-05\n"
        b"2024-06-06\n2024-07-07\n2024-08-08\n2024-09-09\n2024-13-45\n"
    )
    report = dp.profile(csv_bytes, format="csv", reference_date=REFERENCE)
    assert report.quality is not None
    assert report.quality.timeliness is not None
    assert report.quality.timeliness["invalid_date_values"] == 0
    assert report.quality.dimension_scores()["timeliness"] == 100.0
    t_contribs = report.quality.contributions("timeliness") or []
    assert not any(c.component == "invalid_dates" for c in t_contribs)

    c_contribs = report.quality.contributions("consistency") or []
    invalid = [
        c for c in c_contribs if c.component == "invalid_dates" and c.column == "observed_on"
    ]
    assert len(invalid) == 1
    assert (invalid[0].checked, invalid[0].failing, invalid[0].scored) == (10, 1, True)
    assert report.quality.consistency is not None
    assert report.quality.consistency["format_violations"] == 1
    assert report.quality.dimension_scores()["consistency"] == 90.0
    assert "observed_on, 1 of 10 unparseable dates" in report.explain("consistency")


def test_timeliness_staleness_definition_guards_baseline_comparisons() -> None:
    current = dp.profile(_historical_hire_date_csv(), format="csv", reference_date=REFERENCE)
    legacy_doc = json.loads(current.to_json())
    legacy_doc["metric_semantics"].pop("timeliness_staleness")
    legacy = dp.ProfileReport.from_json(json.dumps(legacy_doc))

    gate = current.check(
        baseline=legacy,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"timeliness": 0.0, "consistency": 0.0},
    )
    by_key = {(c.code, c.dimension): c for c in gate.checks}
    for key in (
        ("max_quality_score_drop", None),
        ("max_dimension_score_drop", "timeliness"),
        ("max_dimension_score_drop", "consistency"),
    ):
        check = by_key[key]
        assert check.status == "not_evaluated"
        assert check.reason == {
            "reason": "definition_not_comparable",
            "definition": "timeliness_staleness",
        }


def test_precision_is_diagnostic_only_and_keeps_trailing_zeros() -> None:
    # cases.py "healthy reference" 2-decimal currency: 10.00, 11.10, 12.20 all have literal scale 2.
    currency_rows = [f"{i},{10 + i % 50}.{i % 100:02d}" for i in range(1_000)]
    currency = dp.profile(("id,amount\n" + "\n".join(currency_rows) + "\n").encode(), format="csv")
    assert currency.quality is not None
    assert currency.quality.dimension_scores()["precision"] is None
    assert "precision" not in currency.quality.assessed_dimensions()
    assert currency.quality.overall_quality_score() == 100.0
    assert currency.quality.precision is not None
    assert currency.quality.precision["decimal_places_consistency"] == 100.0
    assert currency.quality.precision["inconsistent_precision_values"] == 0
    contribs = currency.quality.contributions("precision")
    assert contribs is not None and len(contribs) == 1
    assert contribs[0].component == "decimal_scale"
    assert contribs[0].column == "amount"
    assert (contribs[0].checked, contribs[0].failing, contribs[0].scored) == (1_000, 0, False)
    assert contribs[0].rule == {"dominant_scale": 2}
    assert (currency.metric_semantics or {}).get("precision_scoring") == "diagnostic_literal_scale"

    # cases.py "healthy, varying decimals": diagnostic-only, does not deduct from overall score.
    varying_rows = [f"{i},{[1.5, 1.25, 1.125, 1.0, 1.3333][i % 5]}" for i in range(1_000)]
    varying = dp.profile(
        ("id,measurement\n" + "\n".join(varying_rows) + "\n").encode(), format="csv"
    )
    assert varying.quality is not None
    assert varying.quality.dimension_scores()["precision"] is None
    assert "precision" not in varying.quality.assessed_dimensions()
    assert varying.quality.overall_quality_score() == 100.0
    assert varying.quality.precision is not None
    assert varying.quality.precision["inconsistent_precision_values"] == 600
    v_contribs = varying.quality.contributions("precision")
    assert v_contribs is not None and len(v_contribs) == 1
    assert v_contribs[0].scored is False
    assert v_contribs[0].failing == 600

    # explain("precision") marks the dimension unscored and labels the entry unscored.
    explanation = varying.explain("precision")
    assert explanation.startswith("precision: unscored")
    assert "(unscored)" in explanation

    # Gate failure messages do not present unscored decimal_scale as a score deduction.
    varying_with_null = dp.profile(
        ("id,measurement\n0,\n" + "\n".join(varying_rows[1:]) + "\n").encode(),
        format="csv",
    )
    gate = varying_with_null.check(min_quality_score=100.0)
    assert gate.verdict == "fail"
    assert not any("decimal_scale" in v.message for v in gate.violations)


def test_precision_scoring_definition_guards_baseline_comparisons() -> None:
    rows = [f"{i},{10 + i % 50}.{i % 100:02d}" for i in range(100)]
    current = dp.profile(("id,amount\n" + "\n".join(rows) + "\n").encode(), format="csv")
    legacy_doc = json.loads(current.to_json())
    legacy_doc["metric_semantics"].pop("precision_scoring")
    # Simulate a pre-0.15 report where precision was scored (no contributions, scored precision).
    legacy_doc["quality"]["metrics"]["precision"].pop("contributions")
    legacy_doc["quality"]["scores"]["dimension_scores"]["precision"] = 100.0
    legacy = dp.ProfileReport.from_json(json.dumps(legacy_doc))

    gate = current.check(
        baseline=legacy,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"precision": 0.0},
    )
    by_key = {(c.code, c.dimension): c for c in gate.checks}
    for key in (
        ("max_quality_score_drop", None),
        ("max_dimension_score_drop", "precision"),
    ):
        check = by_key[key]
        assert check.status == "not_evaluated"
        assert check.reason == {
            "reason": "definition_not_comparable",
            "definition": "precision_scoring",
        }


def test_accuracy_outliers_are_diagnostic_only_and_rules_drive_score() -> None:
    # cases.py: "healthy, heavy-tailed amounts" — outliers reported, not deducted.
    heavy_rows = [
        f"{i},{500 + i}.00" if i % 10 == 0 else f"{i},{10 + i % 15}.{i % 100:02d}"
        for i in range(1_000)
    ]
    heavy = dp.profile(("id,amount\n" + "\n".join(heavy_rows) + "\n").encode(), format="csv")
    assert heavy.quality is not None
    assert heavy.quality.dimension_scores()["accuracy"] is None
    assert "accuracy" not in heavy.quality.assessed_dimensions()
    assert heavy.quality.overall_quality_score() == 100.0
    assert heavy.quality.accuracy is not None
    assert heavy.quality.accuracy["outlier_ratio"] > 0.0
    assert heavy.quality.accuracy["outlier_values_checked"] > 0
    contribs = heavy.quality.contributions("accuracy")
    assert contribs and all(c.component == "outliers" and not c.scored for c in contribs)
    assert (heavy.metric_semantics or {}).get("accuracy_scoring") == "rules_only"
    explanation = heavy.explain("accuracy")
    assert explanation.startswith("accuracy: unscored")
    assert "(unscored)" in explanation

    # cases.py: "corrupt, 20% negative age" — range rule scores 80.0.
    age_rows = [f"{i},{-1 - i % 10}" if i % 5 == 0 else f"{i},{20 + i % 60}" for i in range(1_000)]
    age_report = dp.profile(("id,age\n" + "\n".join(age_rows) + "\n").encode(), format="csv")
    assert age_report.quality is not None
    assert age_report.quality.dimension_scores()["accuracy"] == 80.0
    a_contribs = age_report.quality.contributions("accuracy") or []
    range_entries = [c for c in a_contribs if c.component == "range_rule" and c.column == "age"]
    assert len(range_entries) == 1
    assert (range_entries[0].checked, range_entries[0].failing, range_entries[0].scored) == (
        1_000,
        200,
        True,
    )
    assert all(not c.scored for c in a_contribs if c.component == "outliers")
    assert "age, 200 of 1000 values outside age range" in age_report.explain("accuracy")

    # Gate failure messages must not cite unscored outliers as a score deduction.
    heavy_with_null = dp.profile(
        ("id,amount\n0,\n" + "\n".join(heavy_rows[1:]) + "\n").encode(), format="csv"
    )
    gate = heavy_with_null.check(min_quality_score=100.0)
    assert gate.verdict == "fail"
    assert not any("outlier" in v.message for v in gate.violations)


def test_accuracy_scoring_definition_guards_baseline_comparisons() -> None:
    rows = [f"{i},{10_000 if i == 0 else 10 + i % 5}" for i in range(20)]
    current = dp.profile(("id,amount\n" + "\n".join(rows) + "\n").encode(), format="csv")
    legacy_doc = json.loads(current.to_json())
    legacy_doc["metric_semantics"].pop("accuracy_scoring")
    legacy_doc["quality"]["metrics"]["accuracy"].pop("contributions")
    legacy_doc["quality"]["scores"]["dimension_scores"]["accuracy"] = 95.0
    legacy = dp.ProfileReport.from_json(json.dumps(legacy_doc))

    gate = current.check(
        baseline=legacy,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"accuracy": 0.0},
    )
    by_key = {(c.code, c.dimension): c for c in gate.checks}
    for key in (
        ("max_quality_score_drop", None),
        ("max_dimension_score_drop", "accuracy"),
    ):
        check = by_key[key]
        assert check.status == "not_evaluated"
        assert check.reason == {
            "reason": "definition_not_comparable",
            "definition": "accuracy_scoring",
        }


def test_completeness_scores_cell_share_only_and_keeps_incomplete_rows_diagnostic() -> None:
    # cases.py: "healthy, optional column 60% empty" — 10 columns, coupon 60% empty.
    header = "id," + ",".join(f"c{j}" for j in range(8)) + ",coupon"
    rows = [
        ",".join([str(i)] + [f"v{i}"] * 8 + ["" if i % 10 < 6 else "SAVE10"]) for i in range(1_000)
    ]
    report = dp.profile((header + "\n" + "\n".join(rows) + "\n").encode(), format="csv")
    assert report.quality is not None
    assert report.quality.completeness is not None
    assert report.quality.completeness["missing_values_ratio"] == 6.0
    assert report.quality.completeness["complete_records_ratio"] == 40.0
    # Cell share only: 100 - 6 = 94.0 (not (94 + 40)/2 = 67.0).
    assert report.quality.dimension_scores()["completeness"] == 94.0
    assert report.quality.overall_quality_score() == 97.5
    contribs = report.quality.contributions("completeness") or []
    incomplete = [c for c in contribs if c.component == "incomplete_rows"]
    assert len(incomplete) == 1
    assert (incomplete[0].checked, incomplete[0].failing, incomplete[0].scored) == (
        1_000,
        600,
        False,
    )
    assert (report.metric_semantics or {}).get("completeness_scoring") == "cell_share"

    # explain("completeness") lists scored null_cells before unscored incomplete_rows.
    explanation = report.explain("completeness")
    assert "coupon, 600 of 1000 null cells" in explanation
    assert "(unscored)" in explanation
    assert explanation.index("coupon, 600 of 1000 null cells") < explanation.index("(unscored)")

    # Gate failure messages do not cite unscored incomplete_rows as a score deduction.
    gate = report.check(min_dimension_scores={"completeness": 99.0})
    assert gate.verdict == "fail"
    assert any("coupon" in v.message for v in gate.violations)
    assert not any("incomplete rows" in v.message for v in gate.violations)


def test_completeness_scoring_definition_guards_baseline_comparisons() -> None:
    current = dp.profile(b"id,c0,coupon\n1,a,\n2,b,SAVE10\n3,c,\n4,d,SAVE10\n", format="csv")
    legacy_doc = json.loads(current.to_json())
    legacy_doc["metric_semantics"].pop("completeness_scoring")
    legacy_doc["quality"]["metrics"]["completeness"].pop("contributions")
    legacy_doc["quality"].pop("scores")
    legacy = dp.ProfileReport.from_json(json.dumps(legacy_doc))

    gate = current.check(
        baseline=legacy,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"completeness": 0.0},
    )
    by_key = {(c.code, c.dimension): c for c in gate.checks}
    for key in (
        ("max_quality_score_drop", None),
        ("max_dimension_score_drop", "completeness"),
    ):
        check = by_key[key]
        assert check.status == "not_evaluated"
        assert check.reason == {
            "reason": "definition_not_comparable",
            "definition": "completeness_scoring",
        }


def test_proposal_6_severity_order_holds_for_step4_cases() -> None:
    """Proposal 6 severity-order guard across all cases fixed by step 4.

    The two 0.16.0 per-column-scoring cases (`corrupt, customer_id all C001` and
    `corrupt, order_id reused 40%`) stay out of this assertion.
    """
    n = 1_000
    rnd = random.Random(1)

    def _csv(header: str, rows: list[str]) -> bytes:
        return (header + "\n" + "\n".join(rows) + "\n").encode()

    healthy_cases = {
        "healthy reference": _csv(
            "id,name,amount,ordered_at",
            [f"{i},name{i},{10 + i % 50}.{i % 100:02d},2026-11-{1 + i % 20:02d}" for i in range(n)],
        ),
        "healthy, historical hire_date": _csv(
            "id,name,hire_date",
            [f"{i},name{i},2019-{1 + i % 12:02d}-{1 + i % 28:02d}" for i in range(n)],
        ),
        "healthy, optional column 60% empty": _csv(
            "id," + ",".join(f"c{j}" for j in range(8)) + ",coupon",
            [
                ",".join([str(i)] + [f"v{i}"] * 8 + ["" if i % 10 < 6 else "SAVE10"])
                for i in range(n)
            ],
        ),
        "healthy, heavy-tailed amounts": _csv(
            "id,amount",
            [f"{i},{rnd.lognormvariate(3, 1.2):.2f}" for i in range(n)],
        ),
        "healthy, varying decimals": _csv(
            "id,weight_kg",
            [f"{i},{rnd.choice(['12.5', '12.25', '13', '12.125', '11.75'])}" for i in range(n)],
        ),
    }
    corrupt_cases = {
        "corrupt, 30% ERR in amount": _csv(
            "id,amount",
            [f"{i},{'ERR' if i % 10 < 3 else f'{i * 1.5:.1f}'}" for i in range(n)],
        ),
        "corrupt, 20% negative age": _csv(
            "id,age",
            [f"{i},{-5 if i % 5 == 0 else 30}" for i in range(n)],
        ),
        "corrupt, every row twice": _csv(
            "id,name",
            [f"{i % (n // 2)},name{i % (n // 2)}" for i in range(n)],
        ),
    }

    healthy_scores = {
        name: dp.profile(data, format="csv", reference_date=REFERENCE).to_dict()["quality"][
            "overall_score"
        ]
        for name, data in healthy_cases.items()
    }
    corrupt_scores = {
        name: dp.profile(data, format="csv", reference_date=REFERENCE).to_dict()["quality"][
            "overall_score"
        ]
        for name, data in corrupt_cases.items()
    }

    ref = healthy_scores["healthy reference"]
    assert ref == 100.0
    for name in (
        "healthy, historical hire_date",
        "healthy, heavy-tailed amounts",
        "healthy, varying decimals",
    ):
        assert healthy_scores[name] == ref, f"{name}: {healthy_scores[name]} != {ref}"
    assert healthy_scores["healthy, optional column 60% empty"] == 97.5

    min_healthy = min(healthy_scores.values())
    for name, score in corrupt_scores.items():
        assert score < ref, f"{name} ({score}) must score below healthy reference ({ref})"
        assert score < min_healthy, (
            f"{name} ({score}) must score below every healthy case (min={min_healthy})"
        )


def test_40k_output_contract_parity_across_every_route(tmp_path: Path) -> None:
    """Output contract guard: 40,000 rows exercising all 4 step-4 changes agree on
    serialized scores and contributions across CSV (every engine), JSON, JSONL,
    Parquet file & bytes, Arrow table & stream, pandas, polars, and Python containers."""
    rows = 40_000
    columns: dict[str, list[str | None]] = {
        "hire_date": [
            "2019-13-45" if i % 2_000 == 1_999 else f"2019-{1 + i % 12:02d}-{1 + i % 28:02d}"
            for i in range(rows)
        ],
        "amount": [
            f"{50_000 + i}.50" if i % 100 == 0 else f"{10 + i % 50}.{i % 100:02d}"
            for i in range(rows)
        ],
        "age": ["-5" if i % 10 == 0 else str(20 + i % 60) for i in range(rows)],
        "coupon": [None if i % 10 < 6 else "SAVE10" for i in range(rows)],
    }

    headers = list(columns)
    csv_buf = io.StringIO()
    writer = csv.writer(csv_buf, lineterminator="\n")
    writer.writerow(headers)
    for i in range(rows):
        writer.writerow(["" if columns[h][i] is None else columns[h][i] for h in headers])
    csv_bytes = csv_buf.getvalue().encode("utf-8")
    csv_path = tmp_path / "step4_40k.csv"
    csv_path.write_bytes(csv_bytes)

    records = [{h: columns[h][i] for h in headers} for i in range(rows)]
    jsonl_path = tmp_path / "step4_40k.jsonl"
    jsonl_path.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
    json_path = tmp_path / "step4_40k.json"
    json_path.write_text(json.dumps(records), encoding="utf-8")

    routes: list[tuple[str, dp.ProfileReport]] = [
        ("csv_auto", dp.profile(str(csv_path), engine="auto", reference_date=REFERENCE)),
        (
            "csv_incremental",
            dp.profile(str(csv_path), engine="incremental", reference_date=REFERENCE),
        ),
        ("csv_columnar", dp.profile(str(csv_path), engine="columnar", reference_date=REFERENCE)),
        ("csv_bytes", dp.profile(csv_bytes, format="csv", reference_date=REFERENCE)),
        ("jsonl", dp.profile(str(jsonl_path), reference_date=REFERENCE)),
        ("json", dp.profile(str(json_path), reference_date=REFERENCE)),
        ("dict", dp.profile(columns, reference_date=REFERENCE)),
        ("list_of_dicts", dp.profile(records, reference_date=REFERENCE)),
    ]

    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    table = pa.table({h: pa.array(columns[h], type=pa.string()) for h in headers})
    pq_path = tmp_path / "step4_40k.parquet"
    pq.write_table(table, pq_path)
    routes.append(("parquet_file", dp.profile(str(pq_path), reference_date=REFERENCE)))
    routes.append(
        (
            "parquet_bytes",
            dp.profile(pq_path.read_bytes(), format="parquet", reference_date=REFERENCE),
        )
    )
    routes.append(("arrow_table", dp.profile(table, reference_date=REFERENCE)))
    routes.append(
        ("arrow_stream", dp.profile(table.to_reader(max_chunksize=4096), reference_date=REFERENCE))
    )

    pd = pytest.importorskip("pandas")
    routes.append(("pandas", dp.profile(pd.DataFrame(columns), reference_date=REFERENCE)))

    pl = pytest.importorskip("polars")
    routes.append(("polars", dp.profile(pl.DataFrame(columns), reference_date=REFERENCE)))

    def _scores_and_exact_contribs(report: dp.ProfileReport) -> dict[str, Any]:
        doc = json.loads(report.to_json())
        q = report.to_dict()["quality"]
        return {
            "confidence": doc["quality"]["confidence"],
            "exact_dimensions": q.get("exact_dimensions"),
            "sampled_dimensions": report.quality_sampled_dimensions,
            "overall_score": q["overall_score"],
            "dimension_scores": q["dimension_scores"],
            "assessed_dimensions": q["assessed_dimensions"],
            "completeness": q["completeness"],
            "consistency": q["consistency"],
            "uniqueness": q["uniqueness"],
            "timeliness": q["timeliness"],
            "precision": q["precision"],
            "accuracy_rules": [
                c for c in q["accuracy"]["contributions"] if c["component"] != "outliers"
            ],
        }

    ref_name, ref_report = routes[0]
    ref_snap = _scores_and_exact_contribs(ref_report)
    assert ref_snap["confidence"] == "Exact"
    # The age rule scores accuracy exactly; its outlier fences come from the
    # column sample, so accuracy is listed as sampled while confidence stays exact.
    assert ref_snap["sampled_dimensions"] == ["accuracy"]
    assert ref_snap["dimension_scores"]["timeliness"] == 100.0
    assert ref_snap["dimension_scores"]["precision"] is None
    assert ref_snap["dimension_scores"]["accuracy"] == 90.0
    assert ref_snap["dimension_scores"]["completeness"] == 85.0
    assert ref_snap["precision"]["decimal_places_consistency"] == 100.0
    assert ref_snap["completeness"]["complete_records_ratio"] == 40.0

    reservoir_accuracy: dict[str, Any] | None = None
    for name, report in routes:
        snap = _scores_and_exact_contribs(report)
        assert snap == ref_snap, f"[{name}] diverged from [{ref_name}]"
        if name not in {"csv_bytes", "dict", "list_of_dicts"}:
            acc = report.to_dict()["quality"]["accuracy"]
            if reservoir_accuracy is None:
                reservoir_accuracy = acc
            else:
                assert acc == reservoir_accuracy, f"[{name}] reservoir accuracy diverged"


def test_confidence_tracks_scored_dimensions_only(tmp_path: Path) -> None:
    rows = 12_000
    csv_path = tmp_path / "confidence_12k.csv"
    lines = ["id,amount"] + [
        f"{i},{50_000 + i}.50" if i % 100 == 0 else f"{i},{10 + i % 50}.{i % 100:02d}"
        for i in range(rows)
    ]
    csv_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    # Only unscored accuracy is sampled: score confidence stays `Exact`,
    # while `sampled_dimensions` records `["accuracy"]`.
    report = dp.profile(str(csv_path), engine="incremental")
    doc = json.loads(report.to_json())
    summary = report.to_dict()["quality"]
    assert doc["quality"]["confidence"] == "Exact"
    assert report.quality_sampled_dimensions == ["accuracy"]
    assert summary["sampled_dimensions"] == ["accuracy"]
    assert "accuracy" not in summary["exact_dimensions"]
    for dim in ("completeness", "consistency", "duplicate_rows", "precision"):
        assert dim in summary["exact_dimensions"]
    assert report.quality_score_bounds is None
    assert summary["dimension_scores"]["accuracy"] is None

    # Both JSON and dict round-trips preserve confidence and the dimension lists.
    from_json = dp.ProfileReport.from_json(report.to_json())
    assert json.loads(from_json.to_json())["quality"]["confidence"] == "Exact"
    assert from_json.quality_sampled_dimensions == ["accuracy"]
    assert from_json.to_dict()["quality"]["exact_dimensions"] == summary["exact_dimensions"]

    from_dict = dp.ProfileReport.from_dict(report.to_dict())
    assert from_dict.quality_sampled_dimensions == ["accuracy"]
    assert from_dict.to_dict()["quality"]["exact_dimensions"] == summary["exact_dimensions"]

    # Once a scored dimension is sampled (`duplicate_rows` past its exact limit),
    # confidence becomes `Mixed` and keeps both sampled dimensions listed.
    mixed = dp.profile(str(csv_path), engine="incremental", duplicate_rows_exact_limit=100)
    mixed_doc = json.loads(mixed.to_json())
    assert isinstance(mixed_doc["quality"]["confidence"], dict)
    assert "Mixed" in mixed_doc["quality"]["confidence"]
    assert set(mixed.quality_sampled_dimensions or []) >= {"duplicate_rows", "accuracy"}
    assert mixed.quality_score_bounds is not None


def test_full_source_gate_stays_decided_when_only_unscored_accuracy_is_sampled(
    tmp_path: Path,
) -> None:
    rows = 12_000
    csv_path = tmp_path / "gate_12k.csv"
    lines = ["id,amount"] + [
        f"{i},"
        if i % 100 == 0
        else (f"{i},{50_000 + i}.50" if i % 200 == 1 else f"{i},{10 + i % 50}.{i % 100:02d}")
        for i in range(rows)
    ]
    csv_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    report = dp.profile(str(csv_path), engine="incremental")
    assert json.loads(report.to_json())["quality"]["confidence"] == "Exact"
    assert report.quality_sampled_dimensions == ["accuracy"]

    pass_gate = report.check(
        scope="full_source",
        min_quality_score=90.0,
        min_dimension_scores={"completeness": 90.0, "consistency": 90.0},
    )
    assert pass_gate.verdict == "pass"
    for check in pass_gate.checks:
        assert check.status == "passed"
        assert check.evidence == {"coverage": "complete"}
        assert check.bounds is None

    fail_gate = report.check(
        scope="full_source",
        min_quality_score=100.0,
        min_dimension_scores={"completeness": 100.0},
    )
    assert fail_gate.verdict == "fail"
    for check in fail_gate.checks:
        assert check.status == "failed"
        assert check.evidence == {"coverage": "complete"}
        assert check.bounds is None


def test_40k_unscored_accuracy_provenance_and_confidence_match_every_route(
    tmp_path: Path,
) -> None:
    """At 40,000 rows with unscored accuracy sampled, every route produces identical
    `confidence == 'Exact'`, `exact_dimensions`, and `sampled_dimensions == ['accuracy']`."""
    rows = 40_000
    columns: dict[str, list[str | None]] = {
        "hire_date": [f"2019-{1 + i % 12:02d}-{1 + i % 28:02d}" for i in range(rows)],
        "amount": [
            f"{50_000 + i}.50" if i % 100 == 0 else f"{10 + i % 50}.{i % 100:02d}"
            for i in range(rows)
        ],
        "coupon": [None if i % 10 < 6 else "SAVE10" for i in range(rows)],
    }

    headers = list(columns)
    csv_buf = io.StringIO()
    writer = csv.writer(csv_buf, lineterminator="\n")
    writer.writerow(headers)
    for i in range(rows):
        writer.writerow(["" if columns[h][i] is None else columns[h][i] for h in headers])
    csv_bytes = csv_buf.getvalue().encode("utf-8")
    csv_path = tmp_path / "unscored_acc_40k.csv"
    csv_path.write_bytes(csv_bytes)

    records = [{h: columns[h][i] for h in headers} for i in range(rows)]
    jsonl_path = tmp_path / "unscored_acc_40k.jsonl"
    jsonl_path.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
    json_path = tmp_path / "unscored_acc_40k.json"
    json_path.write_text(json.dumps(records), encoding="utf-8")

    routes: list[tuple[str, dp.ProfileReport]] = [
        ("csv_auto", dp.profile(str(csv_path), engine="auto", reference_date=REFERENCE)),
        (
            "csv_incremental",
            dp.profile(str(csv_path), engine="incremental", reference_date=REFERENCE),
        ),
        ("csv_columnar", dp.profile(str(csv_path), engine="columnar", reference_date=REFERENCE)),
        ("csv_bytes", dp.profile(csv_bytes, format="csv", reference_date=REFERENCE)),
        ("jsonl", dp.profile(str(jsonl_path), reference_date=REFERENCE)),
        ("json", dp.profile(str(json_path), reference_date=REFERENCE)),
        ("dict", dp.profile(columns, reference_date=REFERENCE)),
        ("list_of_dicts", dp.profile(records, reference_date=REFERENCE)),
    ]

    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    table = pa.table({h: pa.array(columns[h], type=pa.string()) for h in headers})
    pq_path = tmp_path / "unscored_acc_40k.parquet"
    pq.write_table(table, pq_path)
    routes.append(("parquet_file", dp.profile(str(pq_path), reference_date=REFERENCE)))
    routes.append(
        (
            "parquet_bytes",
            dp.profile(pq_path.read_bytes(), format="parquet", reference_date=REFERENCE),
        )
    )
    routes.append(("arrow_table", dp.profile(table, reference_date=REFERENCE)))
    routes.append(
        (
            "arrow_stream",
            dp.profile(table.to_reader(max_chunksize=4096), reference_date=REFERENCE),
        )
    )

    pd = pytest.importorskip("pandas")
    routes.append(("pandas", dp.profile(pd.DataFrame(columns), reference_date=REFERENCE)))

    pl = pytest.importorskip("polars")
    routes.append(("polars", dp.profile(pl.DataFrame(columns), reference_date=REFERENCE)))

    expected = {
        "confidence": "Exact",
        "exact_dimensions": [
            "completeness",
            "consistency",
            "duplicate_rows",
            "timeliness",
            "validity",
            "precision",
        ],
        "sampled_dimensions": ["accuracy"],
        "score_bounds": None,
        "accuracy_score": None,
    }

    for name, report in routes:
        doc = json.loads(report.to_json())
        summary = report.to_dict()["quality"]
        got = {
            "confidence": doc["quality"]["confidence"],
            "exact_dimensions": summary.get("exact_dimensions"),
            "sampled_dimensions": report.quality_sampled_dimensions,
            "score_bounds": report.quality_score_bounds,
            "accuracy_score": summary["dimension_scores"]["accuracy"],
        }
        assert got == expected, f"[{name}] {got} != {expected}"


def test_wide_integers_with_equal_f64_extrema_keep_accuracy_sampled(tmp_path: Path) -> None:
    """Integers past 2**53 that round to one float are not a constant column.

    The outlier test reads them exactly, so past the column sample accuracy is
    listed as sampled, on every route alike.
    """
    base = 1 << 60  # float spacing here is 256, so base..base+100 is one float
    values = [base + (100 if i % 1_000 == 0 else i % 50) for i in range(40_000)]
    text = "big\n" + "\n".join(str(v) for v in values) + "\n"
    path = tmp_path / "wide.csv"
    path.write_text(text)

    reports = {
        "file": dp.profile(str(path)),
        "bytes": dp.profile(text.encode(), format="csv"),
        "dict": dp.profile({"big": [str(v) for v in values]}),
    }
    for route, report in reports.items():
        quality = report.to_dict()["quality"]
        assert quality["sampled_dimensions"] == ["accuracy"], (route, quality["sampled_dimensions"])
        confidence = json.loads(report.to_json())["quality"]["confidence"]
        assert confidence == "Exact", (route, confidence)


def test_exact_accuracy_rules_keep_the_score_exact_while_outlier_diagnostics_are_sampled(
    tmp_path: Path,
) -> None:
    """A range rule keeps accuracy scored and exact while its outlier fences are sampled.

    The lists record the sampling (accuracy is sampled), the summary marks it as
    diagnostic only, and no score reads it: confidence stays exact, no bounds
    are drawn, and a ``full_source`` gate on accuracy stays decided.
    """
    rows = ["age,amount"]
    rows += [f"{18 + (i * 7) % 70},{1 + (i * 13) % 997}.{i % 100:02d}" for i in range(40_000)]
    path = tmp_path / "rules_past_sample.csv"
    path.write_text("\n".join(rows) + "\n")
    report = dp.profile(str(path))

    contributions = report.to_dict()["quality"]["accuracy"]["contributions"]
    assert any(
        c["component"] == "range_rule" and c["scored"] and c["coverage"] == "complete"
        for c in contributions
    ), contributions
    assert any(
        c["component"] == "outliers" and not c["scored"] and c["coverage"] != "complete"
        for c in contributions
    ), contributions

    quality = report.to_dict()["quality"]
    assert quality["sampled_dimensions"] == ["accuracy"]
    assert "accuracy" not in quality["exact_dimensions"]
    assert quality["diagnostic_sampled_dimensions"] == ["accuracy"]
    assert json.loads(report.to_json())["quality"]["confidence"] == "Exact"
    assert quality.get("score_bounds") is None
    assert quality["dimension_scores"]["accuracy"] is not None

    gate = report.check(
        scope="full_source",
        min_quality_score=50.0,
        min_dimension_scores={"accuracy": 50.0},
    )
    assert gate.verdict == "pass", gate
    for check in gate.checks:
        assert check.status == "passed", check
        assert check.evidence == {"coverage": "complete"}, check


def test_a_flat_summary_keeps_exact_accuracy_rules_exact_in_compare(tmp_path: Path) -> None:
    """A summary loaded back from ``to_dict()`` keeps the label that says
    accuracy's sampling stays out of its score, so ``compare()`` and a baseline
    read the same complete evidence as from the native report."""
    rows = ["age,amount"]
    rows += [f"{18 + (i * 7) % 70},{1 + (i * 13) % 997}.{i % 100:02d}" for i in range(40_000)]
    path = tmp_path / "rules_past_sample.csv"
    path.write_text("\n".join(rows) + "\n")
    report = dp.profile(str(path))
    flat = dp.ProfileReport.from_dict(report.to_dict())

    assert flat.to_dict()["quality"]["diagnostic_sampled_dimensions"] == ["accuracy"]
    complete = {"a": {"coverage": "complete"}, "b": {"coverage": "complete"}}
    for a, b in [(flat, report), (report, flat), (flat, flat)]:
        delta = a.compare(b)
        assert delta["quality_score"]["evidence"] == complete, delta["quality_score"]
        assert delta["dimensions"]["accuracy"]["evidence"] == complete, delta["dimensions"]


def test_coinciding_sample_quartiles_list_accuracy_alike_on_every_route(tmp_path: Path) -> None:
    """Past the column sample, accuracy is listed as sampled on every route even
    when the sampled quartiles coincide and the outlier test cannot run: the
    in-memory route agrees with the file route."""
    values = [30] * 39_999 + [31]
    path = tmp_path / "coinciding.csv"
    path.write_text("x\n" + "\n".join(str(v) for v in values) + "\n")
    routes = {
        "file": dp.profile(str(path)),
        "dict": dp.profile({"x": values}),
    }
    for label, report in routes.items():
        assert report.quality_sampled_dimensions == ["accuracy"], label
