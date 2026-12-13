"""Semantic hints on database queries match file profiling (#1450).

``positive_columns``, ``identifier_columns``, ``temporal_columns``, and
``temporal_pairs`` apply to database queries over SQLite, PostgreSQL, and
MySQL the same way they apply to files on disk, in both report dialects,
including binding evidence, recorded settings, ``compare()``, and gates.

SQLite runs everywhere database support is compiled in. PostgreSQL and MySQL
run when ``POSTGRES_TEST_URL`` and ``MYSQL_TEST_URL`` are set.

``tests/it/database_semantic_hints.rs`` is the Rust twin.
"""

from __future__ import annotations

import asyncio
import json
import os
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

if not dp.capabilities().database:
    pytest.skip(
        "Database features not compiled (need --features python-async,database,sqlite)",
        allow_module_level=True,
    )

REFERENCE_DATE = "2026-06-10"

ROWS = [
    (1001, 101325, "2021-06-09", "2020-01-01", "2026-01-01", "2026-02-01", "alpha"),
    (1002, -500, "2021-06-10", "2024-01-01", "2026-03-10", "2026-03-01", "beta"),
    (1002, 100900, "bad-date-1", "2025-01-01", "2026-04-01", "2026-04-01", "gamma"),
    (1004, -12, "2026-06-11", "2026-06-10", "2026-05-01", "2026-04-15", "delta"),
    (100000, 101100, "not-a-date", "2026-06-12", "2026-06-01", "2026-06-05", "epsilon"),
]

HEADERS = ("order_id", "pressure", "updated_at", "recorded_on", "phase_a", "phase_b", "note")

ALL_HINTS: dict[str, Any] = {
    "reference_date": REFERENCE_DATE,
    "positive_columns": ["pressure"],
    "identifier_columns": ["order_id"],
    "temporal_columns": ["updated_at", "recorded_on"],
    "temporal_pairs": [("phase_a", "phase_b")],
}


def _csv_path(tmp_path: Path) -> Path:
    path = tmp_path / "hints.csv"
    lines = [",".join(HEADERS)]
    lines.extend(",".join(str(v) for v in row) for row in ROWS)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _query_for(dialect: str) -> str:
    def date_expr(value: str) -> str:
        if dialect == "postgres":
            return f"DATE '{value}'"
        if dialect == "mysql":
            return f"CAST('{value}' AS DATE)"
        return f"'{value}'"

    def text_expr(value: str) -> str:
        if dialect == "postgres":
            return f"'{value}'::text"
        return f"'{value}'"

    parts: list[str] = []
    for index, (order_id, pressure, updated_at, recorded_on, phase_a, phase_b, note) in enumerate(
        ROWS
    ):
        if index == 0:
            parts.append(
                f"SELECT {order_id} AS order_id, {pressure} AS pressure, "
                f"{text_expr(updated_at)} AS updated_at, {date_expr(recorded_on)} AS recorded_on, "
                f"{date_expr(phase_a)} AS phase_a, {date_expr(phase_b)} AS phase_b, "
                f"{text_expr(note)} AS note"
            )
        else:
            parts.append(
                f"SELECT {order_id}, {pressure}, {text_expr(updated_at)}, "
                f"{date_expr(recorded_on)}, {date_expr(phase_a)}, "
                f"{date_expr(phase_b)}, {text_expr(note)}"
            )
    return " UNION ALL ".join(parts)


def _targets(tmp_path: Path) -> list[tuple[str, str, str]]:
    connectors = set(dp.capabilities().database_connectors)
    targets: list[tuple[str, str, str]] = []
    if "sqlite" in connectors:
        db_path = tmp_path / "hints.db"
        db_path.touch()
        targets.append(("sqlite", str(db_path), _query_for("sqlite")))
    if "postgres" in connectors and os.environ.get("POSTGRES_TEST_URL"):
        targets.append(("postgres", os.environ["POSTGRES_TEST_URL"], _query_for("postgres")))
    if "mysql" in connectors and os.environ.get("MYSQL_TEST_URL"):
        targets.append(("mysql", os.environ["MYSQL_TEST_URL"], _query_for("mysql")))
    return targets


def _run_query(
    url: str,
    query: str,
    *,
    calculate_quality: bool | None = None,
    **config_kwargs: Any,
) -> dp.ProfileReport:
    config = dp._dataprof.ProfilerConfig(**config_kwargs) if config_kwargs else None
    return asyncio.run(
        dp.analyze_database_async(
            url,
            query,
            calculate_quality=calculate_quality,
            config=config,
        )
    )


def _compare_against_csv(
    wrong: list[str],
    route: str,
    csv: dp.ProfileReport,
    db: dp.ProfileReport,
) -> None:
    csv_sum = csv.to_dict()
    db_sum = db.to_dict()
    csv_doc = json.loads(csv.to_json())
    db_doc = json.loads(db.to_json())

    def check(hint: str, field: str, got: Any, want: Any) -> None:
        if got != want:
            wrong.append(f"({route}, {hint}, {field}): got {got!r} != want {want!r}")

    # 1. Timeliness (temporal_columns + temporal_pairs)
    for field in (
        "stale_data_ratio",
        "invalid_date_values",
        "future_dates_count",
        "date_values_checked",
        "temporal_pairs_checked",
        "temporal_violations",
        "clock",
    ):
        check(
            "temporal",
            f"summary.timeliness.{field}",
            db_sum["quality"]["timeliness"][field],
            csv_sum["quality"]["timeliness"][field],
        )
        check(
            "temporal",
            f"doc.timeliness.{field}",
            db_doc["quality"]["metrics"]["timeliness"][field],
            csv_doc["quality"]["metrics"]["timeliness"][field],
        )
    check(
        "temporal",
        "doc.timeliness.contributions",
        db_doc["quality"]["metrics"]["timeliness"]["contributions"],
        csv_doc["quality"]["metrics"]["timeliness"]["contributions"],
    )
    check(
        "temporal",
        "summary.dimension_scores.timeliness",
        db_sum["quality"]["dimension_scores"]["timeliness"],
        csv_sum["quality"]["dimension_scores"]["timeliness"],
    )

    # 2. Positive columns (accuracy)
    for field in (
        "negative_values_in_positive",
        "rule_values_checked",
        "outlier_ratio",
        "contributions",
    ):
        check(
            "positive",
            f"doc.accuracy.{field}",
            db_doc["quality"]["metrics"]["accuracy"][field],
            csv_doc["quality"]["metrics"]["accuracy"][field],
        )
    check(
        "positive",
        "summary.dimension_scores.accuracy",
        db_sum["quality"]["dimension_scores"]["accuracy"],
        csv_sum["quality"]["dimension_scores"]["accuracy"],
    )

    # 3. Identifier columns (typing, stats, uniqueness key)
    order_id = db["order_id"]
    check("identifier", "order_id.data_type", order_id.data_type, "identifier")
    check("identifier", "order_id.mean", order_id.mean, None)
    for field in ("key_column", "key_uniqueness", "contributions"):
        check(
            "identifier",
            f"doc.uniqueness.{field}",
            db_doc["quality"]["metrics"]["uniqueness"][field],
            csv_doc["quality"]["metrics"]["uniqueness"][field],
        )
    check(
        "identifier",
        "summary.dimension_scores.uniqueness",
        db_sum["quality"]["dimension_scores"]["uniqueness"],
        csv_sum["quality"]["dimension_scores"]["uniqueness"],
    )

    # 4. Recorded hints and settings in both dialects
    check(
        "recorded",
        "doc.semantic_hint_bindings",
        db_doc["semantic_hint_bindings"],
        csv_doc["semantic_hint_bindings"],
    )
    check(
        "recorded",
        "summary.semantic_hint_bindings",
        db_sum["semantic_hint_bindings"],
        csv_sum["semantic_hint_bindings"],
    )
    check(
        "recorded",
        "doc.analysis_settings.temporal_pairs",
        db_doc["analysis_settings"]["temporal_pairs"],
        csv_doc["analysis_settings"]["temporal_pairs"],
    )
    check(
        "recorded",
        "summary.analysis_settings.temporal_pairs",
        db_sum["analysis_settings"]["temporal_pairs"],
        csv_sum["analysis_settings"]["temporal_pairs"],
    )

    # 5. compare() in both native and flat-summary dialects
    for dialect_label, left, right in (
        ("native", csv, db),
        ("flat", dp.ProfileReport.from_dict(csv_sum), dp.ProfileReport.from_dict(db_sum)),
    ):
        delta = left.compare(right)
        check(
            "recorded",
            f"compare.{dialect_label}.semantic_hints.same",
            delta["configuration"]["semantic_hints"]["same"],
            True,
        )
        check(
            "recorded",
            f"compare.{dialect_label}.temporal_pairs.same",
            delta["configuration"]["temporal_pairs"]["same"],
            True,
        )


def test_database_queries_match_csv_for_all_four_semantic_hints(tmp_path: Path) -> None:
    csv = dp.profile(_csv_path(tmp_path), **ALL_HINTS)

    # Guard the fixture so every hint produces a non-vacuous effect.
    assert csv.quality is not None
    assert csv.quality.timeliness is not None
    assert csv.quality.timeliness["stale_data_ratio"] > 0.0
    assert csv.quality.timeliness["invalid_date_values"] == 2
    assert csv.quality.timeliness["future_dates_count"] == 2
    assert csv.quality.timeliness["temporal_pairs_checked"] == 5
    assert csv.quality.timeliness["temporal_violations"] == 2
    assert csv.quality.accuracy is not None
    assert csv.quality.accuracy["negative_values_in_positive"] == 2
    assert csv.quality.accuracy["rule_values_checked"] == 5
    assert csv.quality.accuracy["outlier_ratio"] == 0.0
    assert csv.quality.uniqueness is not None
    assert csv.quality.uniqueness["key_column"] == "order_id"
    assert csv.quality.uniqueness["key_uniqueness"] == 80.0

    targets = _targets(tmp_path)
    if not targets:
        pytest.skip("no database target: SQLite not compiled and no server URL set")

    wrong: list[str] = []
    for label, url, query in targets:
        db = _run_query(url, query, **ALL_HINTS)
        _compare_against_csv(wrong, f"{label}::analyze_database_async", csv, db)

        # Gate sees setting_changed between unhinted and hinted DB reports.
        unhinted = _run_query(url, query, reference_date=REFERENCE_DATE)
        delta = unhinted.compare(db)
        if delta["configuration"]["semantic_hints"]["same"] is not False:
            wrong.append(
                f"({label}::gate, recorded, semantic_hints.same): "
                f"{delta['configuration']['semantic_hints']}"
            )
        if delta["configuration"]["temporal_pairs"]["same"] is not False:
            wrong.append(
                f"({label}::gate, recorded, temporal_pairs.same): "
                f"{delta['configuration']['temporal_pairs']}"
            )
        gate_result = db.check(
            baseline=unhinted,
            max_dimension_score_drops={"timeliness": 5.0, "accuracy": 5.0},
        ).to_dict()
        reasons = {
            check.get("reason")
            for check in gate_result.get("checks", [])
            if check.get("status") == "not_evaluated"
        }
        if "setting_changed" not in reasons:
            wrong.append(f"({label}::gate, recorded, checks): {gate_result.get('checks')!r}")

    assert not wrong, "\n".join(wrong)


def test_database_semantic_hint_validation_matches_files(tmp_path: Path) -> None:
    targets = _targets(tmp_path)
    if not targets:
        pytest.skip("no database target: SQLite not compiled and no server URL set")

    wrong: list[str] = []
    for label, url, query in targets:

        def expect_value_error(
            hint: str,
            case: str,
            needles: tuple[str, ...],
            *,
            calculate_quality: bool | None = None,
            **kwargs: Any,
        ) -> None:
            try:
                _run_query(url, query, calculate_quality=calculate_quality, **kwargs)
            except ValueError as err:
                text = str(err)
                for needle in needles:
                    if needle not in text:
                        wrong.append(f"({label}, {hint}, {case}): error missing {needle!r}: {text}")
            except Exception as err:  # noqa: BLE001
                wrong.append(
                    f"({label}, {hint}, {case}): expected ValueError, "
                    f"got {type(err).__name__}: {err}"
                )
            else:
                wrong.append(f"({label}, {hint}, {case}): expected ValueError, succeeded")

        expect_value_error(
            "positive_columns",
            "unknown",
            ("'missing'", "positive_columns"),
            positive_columns=["missing"],
        )
        expect_value_error(
            "identifier_columns",
            "unknown",
            ("'missing'", "identifier_columns"),
            identifier_columns=["missing"],
        )
        expect_value_error(
            "temporal_columns",
            "unknown",
            ("'missing'", "temporal_columns"),
            temporal_columns=["missing"],
        )
        expect_value_error(
            "temporal_pairs",
            "unknown",
            ("'missing'", "temporal_pairs"),
            temporal_pairs=[("phase_a", "missing")],
        )
        expect_value_error(
            "positive_columns",
            "inert",
            ("'note'", "positive_columns", "0 of 5"),
            positive_columns=["note"],
        )
        expect_value_error(
            "temporal_columns",
            "inert",
            ("'note'", "temporal_columns", "0 of 5"),
            temporal_columns=["note"],
        )
        expect_value_error(
            "temporal_pairs",
            "inert",
            ("'note'", "temporal_pairs", "0 of 5"),
            temporal_pairs=[("note", "phase_b")],
        )
        expect_value_error(
            "temporal_pairs",
            "self_pair",
            ("temporal_pairs", "phase_a"),
            temporal_pairs=[("phase_a", "phase_a")],
        )
        expect_value_error(
            "temporal_pairs",
            "reversed_pair",
            ("temporal_pairs", "phase_a", "phase_b"),
            temporal_pairs=[("phase_a", "phase_b"), ("phase_b", "phase_a")],
        )
        expect_value_error(
            "positive_columns",
            "projected_out",
            ("'pressure'", "positive_columns"),
            columns=["order_id"],
            positive_columns=["pressure"],
        )
        expect_value_error(
            "temporal_columns",
            "calculate_quality_false",
            ("Quality metric pack",),
            calculate_quality=False,
            temporal_columns=["updated_at"],
        )
        expect_value_error(
            "positive_columns",
            "schema_only",
            ("Quality metric pack",),
            metrics=["schema"],
            positive_columns=["pressure"],
        )

        # Identifier hint works without quality.
        modes: tuple[tuple[str, bool | None, dict[str, Any]], ...] = (
            ("calculate_quality_false", False, {}),
            ("schema_only", None, {"metrics": ["schema"]}),
        )
        for mode, calc_quality, kwargs in modes:
            try:
                report = _run_query(
                    url,
                    query,
                    calculate_quality=calc_quality,
                    identifier_columns=["order_id"],
                    **kwargs,
                )
            except Exception as err:  # noqa: BLE001
                wrong.append(f"({label}, identifier_columns, {mode}): {err}")
            else:
                if report["order_id"].data_type != "identifier":
                    wrong.append(
                        f"({label}, identifier_columns, {mode}): got {report['order_id'].data_type}"
                    )
                if report.quality is not None:
                    wrong.append(f"({label}, identifier_columns, {mode}): expected quality None")

        # Zero-row query with valid hints succeeds.
        zero_query = f"SELECT * FROM ({query}) AS q WHERE 1 = 0"
        try:
            zero_report = _run_query(url, zero_query, **ALL_HINTS)
        except Exception as err:  # noqa: BLE001
            wrong.append(f"({label}, all_hints, zero_rows): {err}")
        else:
            if zero_report.rows != 0 or len(zero_report.semantic_hint_bindings) != 6:
                wrong.append(
                    f"({label}, all_hints, zero_rows): rows={zero_report.rows}, "
                    f"bindings={zero_report.semantic_hint_bindings}"
                )

    assert not wrong, "\n".join(wrong)
