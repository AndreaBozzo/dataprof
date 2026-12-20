"""Whole rows decide whether a source refreshed (#1636)."""

import json
from pathlib import Path
from typing import Any

import dataprof as dp
import pyarrow as pa
import pytest
from dataprof.check import __main__ as entrypoint
from test_unchanged_content_gate import CHANGED, ROUTES, ROWS, _csv, _seen

MOVED = {"code": ["A", "B", "C"], "amount": [2, 1, 3]}
REORDERED = {name: list(reversed(values)) for name, values in ROWS.items()}


def test_whole_rows_across_routes(tmp_path: Path) -> None:
    routes = dict(ROUTES)
    routes["arrow iterable"] = lambda tmp, rows: (
        iter(pa.table(rows).to_batches(max_chunksize=1)),
        {},
    )
    routes["raw bytes"] = lambda tmp, rows: (_csv(rows).encode(), {"format": "csv"})
    wrong: list[tuple[Any, ...]] = []
    fingerprints: dict[str, str | None] = {}
    for route, build in routes.items():

        def read(rows: dict[str, list[Any]], day: str, build: Any = build) -> dp.ProfileReport:
            source, options = build(tmp_path, rows)
            return dp.profile(source, reference_date=day, **options)

        baseline = read(ROWS, "2026-01-01")
        legacy = json.loads(baseline.to_json())
        del legacy["row_fingerprint"]
        del legacy["metric_semantics"]["row_fingerprint"]
        old = dp.ProfileReport.from_json(json.dumps(legacy))
        for label, rows, status, days in [
            ("same", ROWS, "failed", 2),
            ("reordered", REORDERED, "failed", 2),
            ("moved", MOVED, "passed", 0),
            ("changed", CHANGED, "passed", 0),
        ]:
            current = read(rows, "2026-01-03")
            if label == "moved":
                (legacy_check,) = current.check(baseline=old, max_unchanged_days=1).checks
                if (
                    legacy_check.status != "not_evaluated"
                    or not legacy_check.reason
                    or legacy_check.reason["reason"] != "fingerprint_unavailable"
                ):
                    wrong.append((route, label, "old baseline", legacy_check))
            fp = current.row_fingerprint
            expected = fingerprints.setdefault(label, fp)
            (check,) = current.check(baseline=baseline, max_unchanged_days=1).checks
            if (
                not fp
                or fp != expected
                or (check.status, check.observed) != (status, days)
                or (fp == baseline.row_fingerprint) != (days == 2)
                or (_seen(current.for_promotion(baseline))["first"] == "2026-01-01") != (days == 2)
                or json.loads(current.to_json()).get("row_fingerprint") != fp
                or dp.ProfileReport.from_dict(current.to_dict()).row_fingerprint != fp
            ):
                wrong.append((route, label, fp, expected, check))
    assert not wrong, wrong


def test_missing_row_evidence_and_definition() -> None:
    baseline = dp.profile(ROWS, reference_date="2026-01-01")
    current = dp.profile(MOVED, reference_date="2026-01-03")
    for key, reason in [
        ("row_fingerprint", "fingerprint_unavailable"),
        ("metric_semantics", "definition_not_comparable"),
    ]:
        document = json.loads(baseline.to_json())
        if key == "row_fingerprint":
            del document[key]
        else:
            del document[key]["row_fingerprint"]
        old = dp.ProfileReport.from_json(json.dumps(document))
        (check,) = current.check(baseline=old, max_unchanged_days=1).checks
        assert check.status == "not_evaluated" and check.reason and check.reason["reason"] == reason


def test_canonical_rows_and_incomplete_read() -> None:
    data = b"id,d\n1,01/02/2024\n2,12/31/2024\n3,\n"
    report = dp.profile(data, format="csv")
    assert report.row_fingerprint
    assert (
        report.row_fingerprint
        == dp.profile(
            {"d": ["2024-01-02", "2024-12-31", None], "id": [1.0, 2.0, 3.0]}
        ).row_fingerprint
    )
    partial = dp.profile(data, format="csv", max_rows=1)
    assert partial.row_fingerprint is None and "row_fingerprint" not in partial.to_dict()


def test_command_line_refresh(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    baseline = tmp_path / "old.json"
    dp.profile(ROWS, reference_date="2026-01-01").save(baseline)
    path = tmp_path / "new.csv"
    wrong = []
    for rows, expected in [(ROWS, 1), (REORDERED, 1), (MOVED, 0), (CHANGED, 0)]:
        path.write_text(_csv(rows), encoding="utf-8")
        code = entrypoint.main(
            [
                str(path),
                "--baseline",
                str(baseline),
                "--max-unchanged-days",
                "1",
                "--reference-date",
                "2026-01-03",
            ]
        )
        out = capsys.readouterr()
        if code != expected:
            wrong.append((rows, code, out))
    assert not wrong, wrong


def test_all_null_column_and_late_keys() -> None:
    csv = dp.profile(b"id,d\n1,\n2,\n", format="csv")
    assert csv.row_fingerprint
    arrow = dp.profile(pa.table({"id": [1, 2], "d": pa.nulls(2)}))
    assert arrow.row_fingerprint == csv.row_fingerprint
    late = dp.profile(b'{"id":1}\n{"id":2,"d":null}\n', format="jsonl")
    assert late.row_fingerprint == csv.row_fingerprint


def test_missing_or_malformed_row_evidence() -> None:
    report = dp.profile(ROWS)
    for malformed in [None, "", "F" * 32, 123]:
        with pytest.raises(ValueError):
            dp.ProfileReport.from_dict({**report.to_dict(), "row_fingerprint": malformed})
        document = json.loads(report.to_json())
        document["row_fingerprint"] = malformed
        with pytest.raises(ValueError):
            dp.ProfileReport.from_json(json.dumps(document))


def test_duplicate_multiplicity_and_null_placement() -> None:
    baseline = dp.profile(
        {"id": [1, 1, 2, 2], "city": ["Rome", "Rome", None, None]}, reference_date="2026-01-01"
    )
    moved = dp.profile(
        {"id": [1, 1, 2, 2], "city": [None, None, "Rome", "Rome"]}, reference_date="2026-01-03"
    )
    assert moved.check(baseline=baseline, max_unchanged_days=1).passed
    assert moved.row_fingerprint != baseline.row_fingerprint


def test_digest_still_settles_old_baseline() -> None:
    data = _csv(ROWS).encode()
    doc = json.loads(dp.profile(data, format="csv", reference_date="2026-01-01").to_json())
    del doc["row_fingerprint"]
    old = dp.ProfileReport.from_json(json.dumps(doc))
    current = dp.profile(data, format="csv", reference_date="2026-01-03")
    assert current.check(baseline=old, max_unchanged_days=1).verdict == "fail"


def test_fieldless_records_are_rows() -> None:
    # Records with no fields are still rows (#1646): they match the other
    # routes, and the row count moves the fingerprint.
    jsonl = dp.profile(b"{}\n{}\n", format="jsonl", reference_date="2025-01-01")
    two = dp.profile([{}, {}], reference_date="2025-01-20")
    three = dp.profile([{}, {}, {}])
    assert two.row_fingerprint == jsonl.row_fingerprint
    assert three.row_fingerprint not in (None, jsonl.row_fingerprint)
    assert two.check(baseline=jsonl, max_unchanged_days=5).verdict == "fail"
