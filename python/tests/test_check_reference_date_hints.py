"""Reference dates and semantic hints through the CI entrypoint (#1467)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from dataprof.check import __main__ as entrypoint

OPENED = "opened,on"
HINTS: dict[str, Any] = {
    "identifier_columns": ["order_id", "customer_id"],
    "temporal_columns": [OPENED, "reviewed_on"],
    "positive_columns": ["amount", "fee"],
    "temporal_pairs": [(OPENED, "closed_on"), ("reviewed_on", "closed_on")],
}
HINT_FLAGS = [
    "--identifier-column",
    "order_id",
    "--identifier-column",
    "customer_id",
    "--temporal-column",
    OPENED,
    "--temporal-column",
    "reviewed_on",
    "--positive-column",
    "amount",
    "--positive-column",
    "fee",
    "--temporal-pair",
    '"opened,on",closed_on',
    "--temporal-pair",
    "reviewed_on,closed_on",
]
COLUMN_TYPES = {"order_id": "identifier", "customer_id": "string"}
TYPE_FLAGS = ["--column-type", "order_id=identifier", "--column-type", "customer_id=string"]


@pytest.fixture
def source(tmp_path: Path) -> Path:
    path = tmp_path / "orders.csv"
    path.write_text(
        'order_id,customer_id,amount,fee,"opened,on",reviewed_on,closed_on\n'
        "101,201,10,-1,2026-03-01,2026-03-03,2026-03-02\n"
        "102,202,-20,2,2026-03-02,2026-03-04,2026-03-04\n"
        "103,203,30,3,2026-03-03,2026-03-04,2026-03-05\n",
        encoding="utf-8",
    )
    return path


def _check_json(
    capsys: pytest.CaptureFixture[str], *args: str | Path
) -> tuple[int, dict[str, Any]]:
    try:
        code = entrypoint.main([*(str(arg) for arg in args), "--json"])
    except SystemExit as exc:
        assert isinstance(exc.code, int)
        code = exc.code
    captured = capsys.readouterr()
    return code, json.loads(captured.out)


def _profile_document(report: dp.ProfileReport) -> dict[str, Any]:
    document = json.loads(report.to_json())
    del document["id"], document["timestamp"]
    for key in ("scan_time_ms", "throughput_rows_sec", "memory_peak_mb"):
        document["execution"].pop(key, None)
    return document


def _assert_cases(cases: list[tuple[str, Any, Any]]) -> None:
    wrong = [
        f"{label}: got {got!r}, expected {want!r}" for label, got, want in cases if got != want
    ]
    assert not wrong, "\n".join(wrong)


def test_reference_date_and_hints_match_profile_file(
    source: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "report.json"
    cases = []
    for date, want_code, stale_ratio in [("1900-01-01", 0, 0.0), ("2200-01-01", 1, 100.0)]:
        code, result = _check_json(
            capsys,
            source,
            "--reference-date",
            date,
            *HINT_FLAGS,
            *TYPE_FLAGS,
            "--max-date-age",
            f"{OPENED}=2",
            "--report",
            path,
        )
        expected = dp.profile_file(source, reference_date=date, **HINTS)
        want = expected.check(column_types=COLUMN_TYPES, max_date_age={OPENED: 2})
        actual = _profile_document(dp.ProfileReport.load(path))
        timeliness = actual["quality"]["metrics"]["timeliness"]
        for key, value in _profile_document(expected).items():
            cases.append((f"{date} report {key}", actual.get(key), value))
        cases.extend(
            [
                (f"{date} exit", code, want_code),
                (f"{date} result", result, want.to_dict()),
                (f"{date} clock", timeliness["clock"]["reference_date"], date),
                (f"{date} clock mode", timeliness["clock"]["mode"], "fixed"),
                (f"{date} staleness", timeliness["stale_data_ratio"], stale_ratio),
                (f"{date} pair rows compared", timeliness["temporal_pairs_checked"], 6),
                (f"{date} violations", timeliness["temporal_violations"], 1),
            ]
        )
    code, _ = _check_json(
        capsys,
        source,
        "--reference-date",
        "2200-01-01",
        "--min-rows",
        "1",
        "--report",
        path,
    )
    inferred = _profile_document(dp.ProfileReport.load(path))
    cases.extend(
        [
            ("without temporal columns exit", code, 0),
            (
                "without temporal columns staleness",
                inferred["quality"]["metrics"]["timeliness"]["stale_data_ratio"],
                0.0,
            ),
        ]
    )
    _assert_cases(cases)


def test_bad_profiling_options_use_the_api_errors(
    source: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cases = []
    inputs: list[tuple[list[str], dict[str, Any], str]] = [
        (["--reference-date", "2026-2-03"], {"reference_date": "2026-2-03"}, "argument"),
        (["--reference-date", "2026-02-29"], {"reference_date": "2026-02-29"}, "argument"),
        (["--temporal-pair", "reviewed_on"], {"temporal_pairs": [("reviewed_on",)]}, "argument"),
        (
            ["--temporal-pair", "reviewed_on,closed_on,amount"],
            {"temporal_pairs": [("reviewed_on", "closed_on", "amount")]},
            "argument",
        ),
        (
            [
                "--identifier-column",
                "absent_id",
                "--positive-column",
                "absent_amount",
                "--temporal-column",
                "absent_date",
                "--temporal-pair",
                "reviewed_on,absent_end",
            ],
            {
                "identifier_columns": ["absent_id"],
                "positive_columns": ["absent_amount"],
                "temporal_columns": ["absent_date"],
                "temporal_pairs": [("reviewed_on", "absent_end")],
            },
            "input",
        ),
        (
            [
                "--temporal-pair",
                "reviewed_on,closed_on",
                "--temporal-pair",
                "closed_on,reviewed_on",
            ],
            {"temporal_pairs": [("reviewed_on", "closed_on"), ("closed_on", "reviewed_on")]},
            "input",
        ),
        (["--temporal-column", "amount"], {"temporal_columns": ["amount"]}, "input"),
        (
            ["--metric", "schema", "--positive-column", "amount"],
            {"metrics": ["schema"], "positive_columns": ["amount"]},
            "input",
        ),
    ]
    for flags, kwargs, kind in inputs:
        try:
            dp.profile_file(source, **kwargs)
        except ValueError as exc:
            message = str(exc)
        else:
            cases.append((f"{flags} API", "accepted", "ValueError"))
            continue
        code, result = _check_json(capsys, source, "--min-rows", "1", *flags)
        error = result.get("error", {})
        cases.extend(
            [
                (f"{flags} exit", code, 3),
                (f"{flags} kind", error.get("kind"), kind),
                (f"{flags} message", error.get("message"), message),
            ]
        )
    code, result = _check_json(capsys, source, "--min-rows", "1", "--temporal-pair", '"reviewed_on')
    cases.extend(
        [
            ("malformed CSV quoting exit", code, 3),
            ("malformed CSV quoting kind", result.get("error", {}).get("kind"), "argument"),
            (
                "malformed CSV quoting message",
                result.get("error", {}).get("message"),
                "argument --temporal-pair: expected START,END with CSV quoting",
            ),
        ]
    )
    _assert_cases(cases)


def test_multi_source_and_saved_baseline(
    source: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    second = tmp_path / "second.csv"
    second.write_bytes(source.read_bytes())
    policy_path = tmp_path / "policy.json"
    policy: dict[str, Any] = {"column_types": COLUMN_TYPES, "max_date_age": {OPENED: 2}}
    policy_path.write_text(json.dumps(policy), encoding="utf-8")
    date = "2026-03-05"
    code, multi = _check_json(
        capsys,
        source,
        second,
        "--policy",
        policy_path,
        "--reference-date",
        date,
        *HINT_FLAGS,
    )
    want_sources = [
        {
            "path": str(path),
            "result": dp.profile_file(path, reference_date=date, **HINTS).check(**policy).to_dict(),
        }
        for path in (source, second)
    ]
    cases = [
        ("multi-source exit", code, 0),
        ("multi-source verdict", multi.get("verdict"), "pass"),
        ("multi-source results", multi.get("sources"), want_sources),
    ]
    baseline_path = tmp_path / "baseline.json"
    baseline = dp.profile_file(source, reference_date=date, **HINTS)
    baseline.save(baseline_path)
    baseline_bytes = baseline_path.read_bytes()
    for run_date, want_code, want_status in [
        (date, 0, "passed"),
        ("2026-03-06", 2, "not_evaluated"),
    ]:
        code, result = _check_json(
            capsys,
            second,
            "--baseline",
            baseline_path,
            "--reference-date",
            run_date,
            *HINT_FLAGS,
            *TYPE_FLAGS,
            "--max-dimension-drop",
            "timeliness=100",
        )
        expected = dp.profile_file(second, reference_date=run_date, **HINTS).check(
            baseline=baseline,
            column_types=COLUMN_TYPES,
            max_dimension_score_drops={"timeliness": 100},
        )
        want = expected.to_dict()
        for document in (result, want):
            candidate = document.get("baseline", {}).get("reports", {}).get("b", {})
            candidate.pop("id", None)
            candidate.pop("timestamp", None)
        statuses = [
            check["status"]
            for check in result.get("checks", [])
            if check["code"] == "max_dimension_score_drop"
        ]
        cases.extend(
            [
                (f"{run_date} baseline exit", code, want_code),
                (f"{run_date} baseline result", result, want),
                (f"{run_date} baseline score check", statuses, [want_status]),
            ]
        )
    cases.append(("baseline file", baseline_path.read_bytes(), baseline_bytes))
    for key, value in {"reference_date": date, **HINTS}.items():
        policy_path.write_text(json.dumps({**policy, key: value}), encoding="utf-8")
        code, result = _check_json(capsys, source, "--policy", policy_path)
        error = result.get("error", {})
        cases.extend(
            [
                (f"policy key {key} exit", code, 3),
                (f"policy key {key} kind", error.get("kind"), "policy"),
                (f"policy key named {key}", key in error.get("message", ""), True),
            ]
        )
    _assert_cases(cases)


def test_column_type_messages_with_and_without_typing_hints(
    source: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report = dp.profile_file(source, **HINTS)
    reading = "this column is typed identifier because identifier_columns names it"
    cases = []
    for column, declared, code, status, message in [
        (
            "order_id",
            "integer",
            1,
            "failed",
            f"{reading}, expected integer. Declare identifier to match the reported type, "
            "or drop the hint to infer the type from the source",
        ),
        ("order_id", "string", 0, "passed", f"{reading}, which satisfies string"),
        ("order_id", "identifier", 0, "passed", f"{reading}, matching identifier"),
        ("amount", "string", 1, "failed", "this column is inferred as integer, expected string"),
        (OPENED, "date", 0, "passed", "this column is inferred as date, matching date"),
    ]:
        got_code, result = _check_json(
            capsys, source, *HINT_FLAGS, "--column-type", f"{column}={declared}"
        )
        expected = report.check(column_types={column: declared})
        cases.extend(
            [
                (f"{column} as {declared} exit", got_code, code),
                (f"{column} as {declared} CLI vs API", result, expected.to_dict()),
                (f"{column} as {declared} API status", expected.checks[0].status, status),
                (f"{column} as {declared} API message", expected.checks[0].message, message),
            ]
        )
    _assert_cases(cases)
