"""The gate's freshness ceiling, ``max_date_age`` (#1290).

`tests/it/date_age_gate.rs` is the Rust twin. Here the extra routes are the
Python ones: dicts of strings and of dates, pandas and Arrow inputs, CSV
bytes, a report read back from ``to_json()``, and the ``python -m
dataprof.check`` flag and policy-file key.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from dataprof.asyncio import profile_bytes
from dataprof.check import __main__ as entrypoint

pa = pytest.importorskip("pyarrow")
pd = pytest.importorskip("pandas")

DATES = ["2025-12-15", "2025-12-16", "2025-12-17"]


def _csv(dates: list[str]) -> bytes:
    return ("published_at,x\n" + "".join(f"{d},{i}\n" for i, d in enumerate(dates))).encode()


def _days(dates: list[str]) -> list[dt.date]:
    return [dt.date.fromisoformat(d) for d in dates]


ROUTES: dict[str, Callable[[list[str], str], dp.ProfileReport]] = {
    "dict of strings": lambda dates, ref: dp.profile(
        {"published_at": dates, "x": list(range(len(dates)))}, reference_date=ref
    ),
    "dict of dates": lambda dates, ref: dp.profile(
        {"published_at": _days(dates), "x": list(range(len(dates)))}, reference_date=ref
    ),
    "pandas datetime64": lambda dates, ref: dp.profile(
        pd.DataFrame({"published_at": pd.to_datetime(dates), "x": range(len(dates))}),
        reference_date=ref,
    ),
    "arrow date32": lambda dates, ref: dp.profile(
        pa.table({"published_at": pa.array(_days(dates)), "x": list(range(len(dates)))}),
        reference_date=ref,
    ),
    "arrow timestamp utc": lambda dates, ref: dp.profile(
        pa.table(
            {
                "published_at": pa.array(
                    [dt.datetime.fromisoformat(d + "T23:30:00") for d in dates],
                    pa.timestamp("us", tz="UTC"),
                ),
                "x": list(range(len(dates))),
            }
        ),
        reference_date=ref,
    ),
    "csv bytes": lambda dates, ref: dp.profile(_csv(dates), format="csv", reference_date=ref),
    "to_json": lambda dates, ref: dp.ProfileReport.from_json(
        dp.profile(_csv(dates), format="csv", reference_date=ref).to_json()
    ),
}


def _check(result: dp.QualityGateResult) -> dp.QualityCheck:
    (check,) = [check for check in result.checks if check.code == "max_date_age"]
    return check


def _status(check: dp.QualityCheck) -> str:
    return check.status if check.reason is None else check.reason["reason"]


#: (case, reference date, allowance in days, status, age in days)
CASES: list[tuple[str, str, int, str, int]] = [
    ("287 days stale", "2026-09-30", 3, "failed", 287),
    ("one day past the allowance", "2025-12-21", 3, "failed", 4),
    ("at the allowance", "2025-12-20", 3, "passed", 3),
    ("same day, zero allowance", "2025-12-17", 0, "passed", 0),
    ("newest date in the future", "2025-12-10", 0, "passed", -7),
]


def test_every_python_route_counts_the_same_age():
    wrong = []
    for case, reference, days, expected, age in CASES:
        for route, profile in ROUTES.items():
            check = _check(profile(DATES, reference).check(max_date_age={"published_at": days}))
            if (_status(check), check.observed) != (expected, age):
                wrong.append(f"{case} [{route}]: {_status(check)} {check.observed}")
    assert not wrong, "\n".join(wrong)


def test_the_issue_case_fails_where_every_other_rule_passes():
    report = dp.profile(_csv(DATES), format="csv", reference_date="2026-09-30")
    policy: dict[str, Any] = {
        "min_rows": 1,
        "require_columns": ["published_at"],
        "max_null_count": {"published_at": 0},
    }
    assert report.check(**policy).verdict == "pass"
    result = report.check(**policy, max_date_age={"published_at": 3})
    assert result.verdict == "fail"
    assert _check(result).to_dict() == {
        "code": "max_date_age",
        "column": "published_at",
        "expected": {"comparison": "at_most", "value": 3},
        "observed": 287,
        "scope": "full_source",
        "evidence": {"coverage": "complete"},
        "status": "failed",
        "message": "this column's newest date is older than the allowed age",
    }


def _without_date_statistics(report: dp.ProfileReport) -> dp.ProfileReport:
    """The report as a release before ``date_statistics`` was recorded wrote it."""
    document = json.loads(report.to_json())
    assert document["metric_semantics"].pop("date_statistics") == "every_value"
    return dp.ProfileReport.from_json(json.dumps(document))


def test_a_newest_date_past_the_sample_is_decided_on_a_complete_scan(
    tmp_path: Path,
):
    start = dt.date(2020, 1, 1)
    stale = [str(start + dt.timedelta(days=i % 1000)) for i in range(30_000)]
    path = tmp_path / "stale.csv"
    path.write_bytes(_csv(stale))
    report = dp.profile(str(path), reference_date="2026-09-30")
    full = _check(report.check(max_date_age={"published_at": 3}))
    assert (full.status, full.evidence) == ("failed", {"coverage": "complete"})

    # A report saved before the record computed its dates from the sample.
    saved = _without_date_statistics(report)
    full = _check(saved.check(max_date_age={"published_at": 3}))
    assert (_status(full), full.evidence) == (
        "evidence_incomplete",
        {"coverage": "incomplete", "reason": "quality_sampled"},
    )
    observed = _check(saved.check(max_date_age={"published_at": 3}, scope="observed"))
    assert observed.status == "failed"

    path.write_bytes(_csv(["2026-09-29"] * 30_000))
    fresh = _check(
        dp.profile(str(path), reference_date="2026-09-30").check(max_date_age={"published_at": 3})
    )
    assert (fresh.status, fresh.observed) == ("passed", 1)

    # CSV bytes are profiled in memory, over every value.
    in_memory = _check(
        dp.profile(_csv(stale), format="csv", reference_date="2026-09-30").check(
            max_date_age={"published_at": 3}
        )
    )
    assert (in_memory.status, in_memory.evidence) == ("failed", {"coverage": "complete"})


def test_a_column_without_a_newest_date_is_never_a_pass():
    report = dp.profile(_csv(DATES), format="csv", reference_date="2026-09-30")
    cases = {
        "x": "not_assessed",
        "missing": "column_not_profiled",
    }
    for column, reason in cases.items():
        result = report.check(max_date_age={column: 3})
        assert (result.verdict, _status(_check(result))) == ("inconclusive", reason), column
    all_null = dp.profile(
        pa.table({"published_at": pa.array([None, None], pa.date32())}),
        reference_date="2026-09-30",
    )
    assert _status(_check(all_null.check(max_date_age={"published_at": 3}))) == "not_assessed"
    no_quality = dp.profile(
        _csv(DATES), format="csv", reference_date="2026-09-30", metrics=["schema", "statistics"]
    )
    assert (
        _status(_check(no_quality.check(max_date_age={"published_at": 3}))) == "quality_unavailable"
    )
    document = json.loads(report.to_json())
    del document["quality"]["metrics"]["timeliness"]["clock"]
    no_clock = _check(
        dp.ProfileReport.from_json(json.dumps(document)).check(max_date_age={"published_at": 3})
    )
    assert no_clock.reason == {"reason": "setting_unrecorded", "setting": "timeliness_clock"}


#: The issue's case (#1333): a fresh date, then a value that is not one.
CORRUPT = ["2026-06-01", "corrupt"]


def _corrupt_csv() -> bytes:
    return _csv(CORRUPT)


def test_a_partial_read_passes_a_fresh_date_only_when_the_source_declared_its_type(
    tmp_path: Path,
):
    # Read whole, the column is text and has no newest date; read in part,
    # the rows left out are the ones that type it so. A declared date type
    # keeps every value a date, so a partial read still passes a fresh one.
    path = tmp_path / "corrupt.csv"
    path.write_bytes(_corrupt_csv())
    ref = "2026-06-01"
    fresh = [dt.date(2026, 6, 1)] * 2

    def stream(cap: int | None) -> dp.ProfileReport:
        return asyncio.run(
            profile_bytes(_corrupt_csv(), format="csv", max_rows=cap, reference_date=ref)
        )

    # route -> (profile with a cap of one row or a sample, or whole; expected partial, whole)
    routes: dict[str, tuple[Callable[[bool], dp.ProfileReport], str, str]] = {
        "csv path": (
            lambda part: dp.profile(str(path), max_rows=1 if part else None, reference_date=ref),
            "evidence_incomplete",
            "not_assessed",
        ),
        "csv path sampled": (
            lambda part: dp.profile(
                str(path),
                sampling=dp.SamplingStrategy.systematic(2) if part else None,
                reference_date=ref,
            ),
            "evidence_incomplete",
            "not_assessed",
        ),
        "csv bytes": (
            lambda part: dp.profile(
                _corrupt_csv(), format="csv", max_rows=1 if part else None, reference_date=ref
            ),
            "evidence_incomplete",
            "not_assessed",
        ),
        "async csv bytes": (
            lambda part: stream(1 if part else None),
            "evidence_incomplete",
            "not_assessed",
        ),
        "dict of strings": (
            lambda part: dp.profile(
                {"published_at": CORRUPT}, max_rows=1 if part else None, reference_date=ref
            ),
            "evidence_incomplete",
            "not_assessed",
        ),
        "list of records": (
            lambda part: dp.profile(
                [{"published_at": value} for value in CORRUPT],
                max_rows=1 if part else None,
                reference_date=ref,
            ),
            "evidence_incomplete",
            "not_assessed",
        ),
        "pandas strings": (
            lambda part: dp.profile(
                pd.DataFrame({"published_at": CORRUPT}),
                max_rows=1 if part else None,
                reference_date=ref,
            ),
            "evidence_incomplete",
            "not_assessed",
        ),
        "arrow strings": (
            lambda part: dp.profile(
                pa.table({"published_at": CORRUPT}),
                max_rows=1 if part else None,
                reference_date=ref,
            ),
            "evidence_incomplete",
            "not_assessed",
        ),
        "pandas datetime64": (
            lambda part: dp.profile(
                pd.DataFrame({"published_at": pd.to_datetime(fresh)}),
                max_rows=1 if part else None,
                reference_date=ref,
            ),
            "passed",
            "passed",
        ),
        "arrow date32": (
            lambda part: dp.profile(
                pa.table({"published_at": pa.array(fresh)}),
                max_rows=1 if part else None,
                reference_date=ref,
            ),
            "passed",
            "passed",
        ),
    }
    policy: dict[str, Any] = {"max_date_age": {"published_at": 0}}
    wrong = []
    for route, (profile, partial, whole) in routes.items():
        got = tuple(_status(_check(profile(part).check(**policy))) for part in (True, False))
        if got != (partial, whole):
            wrong.append(f"{route}: {got}")
        # The observed scope decides on the rows read, as it always has.
        observed = _check(profile(True).check(**policy, scope="observed"))
        if observed.status != "passed":
            wrong.append(f"{route} observed: {_status(observed)}")
    assert not wrong, "\n".join(wrong)


def test_the_check_entrypoint_leaves_a_capped_inferred_date_open(tmp_path: Path):
    # The command line reads today's date, so the date sits far after it.
    source = tmp_path / "corrupt.csv"
    source.write_bytes(_csv(["2999-01-01", "corrupt"]))
    flag = ["--max-date-age", "published_at=0"]
    assert entrypoint.main([str(source), *flag, "--max-rows", "1"]) == 2
    assert entrypoint.main([str(source), *flag]) == 2


def test_a_partial_read_leaves_a_fresh_slash_date_open_while_its_order_can_change(
    tmp_path: Path,
):
    # Read alone, 01/10/2026 decides no order and is read day-first (1
    # October); the unread 12/31/2025 makes the column month-first, and 01/10
    # becomes 10 January.
    path = tmp_path / "slash.csv"
    path.write_bytes(_csv(["01/10/2026", "12/31/2025"]))
    policy: dict[str, Any] = {"max_date_age": {"published_at": 3}}
    capped = _check(dp.profile(str(path), reference_date="2026-10-02", max_rows=1).check(**policy))
    whole = _check(dp.profile(str(path), reference_date="2026-10-02").check(**policy))
    assert (_status(capped), capped.observed) == ("evidence_incomplete", 1)
    assert (whole.status, whole.observed) == ("failed", 265)

    # Past the retained sample the order is decided over every value read, so
    # a complete scan settles it; a report saved before that record decided
    # it from the sample, a partial read too.
    path.write_bytes(_csv(["01/10/2026"] * 30_000))
    report = dp.profile(str(path), reference_date="2026-10-02")
    assert _check(report.check(**policy)).status == "passed"
    sampled = _check(_without_date_statistics(report).check(**policy))
    assert sampled.reason == {"reason": "evidence_incomplete", "gap": "quality_sampled"}


def test_the_allowance_must_be_whole_days_in_a_mapping():
    report = dp.profile(_csv(DATES), format="csv", reference_date="2026-09-30")
    for bad in (-1, 1.5, "3", True, 1 << 32):
        with pytest.raises(ValueError, match="max_date_age for `published_at` must be"):
            report.check(max_date_age={"published_at": bad})  # ty: ignore[invalid-argument-type]
    with pytest.raises(ValueError, match="max_date_age must map column names"):
        report.check(max_date_age=3)  # ty: ignore[invalid-argument-type]
    with pytest.raises(ValueError, match="no '\\*' form"):
        report.check(max_date_age={"*": 3})
    assert report.check(max_date_age={"published_at": (1 << 32) - 1}).verdict == "pass"


def test_the_check_entrypoint_flag_and_policy_key(tmp_path: Path):
    # The command line reads today's date, so the dates sit far from it.
    source = tmp_path / "orders.csv"
    source.write_bytes(_csv(["2020-01-01"]))
    policy = tmp_path / "policy.json"
    policy.write_text(json.dumps({"max_date_age": {"published_at": 3}}), encoding="utf-8")

    assert entrypoint.main([str(source), "--max-date-age", "published_at=3"]) == 1
    assert entrypoint.main([str(source), "--policy", str(policy)]) == 1
    assert entrypoint.main([str(source), "--max-date-age", "x=3"]) == 2

    source.write_bytes(_csv(["2999-01-01"]))
    assert entrypoint.main([str(source), "--max-date-age", "published_at=3"]) == 0
    assert entrypoint.main([str(source), "--policy", str(policy)]) == 0
