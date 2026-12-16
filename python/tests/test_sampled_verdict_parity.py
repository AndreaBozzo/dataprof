"""A sampled verdict is the verdict of an exact profile, or none (#1307).

Every route keeps a sample of each column's values past 10,000, where the score
bounds, the estimated scores and the sampled quality path decide. Three wrong
verdicts lived there (#1293, #1304, #1305).

One property, per check of the policy:

    The verdict on the sampled source is the verdict on an exact profile of the
    same data, or it is inconclusive.

No route is exact at this size. The reference is the same data at a quarter of
the rows, which fits the sample with the same shares. A case that hangs on one
single value has no such quarter: its reference is the source itself in a dict,
and ``ORACLE`` states the verdict it must have.

Each case places a few values where a sample can choose differently from the
source: a quartile at the boundary between two values, the one slash date that
settles the order, one zero-padded number, a share of numbers, dates or
booleans at a type threshold. The reservoir is seeded, so one dataset gives one
sample; the row order is what varies.

A case that disagrees until its owner lands is listed in ``KNOWN`` by name and
owner, and the test fails when it stops disagreeing, so the list stays true.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import dataprof as dp

ROWS = 40_000
# Each lays the values out in another order: primes, coprime with ROWS.
ORDERS = (7_919, 104_729, 1_299_709)
REFERENCE = "2024-06-01"
DIMENSIONS = (
    "completeness",
    "consistency",
    "uniqueness",
    "accuracy",
    "timeliness",
    "validity",
    "precision",
)
# The finding rules that read the quality block.
QUALITY_FINDINGS = ("duplicate_rows", "future_dates", "key_duplicates", "temporal_order_violations")

Columns = dict[str, list[str]]


def _placed(order: int, blocks: list[tuple[str, int]]) -> list[str]:
    """``blocks`` laid end to end, then read in the order ``order`` gives."""
    values = [value for value, count in blocks for _ in range(count)]
    assert len(values) == ROWS
    return [values[(row * order) % ROWS] for row in range(ROWS)]


def _one_late(common: str, settling: str) -> list[tuple[str, int]]:
    return [(common, ROWS - 1), (settling, 1)]


# name: (columns for a row order, profile options)
CASES: dict[str, tuple[Callable[[int], Columns], dict[str, Any]]] = {
    # Zeros and fives with zeros a few values from 25% or 75%: a quartile is
    # 0 or 5 depending on a handful of values, so the quartiles differ and
    # nothing is an outlier, or they coincide and the column is not tested.
    # Before #1304 coinciding quartiles made every zero or every five an
    # outlier, and a sample could land on the other side of the full scan.
    "first quartile above": (lambda o: {"v": _placed(o, [("0", 10_008), ("5", 29_992)])}, {}),
    "first quartile below": (lambda o: {"v": _placed(o, [("0", 9_992), ("5", 30_008)])}, {}),
    "third quartile above": (lambda o: {"v": _placed(o, [("0", 30_008), ("5", 9_992)])}, {}),
    # One value settles a slash column month-first; the others read either
    # way (#1305). Read month-first, 12/01/2024 lies after the reference date
    # and 01/12/2024 before it.
    "slash date future": (
        lambda o: {"event_date": _placed(o, _one_late("12/01/2024", "12/31/2023"))},
        {},
    ),
    "slash date past": (
        lambda o: {"event_date": _placed(o, _one_late("01/12/2024", "12/31/2023"))},
        {},
    ),
    # Month-first every pair runs forwards; day-first every pair is inverted.
    "slash date pair": (
        lambda o: {
            "start_date": _placed(o, _one_late("01/05/2024", "12/30/2023")),
            "end_date": _placed(o, _one_late("02/03/2024", "12/31/2023")),
        },
        {},
    ),
    # One stray zero-padded value among quantities, and zero-padded values at
    # exactly the 1% that makes the column digit codes, so text (#788). The
    # hundreds are outliers once it is numeric.
    "zero padded": (
        lambda o: {"n": _placed(o, [("10", 20_000), ("20", 19_000), ("900", 999), ("007", 1)])},
        {},
    ),
    "zero padded share": (
        lambda o: {"n": _placed(o, [("10", 20_000), ("20", 18_600), ("900", 1_000), ("007", 400)])},
        {},
    ),
    # Shares exactly at each type threshold (numbers need more than 80%,
    # booleans at least 90%, dates more than 70%), so a sample a few values
    # either side types the column otherwise.
    "numeric share": (lambda o: {"n": _placed(o, [("12", 32_000), ("n/a?", 8_000)])}, {}),
    "boolean share": (lambda o: {"b": _placed(o, [("true", 36_000), ("maybe", 4_000)])}, {}),
    "date share": (lambda o: {"d": _placed(o, [("2024-03-01", 28_000), ("soon", 12_000)])}, {}),
    # A declared key with one repeated value, wherever the order puts it.
    "key duplicate": (
        lambda o: {
            "order_id": [str(row) for row in range(ROWS - 1)] + [str(o % (ROWS - 1))],
            "v": _placed(o, [("1", 20_000), ("2", 20_000)]),
        },
        {"identifier_columns": ["order_id"]},
    ),
}

# Cases that disagree today, with the issue that owns the fix and each
# disagreement as (check group, sampled verdict, reference verdict). A case must show
# exactly these: another disagreement fails, and so does one of these going
# away. The typing cases left when every route typed from every value (#788).
KNOWN: dict[str, tuple[str, set[tuple[str, str, str]]]] = {}

# What the reference must decide, so a case keeps meaning what its comment says.
ORACLE: dict[str, dict[str, str]] = {
    "first quartile above": {"accuracy": "inconclusive"},
    "first quartile below": {"accuracy": "inconclusive"},
    "third quartile above": {"accuracy": "inconclusive"},
    "slash date future": {"forbid future_dates": "fail"},
    "slash date past": {"forbid future_dates": "pass"},
    "slash date pair": {"forbid temporal_order_violations": "pass"},
    "zero padded": {"accuracy": "inconclusive"},
    "zero padded share": {"accuracy": "inconclusive"},
    "key duplicate": {"forbid key_duplicates": "fail"},
}


def _exact(columns: Columns) -> Columns | None:
    """A quarter of the rows with the same shares, or None when a count has no quarter."""
    counts = {name: Counter(values) for name, values in columns.items()}
    if len(counts) > 1 or any(n % 4 for column in counts.values() for n in column.values()):
        return None
    return {
        name: [value for value, n in column.items() for _ in range(n // 4)]
        for name, column in counts.items()
    }


def _csv(columns: Columns) -> str:
    names = list(columns)
    rows = zip(*(columns[name] for name in names), strict=True)
    return ",".join(names) + "\n" + "".join(",".join(row) + "\n" for row in rows)


def _thresholds(score: float | None) -> list[float]:
    """The reference's score and a hundredth either side: the place a sample errs."""
    if score is None:
        return [50.0]
    around = (score - 0.01, score, score + 0.01)
    return sorted({round(t, 2) for t in around if 0 <= t <= 100})


def _checks(oracle: dp.ProfileReport) -> Iterator[tuple[str, str, dict[str, Any]]]:
    """(group, label, policy) for each check, one requirement per policy."""
    scores = json.loads(oracle.to_json())["quality"]["scores"]
    for t in _thresholds(scores["overall_score"]):
        yield "overall", f"min_quality_score {t}", {"min_quality_score": t}
    for dimension in DIMENSIONS:
        for t in _thresholds(scores["dimension_scores"][dimension]):
            policy = {"min_dimension_scores": {dimension: t}}
            yield dimension, f"{dimension} {t}", policy
    for code in QUALITY_FINDINGS:
        yield f"forbid {code}", f"forbid {code}", {"forbid_findings": [code]}


def test_a_sampled_source_gives_the_verdict_of_an_exact_profile_or_none(tmp_path: Path) -> None:
    # Each disagreement as its (group, sampled verdict, reference verdict) and a line.
    wrong: dict[str, list[tuple[tuple[str, str, str], str]]] = {name: [] for name in CASES}
    oracle_wrong = []
    expected_verdicts: set[str] = set()
    exact_cases = set()
    decided = 0
    for name, (build, extra) in CASES.items():
        for order in ORDERS:
            options: dict[str, Any] = dict(extra)
            columns = build(order)
            path = tmp_path / "data.csv"
            path.write_text(_csv(columns), encoding="utf-8")
            quarter = _exact(columns)
            if quarter is not None:
                exact_cases.add(name)
                # Duplicates depend on the row count and are never sampled.
                scored = [d for d in DIMENSIONS if d != "uniqueness"]
                options["quality_dimensions"] = scored
            oracle = dp.profile(quarter or columns, reference_date=REFERENCE, **options)
            report = dp.profile(str(path), reference_date=REFERENCE, **options)
            saved = dp.ProfileReport.from_json(report.to_json())
            for group, label, policy in _checks(oracle):
                expected = oracle.check(**policy).verdict
                expected_verdicts.add(expected)
                want = ORACLE.get(name, {}).get(group)
                if want is not None and expected != want:
                    oracle_wrong.append(f"{name}, order {order}: reference {label} {expected}")
                for form, got in (("run", report), ("saved", saved)):
                    verdict = got.check(**policy).verdict
                    decided += verdict != "inconclusive"
                    if verdict not in {expected, "inconclusive"}:
                        line = f"order {order} [{form}] {label}: {verdict}, reference {expected}"
                        wrong[name].append(((group, verdict, expected), line))

    unexpected = []
    settled = []
    for name in CASES:
        owner, known = KNOWN.get(name, ("", set()))
        unexpected += [f"{name}: {line}" for entry, line in wrong[name] if entry not in known]
        seen = {entry for entry, _ in wrong[name]}
        settled += [f"{name} {entry} ({owner})" for entry in sorted(known - seen)]
    assert not unexpected, "\n".join(unexpected)
    assert not settled, f"no longer disagree, remove from KNOWN: {', '.join(settled)}"

    assert not oracle_wrong, "\n".join(oracle_wrong)
    # The comparison means something only if the reference decides both ways and
    # the sampled source decides some checks rather than leaving all open.
    assert set(CASES) == exact_cases | set(ORACLE)
    assert expected_verdicts == {"pass", "fail", "inconclusive"}
    assert decided
