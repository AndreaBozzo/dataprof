"""Catch a daily feed that stops receiving rows while its export job stays green.

Run with `uv run --no-sync python python/examples/freshness_guardrail.py`.
"""

from __future__ import annotations

import tempfile
from pathlib import Path

import dataprof as dp


def main() -> None:
    column = "received_at"
    snapshot = "receipt_id,received_at\nR-1,17/01/2026 06:30\n"
    drops = (
        ("2026-01-18", "18/01/2026 06:30", 0, "pass"),
        ("2026-01-19", "19/01/2026 06:30", 0, "pass"),
        ("2026-01-20", "20/01/2026 06:30", 0, "pass"),
        ("2026-01-21", None, 1, "fail"),
    )

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "receipts.csv"
        for receipt_id, (day, arrival, expected_age, expected_verdict) in enumerate(drops, start=2):
            if arrival is not None:
                snapshot += f"R-{receipt_id},{arrival}\n"
            # The export succeeds every day, including when it rewrites yesterday's rows.
            path.write_text(snapshot, encoding="utf-8")
            report = dp.profile(str(path), temporal_columns=[column], reference_date=day)
            result = report.check(
                max_date_age={column: 0},  # The feed must have received something today.
                max_date_gap={column: 1},  # The history must cover each day in its range.
            )
            (age,) = [check for check in result.checks if check.code == "max_date_age"]
            (gap,) = [check for check in result.checks if check.code == "max_date_gap"]
            print(
                f"{day}: export succeeded, age {age.observed}d, largest gap {gap.observed}d, "
                f"verdict: {result.verdict}"
            )
            if gap.status != "passed" or gap.observed != 1:
                raise RuntimeError(f"{day}: unexpected gap")
            if age.observed != expected_age or result.verdict != expected_verdict:
                raise RuntimeError(
                    f"{day}: expected age {expected_age}d and verdict {expected_verdict}"
                )


if __name__ == "__main__":
    main()
