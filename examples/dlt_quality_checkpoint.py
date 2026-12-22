# /// script
# requires-python = ">=3.11,<3.15"
# dependencies = ["dataprof>=0.16.0", "dlt[duckdb,parquet]==1.33.0"]
# ///
# dlt 1.33.0 supports Python 3.10-3.14; dataprof starts at 3.11. Streaming a
# relation's iter_arrow() needs dataprof 0.16; CI runs this script against the
# checkout's own build.
"""Check each dlt load after it lands: uv run examples/dlt_quality_checkpoint.py.

An API-style resource appends JSON rows on every run. After a load, dataprof
streams only that load's rows out of the destination (filtered on dlt's
`_dlt_load_id`, read in chunks with `iter_arrow`) and checks them against a
policy file and the last accepted load. A failing load stays in the
destination, so the verdict decides whether downstream work runs.

To check an Arrow batch before it loads, run uv run examples/dlt_preload_checkpoint.py.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import dataprof as dp

POLICY = Path(__file__).with_name("dlt_orders_policy.json")


def api_orders(first_id: int, rows: int):
    """An API source: JSON records, which dlt normalizes and stamps with a load id."""
    yield [{"order_id": i, "amount_cents": i * 100} for i in range(first_id, first_id + rows)]


def load_and_check(
    pipeline, resource, label: str, *, max_rows: int | None = None
) -> dp.QualityGateResult:
    info = pipeline.run(resource)
    info.raise_on_failed_jobs()

    if info.loads_ids:
        # Only this load's rows, in chunks: the destination table may be far larger.
        this_load = (
            pipeline.dataset()
            .table("orders")
            .where("_dlt_load_id", "eq", info.loads_ids[-1])
            .select("order_id", "amount_cents")
        )
        report = dp.profile(this_load.iter_arrow(chunk_size=2), max_rows=max_rows)
    else:
        # The source returned nothing, so dlt made no load to read back. Check
        # zero rows, so the policy decides instead of the run ending unchecked.
        report = dp.profile({"order_id": [], "amount_cents": []})

    accepted = Path(pipeline.working_dir) / "orders.accepted.json"
    baseline = dp.ProfileReport.load(accepted) if accepted.exists() else None
    result = report.check(policy=POLICY, baseline=baseline, allow_missing_baseline=baseline is None)
    if result.verdict == "pass":
        report.save(accepted)

    print(f"{label}: {result.verdict} (rows profiled: {report.rows})")
    for check in [*result.violations, *result.unevaluated]:
        print(f"  {check.code}: observed={check.observed}, {check.message}")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario",
        choices=("healthy", "short-load", "empty-load", "partial-scan"),
        default="healthy",
    )
    scenario = parser.parse_args().scenario

    # Set this before dlt initializes its runtime and configuration providers.
    os.environ["RUNTIME__DLTHUB_TELEMETRY"] = "false"
    import dlt

    with TemporaryDirectory(prefix="dataprof-dlt-") as tmp:
        workdir = Path(tmp)
        pipeline = dlt.pipeline(
            pipeline_name="orders_checkpoint",
            pipelines_dir=str(workdir / "pipelines"),
            destination=dlt.destinations.duckdb(str(workdir / "orders.duckdb")),
            dataset_name="staging",
        )
        orders = dlt.resource(api_orders, name="orders", write_disposition="append")

        # Yesterday's load: no accepted report yet, so only the absolute rules apply.
        if load_and_check(pipeline, orders(1, 4), "first load").verdict != "pass":
            raise RuntimeError("The generated first load did not pass.")

        # Today's load, compared with yesterday's accepted one.
        rows = {"short-load": 2, "empty-load": 0}.get(scenario, 4)
        result = load_and_check(
            pipeline,
            orders(101, rows),
            "verdict",
            max_rows=2 if scenario == "partial-scan" else None,
        )

    if result.verdict == "fail":
        print("Stop downstream work: today's load violated the policy.")
        return 1
    if result.verdict == "inconclusive":
        print("Stop downstream work: a partial scan cannot establish the load's row count.")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
