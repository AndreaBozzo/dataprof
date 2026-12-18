# /// script
# requires-python = ">=3.11,<3.15"
# dependencies = ["dataprof>=0.15.1", "dlt[duckdb,parquet]==1.33.0"]
# ///
# dlt 1.33.0 supports Python 3.10-3.14; dataprof starts at 3.11. Profiling a
# resource's chunks directly needs dataprof 0.16; CI runs this script against
# the checkout's own build.
"""Gate a dlt resource before it loads: uv run examples/dlt_preload_checkpoint.py.

The resource yields one Arrow table per page, as a paginated API source does.
dataprof profiles the pages as one stream, checks them against a policy file and
the last accepted batch, and only a passing batch reaches the destination. The
accepted report is kept in the pipeline's working directory, next to dlt's own
state, so the next batch compares against it. The demo runs in a temporary
directory; a real pipeline keeps its working directory, and the report with it,
between runs.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import dataprof as dp
import pyarrow as pa

POLICY = json.loads(Path(__file__).with_name("dlt_orders_policy.json").read_text())


def orders_pages(first_id: int, rows: int, page_size: int = 2):
    """A paginated source: one Arrow table per page."""
    for start in range(first_id, first_id + rows, page_size):
        stop = min(start + page_size, first_id + rows)
        yield pa.table({"order_id": range(start, stop), "amount_cents": [100] * (stop - start)})


def gate_and_load(
    pipeline, resource, label: str, *, max_rows: int | None = None
) -> dp.QualityGateResult:
    pages = list(resource)  # the pages are in memory once: profile them, then load the same pages
    report = dp.profile(pages, max_rows=max_rows)

    accepted = Path(pipeline.working_dir) / "orders.accepted.json"
    baseline = dp.ProfileReport.load(accepted) if accepted.exists() else None
    result = report.check(**POLICY, baseline=baseline, allow_missing_baseline=baseline is None)

    if result.verdict == "pass":
        pipeline.run(pages, table_name="orders", write_disposition="replace").raise_on_failed_jobs()
        report.save(accepted)
    print(f"{label}: {result.verdict} (rows profiled: {report.rows})")
    for check in [*result.violations, *result.unevaluated]:
        print(f"  {check.code}: {check.message}")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario", choices=("healthy", "short-batch", "partial-scan"), default="healthy"
    )
    scenario = parser.parse_args().scenario

    # Set this before dlt initializes its runtime and configuration providers.
    os.environ["RUNTIME__DLTHUB_TELEMETRY"] = "false"
    import dlt

    with TemporaryDirectory(prefix="dataprof-dlt-preload-") as tmp:
        workdir = Path(tmp)
        pipeline = dlt.pipeline(
            pipeline_name="orders_preload_checkpoint",
            pipelines_dir=str(workdir / "pipelines"),
            destination=dlt.destinations.duckdb(str(workdir / "orders.duckdb")),
            dataset_name="staging",
        )
        orders = dlt.resource(orders_pages, name="orders")

        # Yesterday's batch: no accepted report yet, so only the absolute rules apply.
        if gate_and_load(pipeline, orders(1, 4), "first batch").verdict != "pass":
            raise RuntimeError("The generated first batch did not pass.")

        # Today's batch, compared with yesterday's accepted one.
        result = gate_and_load(
            pipeline,
            orders(101, 2 if scenario == "short-batch" else 4),
            "verdict",
            max_rows=2 if scenario == "partial-scan" else None,
        )
        loaded = pipeline.dataset().table("orders").select("order_id").arrow()
        print(f"DuckDB staging.orders IDs: {sorted(loaded.column('order_id').to_pylist())}")

    if result.verdict == "fail":
        print("Batch held before load: it violated the policy.")
        return 1
    if result.verdict == "inconclusive":
        print("Batch held before load: a partial scan cannot establish the row count.")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
