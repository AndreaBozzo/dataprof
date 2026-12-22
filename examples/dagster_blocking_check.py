# /// script
# requires-python = ">=3.11,<3.15"
# dependencies = ["dataprof>=0.16.0", "dagster==1.13.35", "pyarrow"]
# ///
# Dagster 1.13.35 supports Python 3.11-3.14. CI runs this script against the
# checkout's own build.
"""Block a Dagster asset on a dataprof check: uv run examples/dagster_blocking_check.py.

`orders` stages a Parquet file, `orders_quality` profiles that file, and
`published_orders` copies it to where readers look. The check is blocking, so
Dagster runs `published_orders` only when the verdict is `pass`. The verdict and
the checks behind it are stored as metadata on the check result, where the
Dagster UI shows them. The demo runs in one process and a temporary directory.
"""

import argparse
import shutil
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import dagster as dg
import dataprof as dp
import pyarrow as pa
import pyarrow.parquet as pq


class Workspace(dg.ConfigurableResource):
    root: str

    @property
    def staged(self) -> Path:
        return Path(self.root, "staged_orders.parquet")

    @property
    def published(self) -> Path:
        return Path(self.root, "published_orders.parquet")


class Batch(dg.Config):
    first_id: int
    missing_customers: int = 0


class Scan(dg.Config):
    max_rows: int | None = None


@dg.asset
def orders(config: Batch, workspace: Workspace) -> None:
    ids = range(config.first_id, config.first_id + 4)
    customers = [None if i < config.missing_customers else f"C{i}" for i in range(4)]
    pq.write_table(pa.table({"order_id": ids, "customer_id": customers}), workspace.staged)


@dg.asset_check(asset=orders, blocking=True)
def orders_quality(config: Scan, workspace: Workspace) -> dg.AssetCheckResult:
    report = dp.profile(workspace.staged, max_rows=config.max_rows)
    result = report.check(
        min_rows=1,
        max_null_count={"order_id": 0, "customer_id": 0},
        unique_columns=["order_id"],
        scope="full_source",
    )
    problems = [*result.violations, *result.unevaluated]
    return dg.AssetCheckResult(
        # An inconclusive verdict is not a pass, so it blocks too.
        passed=result.verdict == "pass",
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "verdict": result.verdict,
            "rows_profiled": report.rows,
            "problems": [
                f"{check.column or 'orders'} {check.code}: {check.message}" for check in problems
            ],
        },
    )


@dg.asset(deps=[orders])
def published_orders(workspace: Workspace) -> None:
    shutil.copyfile(workspace.staged, workspace.published)


def run(workspace: Workspace, batch: Batch, scan: Scan) -> str:
    settings = {"telemetry": {"enabled": False}}
    with dg.DagsterInstance.ephemeral(settings=settings) as instance:
        outcome = dg.materialize(
            [orders, orders_quality, published_orders],
            instance=instance,
            resources={"workspace": workspace},
            run_config=dg.RunConfig(ops={"orders": batch, "orders_orders_quality": scan}),
            raise_on_error=False,
        )
    evaluations = outcome.get_asset_check_evaluations()
    if not evaluations:
        raise RuntimeError("The quality check did not run; see the Dagster log above.")
    metadata = evaluations[0].metadata
    verdict = str(metadata["verdict"].value)
    if verdict == "pass" and not outcome.success:
        raise RuntimeError("The check passed but a later step failed; see the Dagster log above.")
    print(f"verdict: {verdict} (rows profiled: {metadata['rows_profiled'].value})")
    for problem in metadata["problems"].value:
        print(f"  {problem}")
    return verdict


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario", choices=("healthy", "missing-customer", "partial-scan"), default="healthy"
    )
    scenario = parser.parse_args().scenario

    with TemporaryDirectory(prefix="dataprof-dagster-") as tmp:
        workspace = Workspace(root=tmp)
        # Yesterday's batch is published, so a blocked batch has something to leave alone.
        if run(workspace, Batch(first_id=1), Scan()) != "pass":
            raise RuntimeError("The generated first batch did not pass.")

        verdict = run(
            workspace,
            Batch(first_id=101, missing_customers=1 if scenario == "missing-customer" else 0),
            Scan(max_rows=2 if scenario == "partial-scan" else None),
        )
        published = pq.read_table(workspace.published).column("order_id").to_pylist()
        print(f"Published order IDs: {published}")
    return {"pass": 0, "fail": 1}.get(verdict, 2)


if __name__ == "__main__":
    sys.exit(main())
