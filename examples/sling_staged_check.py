# /// script
# requires-python = ">=3.11"
# dependencies = ["dataprof>=0.16.0", "duckdb", "sling==1.6.10"]
# ///
# The sling package (GPL-3.0) downloads its command-line binary on first use.
# CI runs this script against the checkout's own build.
"""Check a Sling extract before Sling loads it: uv run examples/sling_staged_check.py.

Sling extracts a table to a Parquet file, dataprof checks that file, and Sling
loads the same file into DuckDB only on a pass. Staging the file once means the rows checked
are the rows loaded, even if the source changes in between. The demo
generates its SQLite source in a temporary directory.
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

import dataprof as dp
import duckdb


def write_source(path: Path, first_id: int, *, missing_customers: int = 0) -> None:
    rows = [(first_id + i, None if i < missing_customers else f"C{i}") for i in range(4)]
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DROP TABLE IF EXISTS orders")
        db.execute("CREATE TABLE orders (order_id INTEGER, customer_id TEXT)")
        db.executemany("INSERT INTO orders VALUES (?, ?)", rows)


def extract_check_load(workdir: Path, *, max_rows: int | None = None) -> str:
    from sling import Sling

    staged = workdir / "orders.parquet"
    Sling(
        src_conn=f"sqlite://{(workdir / 'source.db').as_posix()}",
        src_stream="main.orders",
        tgt_object=f"file://{staged.as_posix()}",
    ).run()

    report = dp.profile(staged, max_rows=max_rows)
    result = report.check(
        min_rows=1,
        max_null_count={"order_id": 0, "customer_id": 0},
        unique_columns=["order_id"],
        scope="full_source",
    )
    if result.verdict == "pass":
        Sling(
            src_stream=f"file://{staged.as_posix()}",
            tgt_conn=f"duckdb://{(workdir / 'warehouse.duckdb').as_posix()}",
            tgt_object="main.orders",
            mode="full-refresh",
        ).run()

    print(f"verdict: {result.verdict} (rows profiled: {report.rows})")
    for check in [*result.violations, *result.unevaluated]:
        print(f"  {check.column or 'orders'} {check.code}: {check.message}")
    return result.verdict


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario", choices=("healthy", "missing-customer", "partial-scan"), default="healthy"
    )
    scenario = parser.parse_args().scenario

    # Set this before the sling package is imported.
    os.environ["SLING_DISABLE_TELEMETRY"] = "true"

    with TemporaryDirectory(prefix="dataprof-sling-") as tmp:
        workdir = Path(tmp)
        # Yesterday's batch is loaded, so a held batch has something to leave alone.
        write_source(workdir / "source.db", 1)
        if extract_check_load(workdir) != "pass":
            raise RuntimeError("The generated first batch did not pass.")

        missing = 1 if scenario == "missing-customer" else 0
        write_source(workdir / "source.db", 101, missing_customers=missing)
        verdict = extract_check_load(workdir, max_rows=2 if scenario == "partial-scan" else None)

        with duckdb.connect(workdir / "warehouse.duckdb", read_only=True) as db:
            loaded = db.sql("SELECT order_id FROM main.orders ORDER BY 1").fetchall()
        print(f"Loaded order IDs: {[row[0] for row in loaded]}")
    return {"pass": 0, "fail": 1}.get(verdict, 2)


if __name__ == "__main__":
    sys.exit(main())
