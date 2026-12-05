"""Counts from sketches leave a gate inconclusive under both scopes (#1381)."""

import asyncio
import json
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import dataprof as dp
import pytest
from dataprof.asyncio import _HAS_ASYNC, profile_bytes, profile_file, profile_url

SCOPES = ("full_source", "observed")
DISTINCT = 128
DUPLICATES = 32
ROWS = DISTINCT + DUPLICATES
LOW_LIMIT = 2
IDS = list(range(DISTINCT)) + list(range(DUPLICATES))
LABELS = [f"row-{i}" for i in IDS]
CSV = "id,label\n" + "".join(f"{i},row-{i}\n" for i in IDS)
RECORDS = [{"id": i, "label": label} for i, label in zip(IDS, LABELS, strict=True)]
JSON = json.dumps(RECORDS)
JSONL = "\n".join(map(json.dumps, RECORDS))


@pytest.fixture
def csv_path(tmp_path: Path) -> Path:
    path = tmp_path / "rows.csv"
    path.write_text(CSV, encoding="utf-8")
    return path


def _wrong_routes(routes: dict[str, Callable[[int], dp.ProfileReport]]) -> list[str]:
    wrong: list[str] = []
    for route, profile in routes.items():
        for limit, approximate in ((LOW_LIMIT, True), (ROWS, False)):
            try:
                report = profile(limit)
                uniqueness = report.to_dict()["quality"]["uniqueness"]
            except Exception as error:
                wrong.append(f"{route}, limit {limit}: {error!r}")
                continue
            duplicates = uniqueness["duplicate_rows"]
            if (
                uniqueness["rows_checked"] != ROWS
                or uniqueness["duplicate_rows_approximate"] is not approximate
                or (approximate and not 0 < duplicates < ROWS)
                or (not approximate and duplicates != DUPLICATES)
            ):
                wrong.append(f"{route}, limit {limit}: {uniqueness!r}")
            for scope in SCOPES:
                for ceiling, verdict, status in ((0, "fail", "failed"), (ROWS, "pass", "passed")):
                    case = f"{route}, limit {limit}, {scope}, ceiling {ceiling}"
                    try:
                        result = report.check(scope=scope, max_duplicate_rows=ceiling)
                        (check,) = result.checks
                    except Exception as error:
                        wrong.append(f"{case}: {error!r}")
                        continue
                    expected = (
                        ("inconclusive", "not_evaluated", {"reason": "approximate_count"})
                        if approximate
                        else (verdict, status, None)
                    )
                    actual = (result.verdict, check.status, check.reason)
                    if actual != expected or check.observed != duplicates:
                        wrong.append(f"{case}: {result.verdict}, {check!r}")
                    if approximate and (
                        f"duplicate_rows_exact_limit set to at least {ROWS}" not in check.message
                        or f"--duplicate-rows-exact-limit {ROWS}" not in check.message
                    ):
                        wrong.append(f"{case}: {check.message}")
    return wrong


def test_duplicate_ceiling_requires_exact_counts(csv_path: Path, tmp_path: Path) -> None:
    json_path = tmp_path / "rows.json"
    jsonl_path = tmp_path / "rows.jsonl"
    json_path.write_text(JSON, encoding="utf-8")
    jsonl_path.write_text(JSONL, encoding="utf-8")
    columns = {"id": IDS, "label": LABELS}
    routes = {
        "CSV auto": lambda limit: dp.profile(csv_path, duplicate_rows_exact_limit=limit),
        "CSV incremental": lambda limit: dp.profile(
            csv_path, engine="incremental", duplicate_rows_exact_limit=limit
        ),
        "CSV columnar": lambda limit: dp.profile(
            csv_path, engine="columnar", duplicate_rows_exact_limit=limit
        ),
        "profile_file": lambda limit: dp.profile_file(csv_path, duplicate_rows_exact_limit=limit),
        "Profiler": lambda limit: dp.Profiler().duplicate_rows_exact_limit(limit).profile(csv_path),
        "JSON": lambda limit: dp.profile(json_path, duplicate_rows_exact_limit=limit),
        "JSONL": lambda limit: dp.profile(jsonl_path, duplicate_rows_exact_limit=limit),
        "dict": lambda limit: dp.profile(columns, duplicate_rows_exact_limit=limit),
        "records": lambda limit: dp.profile(RECORDS, duplicate_rows_exact_limit=limit),
    }

    def profile_bytes_sync(contents: bytes, fmt: str) -> Callable[[int], dp.ProfileReport]:
        return lambda limit: dp.profile(contents, format=fmt, duplicate_rows_exact_limit=limit)

    routes["CSV bytes"] = profile_bytes_sync(CSV.encode(), "csv")
    routes["JSON bytes"] = profile_bytes_sync(JSON.encode(), "json")
    routes["JSONL bytes"] = profile_bytes_sync(JSONL.encode(), "jsonl")

    try:
        import pandas as pd
    except ImportError:
        pass
    else:
        frame = pd.DataFrame(columns)
        routes["pandas"] = lambda limit: dp.profile(frame, duplicate_rows_exact_limit=limit)

    try:
        import polars as pl
    except ImportError:
        pass
    else:
        polars_frame = pl.DataFrame(columns)
        routes["polars"] = lambda limit: dp.profile(polars_frame, duplicate_rows_exact_limit=limit)

    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        pass
    else:
        table = pa.table(columns)
        parquet = tmp_path / "rows.parquet"
        pq.write_table(table, parquet)
        routes["Parquet"] = lambda limit: dp.profile(parquet, duplicate_rows_exact_limit=limit)
        routes["Parquet bytes"] = profile_bytes_sync(parquet.read_bytes(), "parquet")
        routes["Arrow table"] = lambda limit: dp.profile(table, duplicate_rows_exact_limit=limit)
        routes["Arrow batch"] = lambda limit: dp.profile(
            table.to_batches()[0], duplicate_rows_exact_limit=limit
        )
        routes["Arrow stream"] = lambda limit: dp.profile(
            pa.RecordBatchReader.from_batches(table.schema, table.to_batches(max_chunksize=40)),
            duplicate_rows_exact_limit=limit,
        )

    assert not (wrong := _wrong_routes(routes)), "\n".join(wrong)


@pytest.mark.skipif(not _HAS_ASYNC, reason="native async support is unavailable")
def test_async_duplicate_ceiling_requires_exact_counts(csv_path: Path, tmp_path: Path) -> None:
    def profile_stream(contents: bytes, fmt: str) -> Callable[[int], dp.ProfileReport]:
        return lambda limit: asyncio.run(
            profile_bytes(contents, format=fmt, duplicate_rows_exact_limit=limit)
        )

    routes = {
        "async CSV file": lambda limit: asyncio.run(
            profile_file(csv_path, duplicate_rows_exact_limit=limit)
        ),
        "async CSV bytes": profile_stream(CSV.encode(), "csv"),
        "async JSON bytes": profile_stream(JSON.encode(), "json"),
        "async JSONL bytes": profile_stream(JSONL.encode(), "jsonl"),
    }
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        pass
    else:
        parquet = tmp_path / "rows.parquet"
        pq.write_table(pa.table({"id": IDS, "label": LABELS}), parquet)
        routes["async Parquet file"] = lambda limit: asyncio.run(
            profile_file(parquet, duplicate_rows_exact_limit=limit)
        )
        routes["async Parquet bytes"] = profile_stream(parquet.read_bytes(), "parquet")
        if dp.capabilities().remote_parquet:
            from test_remote_parquet_versions import _swap_server

            def http_parquet(limit: int) -> dp.ProfileReport:
                with _swap_server(sys.maxsize, "etag_only", first=parquet.read_bytes()) as (url, _):
                    return asyncio.run(profile_url(url, duplicate_rows_exact_limit=limit))

            routes["async HTTP Parquet"] = http_parquet

    assert not (wrong := _wrong_routes(routes)), "\n".join(wrong)


def test_distinct_estimates_and_witnessed_keys_under_both_scopes(csv_path: Path) -> None:
    estimated = dp.profile(
        csv_path,
        unique_count_exact_limits={"id": LOW_LIMIT},
        unique_keys=[["id", "label"]],
        unique_keys_exact_limit=LOW_LIMIT,
    )
    exact = dp.profile(csv_path)
    wrong = []
    expected = ("inconclusive", "not_evaluated", {"reason": "approximate_count"})
    for scope in SCOPES:
        checks = [
            ("unique column", estimated.check(scope=scope, unique_columns=["id"])),
            (
                "estimated current count",
                estimated.check(scope=scope, max_distinct_drop={"id": 0}, baseline=exact),
            ),
            (
                "estimated baseline count",
                exact.check(
                    scope=scope,
                    max_distinct_drop={"id": 0},
                    baseline=dp.ProfileReport.from_dict(estimated.to_dict()),
                ),
            ),
        ]
        for case, result in checks:
            (check,) = result.checks
            if (result.verdict, check.status, check.reason) != expected:
                wrong.append(f"{scope}, {case}: {result.verdict}, {check!r}")

        result = estimated.check(scope=scope, unique_columns=[["id", "label"]])
        (check,) = result.checks
        repeats = (check.key or {}).get("repeats", {})
        if (result.verdict, check.status, repeats.get("is_exact")) != (
            "fail",
            "failed",
            False,
        ) or not repeats.get("distinct_repeated_keys"):
            wrong.append(f"{scope}, witnessed key: {result.verdict}, {check!r}")
    assert not wrong, "\n".join(wrong)


def test_constant_column_findings_require_exact_counts(csv_path: Path) -> None:
    report = dp.profile(csv_path, unique_count_exact_limits={"id": LOW_LIMIT})
    document = json.loads(report.to_json())
    id_column = next(column for column in document["column_profiles"] if column["name"] == "id")
    assert id_column["unique_count_is_approximate"] is True
    id_column["unique_count"] = 1
    restored = dp.ProfileReport.from_dict(document)
    flat = dp.ProfileReport.from_dict(restored.to_dict())
    wrong = []
    for case, profile in (("native", report), ("canonical estimate of one", restored)):
        for scope in SCOPES:
            gate = profile.check(scope=scope, forbid_findings=["constant_column"])
            (check,) = gate.checks
            expected = {
                "reason": "finding_not_evaluated",
                "rules": [{"code": "constant_column", "columns": ["id"], "reason": "estimated"}],
            }
            if (gate.verdict, check.status, check.reason) != (
                "inconclusive",
                "not_evaluated",
                expected,
            ):
                wrong.append(f"{case}, {scope}: {gate.verdict}, {check!r}")

    findings = flat.findings()
    skipped = {"code": "constant_column", "columns": ["id"], "reason": "estimated"}
    if (
        any(f.code == "constant_column" for f in findings.findings)
        or skipped not in findings.not_evaluated
    ):
        wrong.append(f"flat summary findings: {findings!r}")
    assert not wrong, "\n".join(wrong)


def test_module_cli_exits_inconclusive_then_decides(csv_path: Path) -> None:
    wrong = []
    for limit, ceiling, exit_code, verdict in (
        (LOW_LIMIT, 0, 2, "inconclusive"),
        (ROWS, 0, 1, "fail"),
        (ROWS, ROWS, 0, "pass"),
    ):
        args = [
            sys.executable,
            "-m",
            "dataprof.check",
            str(csv_path),
            "--scope",
            "observed",
            "--max-duplicate-rows",
            str(ceiling),
            "--duplicate-rows-exact-limit",
            str(limit),
            "--json",
        ]
        result = subprocess.run(args, capture_output=True, text=True, timeout=30, check=False)
        document = json.loads(result.stdout) if result.stdout else {}
        if (result.returncode, document.get("verdict")) != (exit_code, verdict):
            wrong.append(f"limit {limit}, ceiling {ceiling}: {result!r}")
        if exit_code == 2 and document.get("checks", [{}])[0].get("reason") != "approximate_count":
            wrong.append(f"limit {limit}, ceiling {ceiling}: {document!r}")
    assert not wrong, "\n".join(wrong)
