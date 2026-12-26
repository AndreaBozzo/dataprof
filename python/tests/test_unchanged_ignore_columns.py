"""Exclude named columns from the whole-row comparison for ``max_unchanged_days`` (#1661)."""

from __future__ import annotations

import asyncio
import importlib
import importlib.util
import io
import json
import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dataprof._dataprof import ProfilerConfig
from dataprof.check import __main__ as entrypoint

IGNORE = ["_dlt_load_id", "_dlt_id"]


def _dlt_rows(count: int, tag: str) -> dict[str, list[Any]]:
    cities = ("Rome", "Milan", "Turin", "Naples", "Bologna")
    return {
        "id": [i + 1 for i in range(count)],
        "city": [cities[i % len(cities)] for i in range(count)],
        "amount": [(i * 7) % 100 + 10 for i in range(count)],
        "_dlt_load_id": [f"1735{tag}.001" for _ in range(count)],
        "_dlt_id": [f"dlt_{tag}_{i:04d}" for i in range(count)],
    }


def _records(rows: dict[str, list[Any]]) -> list[dict[str, Any]]:
    keys = list(rows)
    return [dict(zip(keys, vals, strict=True)) for vals in zip(*rows.values(), strict=True)]


def _csv(rows: dict[str, list[Any]]) -> str:
    keys = list(rows)
    lines = [",".join(keys)]
    for vals in zip(*rows.values(), strict=True):
        lines.append(",".join("" if v is None else str(v) for v in vals))
    return "\n".join(lines) + "\n"


def _jsonl(rows: dict[str, list[Any]]) -> str:
    return "".join(json.dumps(rec) + "\n" for rec in _records(rows))


def _sqlite_records(rows: dict[str, list[Any]]) -> list[dict[str, Any]]:
    con = sqlite3.connect(":memory:")
    try:
        con.execute(
            "CREATE TABLE items (id INTEGER, city TEXT, amount INTEGER, "
            "_dlt_load_id TEXT, _dlt_id TEXT)"
        )
        con.executemany(
            "INSERT INTO items VALUES (?, ?, ?, ?, ?)",
            list(
                zip(
                    rows["id"],
                    rows["city"],
                    rows["amount"],
                    rows["_dlt_load_id"],
                    rows["_dlt_id"],
                    strict=True,
                )
            ),
        )
        cur = con.execute("SELECT id, city, amount, _dlt_load_id, _dlt_id FROM items")
        names = [desc[0] for desc in cur.description]
        return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]
    finally:
        con.close()


RouteBuilder = Callable[[Path, str, dict[str, list[Any]], dict[str, Any]], dp.ProfileReport]


def _routes() -> dict[str, RouteBuilder]:
    def csv_file(
        tmp: Path, tag: str, rows: dict[str, list[Any]], kw: dict[str, Any]
    ) -> dp.ProfileReport:
        p = tmp / f"{tag}.csv"
        p.write_text(_csv(rows), encoding="utf-8")
        return dp.profile_file(p, content_digest=False, **kw)

    def csv_bytes(
        _tmp: Path, _tag: str, rows: dict[str, list[Any]], kw: dict[str, Any]
    ) -> dp.ProfileReport:
        return dp.profile(_csv(rows).encode(), format="csv", content_digest=False, **kw)

    def csv_bytesio(
        _tmp: Path, _tag: str, rows: dict[str, list[Any]], kw: dict[str, Any]
    ) -> dp.ProfileReport:
        return dp.profile(io.BytesIO(_csv(rows).encode()), format="csv", content_digest=False, **kw)

    def csv_async(
        tmp: Path, tag: str, rows: dict[str, list[Any]], kw: dict[str, Any]
    ) -> dp.ProfileReport:
        p = tmp / f"{tag}_async.csv"
        p.write_text(_csv(rows), encoding="utf-8")
        return asyncio.run(asyncio.to_thread(dp.profile, p, content_digest=False, **kw))

    def json_file(
        tmp: Path, tag: str, rows: dict[str, list[Any]], kw: dict[str, Any]
    ) -> dp.ProfileReport:
        p = tmp / f"{tag}.json"
        p.write_text(json.dumps(_records(rows)), encoding="utf-8")
        return dp.profile(p, content_digest=False, **kw)

    def jsonl_file(
        tmp: Path, tag: str, rows: dict[str, list[Any]], kw: dict[str, Any]
    ) -> dp.ProfileReport:
        p = tmp / f"{tag}.jsonl"
        p.write_text(_jsonl(rows), encoding="utf-8")
        return dp.profile(p, content_digest=False, **kw)

    def parquet_file(
        tmp: Path, tag: str, rows: dict[str, list[Any]], kw: dict[str, Any]
    ) -> dp.ProfileReport:
        p = tmp / f"{tag}.parquet"
        pq.write_table(pa.table(rows), p)
        return dp.profile(p, **kw)

    routes: dict[str, RouteBuilder] = {
        "csv file": csv_file,
        "csv bytes": csv_bytes,
        "csv bytesio": csv_bytesio,
        "csv async": csv_async,
        "json file": json_file,
        "jsonl file": jsonl_file,
        "parquet file": parquet_file,
        "arrow table": lambda _t, _tag, rows, kw: dp.profile(pa.table(rows), **kw),
        "arrow c stream": lambda _t, _tag, rows, kw: dp.profile(pa.table(rows).to_reader(), **kw),
        "arrow iterable": lambda _t, _tag, rows, kw: dp.profile(
            iter(pa.table(rows).to_batches(max_chunksize=100)), **kw
        ),
        "pandas": lambda _t, _tag, rows, kw: dp.profile(pd.DataFrame(rows), **kw),
        "polars": lambda _t, _tag, rows, kw: dp.profile(pl.DataFrame(rows), **kw),
        "dict": lambda _t, _tag, rows, kw: dp.profile(rows, **kw),
        "records": lambda _t, _tag, rows, kw: dp.profile(_records(rows), **kw),
        "sqlite": lambda _t, _tag, rows, kw: dp.profile(_sqlite_records(rows), **kw),
    }
    if importlib.util.find_spec("duckdb") is not None:
        duckdb = importlib.import_module("duckdb")
        routes["duckdb"] = lambda _t, _tag, rows, kw: dp.profile(
            duckdb.from_arrow(pa.table(rows)), **kw
        )
    return routes


def test_replace_load_across_every_route(tmp_path: Path) -> None:
    base_rows = _dlt_rows(500, "0001")
    replaced_rows = _dlt_rows(500, "0002")
    reordered_rows = {k: list(reversed(v)) for k, v in _dlt_rows(500, "0003").items()}
    changed_rows = _dlt_rows(500, "0004")
    changed_rows["amount"][250] += 1
    swapped_rows = _dlt_rows(500, "0005")
    swapped_rows["city"][0], swapped_rows["city"][1] = (
        swapped_rows["city"][1],
        swapped_rows["city"][0],
    )

    wrong: list[tuple[Any, ...]] = []
    shared_fp: str | None = None

    for route, run in _routes().items():
        # Without the option, a replace load passes as changed.
        plain_base = run(tmp_path, f"{route}_p0", base_rows, {"reference_date": "2026-01-01"})
        plain_next = run(tmp_path, f"{route}_p1", replaced_rows, {"reference_date": "2026-03-24"})
        if plain_next.check(baseline=plain_base, max_unchanged_days=30).verdict != "pass":
            wrong.append(
                (route, "plain", plain_next.check(baseline=plain_base, max_unchanged_days=30))
            )

        # With both columns ignored (unsorted + duplicate), replace load fails after 82 days.
        opts = {
            "reference_date": "2026-01-01",
            "unchanged_ignore_columns": ["_dlt_load_id", "_dlt_id", "_dlt_load_id"],
        }
        base = run(tmp_path, f"{route}_i0", base_rows, opts)
        if not base.analysis_settings or base.analysis_settings.get("unchanged_ignore_columns") != [
            "_dlt_id",
            "_dlt_load_id",
        ]:
            wrong.append((route, "settings", base.analysis_settings))
        fp = base.row_fingerprint
        if not fp:
            wrong.append((route, "base_fp_none"))
        elif shared_fp is None:
            shared_fp = fp
        elif fp != shared_fp:
            wrong.append((route, "cross_route_fp", fp, shared_fp))

        next_opts = {
            "reference_date": "2026-03-24",
            "unchanged_ignore_columns": IGNORE,
        }
        for case, rows, expected_verdict, expected_days, carries_first in [
            ("replace_same", replaced_rows, "fail", 82, True),
            ("reordered", reordered_rows, "fail", 82, True),
            ("changed_cell", changed_rows, "pass", 0, False),
            ("swapped_rows", swapped_rows, "pass", 0, False),
        ]:
            current = run(tmp_path, f"{route}_{case}", rows, next_opts)
            result = current.check(baseline=base, max_unchanged_days=30)
            (check,) = result.checks
            promoted_seen = json.loads(current.for_promotion(base).to_json())["content_seen"]
            carried = promoted_seen["first"] == "2026-01-01"
            if (
                result.verdict != expected_verdict
                or check.observed != expected_days
                or carried != carries_first
            ):
                wrong.append((route, case, result.verdict, check.observed, promoted_seen))

        # Ignored columns stay in the report and in other rules.
        replaced = run(tmp_path, f"{route}_rules", replaced_rows, next_opts)
        other = replaced.check(
            baseline=base,
            forbid_value_changes=["_dlt_load_id"],
            unique_columns=["_dlt_id"],
        )
        statuses = {c.code: c.status for c in other.checks}
        if (
            "_dlt_load_id" not in replaced.column_profiles
            or "_dlt_id" not in replaced.column_profiles
            or statuses != {"forbid_value_changes": "failed", "unique_column": "passed"}
        ):
            wrong.append((route, "other_rules", statuses))

    assert not wrong, wrong


def test_entry_points_and_argument_validation(tmp_path: Path) -> None:
    rows = _dlt_rows(5, "0001")
    csv_path = tmp_path / "data.csv"
    csv_path.write_text(_csv(rows), encoding="utf-8")

    via_profile = dp.profile(csv_path, unchanged_ignore_columns=IGNORE)
    via_file = dp.profile_file(csv_path, unchanged_ignore_columns=IGNORE)
    cols = list(IGNORE)
    builder = dp.Profiler().unchanged_ignore_columns(cols)
    cols.clear()
    via_builder = builder.profile(csv_path)
    cfg = ProfilerConfig(unchanged_ignore_columns=IGNORE)
    assert cfg.unchanged_ignore_columns == IGNORE
    assert via_profile.row_fingerprint == via_file.row_fingerprint == via_builder.row_fingerprint

    for bad in ("_dlt_id", [123], {"_dlt_id"}):
        bad_arg: Any = bad
        with pytest.raises(
            TypeError, match="unchanged_ignore_columns must be a list of column names"
        ):
            dp.profile(rows, unchanged_ignore_columns=bad_arg)
    bad_str: Any = "_dlt_id"
    with pytest.raises(TypeError, match="unchanged_ignore_columns must be a list of column names"):
        dp.Profiler().unchanged_ignore_columns(bad_str).profile(rows)

    wrong: list[tuple[Any, ...]] = []
    for route, run in _routes().items():
        try:
            run(tmp_path, f"{route}_missing", rows, {"unchanged_ignore_columns": ["nope"]})
            wrong.append((route, "accepted_missing"))
        except ValueError:
            pass
        try:
            run(
                tmp_path,
                f"{route}_all",
                rows,
                {"unchanged_ignore_columns": list(rows)},
            )
            wrong.append((route, "accepted_all"))
        except ValueError:
            pass
    assert not wrong, wrong


def test_values_nested_late_duplicates_and_scans(tmp_path: Path) -> None:
    wrong: list[tuple[Any, ...]] = []

    # All-null, text, date, nested (JSONL + Arrow + polars), late JSONL key.
    csv_null = dp.profile(
        b"id,val,meta\n1,a,\n2,b,\n",
        format="csv",
        content_digest=False,
        reference_date="2026-01-01",
        unchanged_ignore_columns=["meta"],
    )
    csv_date = dp.profile(
        b"id,val,meta\n1,a,2026-01-01\n2,b,2026-01-02\n",
        format="csv",
        content_digest=False,
        reference_date="2026-02-15",
        unchanged_ignore_columns=["meta"],
    )
    jsonl_late_nested = dp.profile(
        b'{"id":1,"val":"a"}\n{"id":2,"val":"b","meta":{"run":2,"tags":[1,2]}}\n',
        format="jsonl",
        content_digest=False,
        reference_date="2026-02-15",
        unchanged_ignore_columns=["meta"],
    )
    arrow_nested = dp.profile(
        pa.table({"id": [1, 2], "val": ["a", "b"], "meta": [{"run": 1}, {"run": 2}]}),
        reference_date="2026-02-15",
        unchanged_ignore_columns=["meta"],
    )
    polars_nested = dp.profile(
        pl.DataFrame({"id": [1, 2], "val": ["a", "b"], "meta": [[1, 2], [3]]}),
        reference_date="2026-02-15",
        unchanged_ignore_columns=["meta"],
    )
    for label, rep in [
        ("date", csv_date),
        ("jsonl_late_nested", jsonl_late_nested),
        ("arrow_nested", arrow_nested),
        ("polars_nested", polars_nested),
    ]:
        if not rep.row_fingerprint or rep.row_fingerprint != csv_null.row_fingerprint:
            wrong.append((label, "fp", rep.row_fingerprint, csv_null.row_fingerprint))
        if rep.check(baseline=csv_null, max_unchanged_days=10).verdict != "fail":
            wrong.append((label, "verdict"))

    # Duplicate rows once ignored column is excluded.
    dup1 = dp.profile(
        {"id": [1, 1, 2], "meta": ["a", "b", "c"]},
        reference_date="2026-01-01",
        unchanged_ignore_columns=["meta"],
    )
    dup2 = dp.profile(
        {"id": [2, 1, 1], "meta": ["x", "y", "z"]},
        reference_date="2026-02-15",
        unchanged_ignore_columns=["meta"],
    )
    dup3 = dp.profile(
        {"id": [1, 2, 2], "meta": ["a", "b", "c"]},
        reference_date="2026-02-15",
        unchanged_ignore_columns=["meta"],
    )
    if dup1.row_fingerprint != dup2.row_fingerprint or dup1.row_fingerprint == dup3.row_fingerprint:
        wrong.append(
            ("duplicates", dup1.row_fingerprint, dup2.row_fingerprint, dup3.row_fingerprint)
        )
    assert dup1.quality is not None
    assert dup1.quality.uniqueness is not None
    if dup1.quality.uniqueness["duplicate_rows"] != 0:
        wrong.append(("duplicates_metric", dup1.quality.uniqueness))

    # Projection with columns= that drops an ignored column across every route.
    rows = _dlt_rows(10, "0001")
    for route, run in _routes().items():
        rep = run(
            tmp_path,
            f"{route}_proj",
            rows,
            {"columns": ["id", "city"], "unchanged_ignore_columns": IGNORE},
        )
        if list(rep.column_profiles) != ["id", "city"] or rep.row_fingerprint is not None:
            wrong.append((route, "projection", list(rep.column_profiles), rep.row_fingerprint))

    # Partial scan withholds row_fingerprint.
    partial = dp.profile(
        _csv(rows).encode(),
        format="csv",
        content_digest=False,
        max_rows=5,
        unchanged_ignore_columns=IGNORE,
    )
    if partial.row_fingerprint is not None:
        wrong.append(("partial", partial.row_fingerprint))

    # Single thread vs multi-thread (>= 6000 cells).
    big = _dlt_rows(1500, "0001")
    big_csv = _csv(big).encode()
    t1 = dp.profile(big_csv, format="csv", threads=1, unchanged_ignore_columns=IGNORE)
    t4 = dp.profile(big_csv, format="csv", threads=4, unchanged_ignore_columns=IGNORE)
    t4_arrow = dp.profile(pa.table(big), threads=4, unchanged_ignore_columns=IGNORE)
    if not t1.row_fingerprint or not (
        t1.row_fingerprint == t4.row_fingerprint == t4_arrow.row_fingerprint
    ):
        wrong.append(("threads", t1.row_fingerprint, t4.row_fingerprint, t4_arrow.row_fingerprint))

    assert not wrong, wrong


def test_different_ignored_sets_digest_and_report_forms() -> None:
    rows1 = _dlt_rows(5, "0001")
    rows2 = _dlt_rows(5, "0002")
    changed = _dlt_rows(5, "0002")
    changed["amount"][0] += 10

    base_none = dp.profile(rows1, reference_date="2026-01-01")
    curr_one = dp.profile(rows2, reference_date="2026-03-24", unchanged_ignore_columns=["_dlt_id"])
    curr_changed = dp.profile(
        changed, reference_date="2026-03-24", unchanged_ignore_columns=["_dlt_id"]
    )
    for label, curr in [("unchanged", curr_one), ("changed", curr_changed)]:
        res = curr.check(baseline=base_none, max_unchanged_days=30)
        (check,) = res.checks
        assert res.verdict == "inconclusive", label
        assert check.reason == {
            "reason": "setting_changed",
            "setting": "unchanged_ignore_columns",
        }, (label, check.reason)

    # Equal content_sha256 settles unchanged even with different ignored sets.
    raw = _csv(rows1).encode()
    b_dig = dp.profile(raw, format="csv", reference_date="2026-01-01")
    c_dig = dp.profile(
        raw, format="csv", reference_date="2026-03-24", unchanged_ignore_columns=IGNORE
    )
    assert c_dig.check(baseline=b_dig, max_unchanged_days=30).verdict == "fail"

    # Default and empty list omit the field everywhere.
    empty = dp.profile(rows1, reference_date="2026-01-01", unchanged_ignore_columns=[])
    assert base_none.analysis_settings is not None
    assert "unchanged_ignore_columns" not in base_none.analysis_settings
    assert "unchanged_ignore_columns" not in json.loads(base_none.to_json())["analysis_settings"]
    assert "unchanged_ignore_columns" not in base_none.to_dict()["analysis_settings"]
    assert "unchanged_ignore_columns" not in base_none.compare(empty)["configuration"]

    # Round-trip canonical JSON and flat summary dict.
    base_ign = dp.profile(rows1, reference_date="2026-01-01", unchanged_ignore_columns=IGNORE)
    next_ign = dp.profile(rows2, reference_date="2026-03-24", unchanged_ignore_columns=IGNORE)
    reloaded_json = dp.ProfileReport.from_json(base_ign.to_json())
    reloaded_dict = dp.ProfileReport.from_dict(base_ign.to_dict())
    assert reloaded_json.analysis_settings is not None
    assert reloaded_dict.analysis_settings is not None
    assert reloaded_json.analysis_settings["unchanged_ignore_columns"] == [
        "_dlt_id",
        "_dlt_load_id",
    ]
    assert reloaded_dict.analysis_settings["unchanged_ignore_columns"] == [
        "_dlt_id",
        "_dlt_load_id",
    ]
    assert next_ign.check(baseline=reloaded_json, max_unchanged_days=30).verdict == "fail"
    # Flat dict has no content_seen, so matching ignored sets gives
    # not_in_baseline (not setting_changed).
    (flat_check,) = next_ign.check(baseline=reloaded_dict, max_unchanged_days=30).checks
    assert flat_check.reason == {"reason": "not_in_baseline"}

    # Older report without analysis_settings compares as ignoring nothing.
    legacy_doc = json.loads(base_none.to_json())
    del legacy_doc["analysis_settings"]
    legacy = dp.ProfileReport.from_json(json.dumps(legacy_doc))
    (legacy_check,) = next_ign.check(baseline=legacy, max_unchanged_days=30).checks
    assert legacy_check.reason == {
        "reason": "setting_changed",
        "setting": "unchanged_ignore_columns",
    }


def test_check_cli_flag(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    accepted = tmp_path / "accepted.json"
    source = tmp_path / "table.csv"
    rows1 = _dlt_rows(20, "0001")
    rows2 = _dlt_rows(20, "0002")
    changed = _dlt_rows(20, "0003")
    changed["amount"][0] += 1

    flags = [
        "--unchanged-ignore-column",
        "_dlt_load_id",
        "--unchanged-ignore-column",
        "_dlt_id",
    ]

    def run(rows: dict[str, list[Any]], on: str, extra: list[str] | None = None) -> int:
        source.write_text(_csv(rows), encoding="utf-8")
        argv = [
            str(source),
            "--max-unchanged-days",
            "30",
            "--baseline",
            str(accepted),
            "--promote",
            str(accepted),
            "--allow-missing-baseline",
            "--reference-date",
            on,
            *(extra if extra is not None else flags),
        ]
        code = entrypoint.main(argv)
        capsys.readouterr()
        return code

    # First run bootstraps baseline.
    assert run(rows1, "2026-01-01") == 0
    # Replace load 82 days later fails.
    assert run(rows2, "2026-03-24") == 1
    # Different ignored columns exits 2 (inconclusive).
    assert run(rows2, "2026-03-24", extra=[]) == 2
    # Business change passes and promotes new content_seen.first.
    assert run(changed, "2026-03-24") == 0
    assert json.loads(accepted.read_text(encoding="utf-8"))["content_seen"]["first"] == "2026-03-24"

    # Starter policy derivation is unchanged and policy file rejects unchanged_ignore_columns.
    policy_out = tmp_path / "derived.json"
    code = entrypoint.main(
        [
            str(source),
            "--baseline",
            str(accepted),
            "--write-policy",
            str(policy_out),
            *flags,
        ]
    )
    capsys.readouterr()
    assert code == 0
    derived = json.loads(policy_out.read_text(encoding="utf-8"))
    assert "unchanged_ignore_columns" not in derived

    bad_policy = tmp_path / "bad.json"
    bad_policy.write_text(
        json.dumps({"max_unchanged_days": 30, "unchanged_ignore_columns": ["_dlt_id"]}),
        encoding="utf-8",
    )
    assert (
        entrypoint.main([str(source), "--policy", str(bad_policy), "--baseline", str(accepted)])
        == 3
    )
    capsys.readouterr()
