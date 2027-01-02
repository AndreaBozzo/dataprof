"""Exclude named columns from every whole-row measure (#1661, #1710)."""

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
ISSUE_IGNORE = ["_load_id", "_row_id"]


def _dlt_rows(count: int, tag: str) -> dict[str, list[Any]]:
    cities = ("Rome", "Milan", "Turin", "Naples", "Bologna")
    return {
        "id": [i + 1 for i in range(count)],
        "city": [cities[i % len(cities)] for i in range(count)],
        "amount": [(i * 7) % 100 + 10 for i in range(count)],
        "_dlt_load_id": [f"1735{tag}.001" for _ in range(count)],
        "_dlt_id": [f"dlt_{tag}_{i:04d}" for i in range(count)],
    }


def _issue_1710_rows(
    unique_count: int = 200,
    *,
    with_loader: bool = True,
    date_and_uuid: bool = False,
) -> dict[str, list[Any]]:
    ids: list[int] = []
    amounts: list[int] = []
    load_ids: list[str] = []
    row_ids: list[str] = []
    labels = ("2026-12-30", "2026-12-31") if date_and_uuid else ("load_a", "load_b")
    for day_idx, day in enumerate(labels):
        for i in range(unique_count):
            ids.append(i)
            amounts.append(i % 7)
            load_ids.append(day)
            row_ids.append(
                f"00000000-0000-4000-8000-{day_idx:04d}{i:08d}"
                if date_and_uuid
                else f"row-{day_idx}-{i:04d}"
            )
    if with_loader:
        return {"id": ids, "amount": amounts, "_load_id": load_ids, "_row_id": row_ids}
    return {"id": ids, "amount": amounts}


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
        cols = list(rows)
        col_defs = ", ".join(
            f'"{name}" {"INTEGER" if rows[name] and isinstance(rows[name][0], int) else "TEXT"}'
            for name in cols
        )
        placeholders = ", ".join("?" for _ in cols)
        con.execute(f"CREATE TABLE items ({col_defs})")
        con.executemany(
            f"INSERT INTO items VALUES ({placeholders})",
            list(zip(*rows.values(), strict=True)),
        )
        select_cols = ", ".join(f'"{name}"' for name in cols)
        cur = con.execute(f"SELECT {select_cols} FROM items")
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


def test_twice_loaded_table_across_every_route(tmp_path: Path) -> None:
    with_loader = _issue_1710_rows(200, with_loader=True, date_and_uuid=False)
    with_date_uuid = _issue_1710_rows(200, with_loader=True, date_and_uuid=True)
    without_loader = _issue_1710_rows(200, with_loader=False)
    wrong: list[tuple[Any, ...]] = []

    for route, run in _routes().items():
        clean = run(tmp_path, f"{route}_clean", without_loader, {})
        plain = run(tmp_path, f"{route}_plain", with_loader, {})
        ignored = run(
            tmp_path,
            f"{route}_ign",
            with_loader,
            {"row_ignore_columns": ["_row_id", "_load_id", "_row_id"]},
        )

        assert plain.quality is not None and plain.quality.uniqueness is not None
        assert clean.quality is not None and clean.quality.uniqueness is not None
        assert ignored.quality is not None and ignored.quality.uniqueness is not None

        if plain.quality.uniqueness["duplicate_rows"] != 0:
            wrong.append((route, "plain_dupes", plain.quality.uniqueness))
        if plain.check(max_duplicate_rows=0).verdict != "pass":
            wrong.append((route, "plain_verdict"))

        if ignored.quality.uniqueness["duplicate_rows"] != 200:
            wrong.append((route, "ign_dupes", ignored.quality.uniqueness))
        if ignored.quality.uniqueness["rows_checked"] != 400:
            wrong.append((route, "ign_rows_checked", ignored.quality.uniqueness))
        if ignored.quality_score != clean.quality_score or ignored.quality_score != 87.5:
            wrong.append((route, "score", ignored.quality_score, clean.quality_score))
        ign_q = ignored.quality_summary()
        clean_q = clean.quality_summary()
        if (
            ign_q is None
            or clean_q is None
            or ign_q["uniqueness"] != clean_q["uniqueness"]
            or ign_q["uniqueness"] != 50.0
        ):
            wrong.append((route, "uniqueness_score", ign_q, clean_q))
        finding_codes = {f.code for f in ignored.findings().findings}
        if "duplicate_rows" not in finding_codes:
            wrong.append((route, "finding_missing", finding_codes))
        gate = ignored.check(max_duplicate_rows=0)
        if gate.verdict != "fail" or gate.checks[0].observed != 200:
            wrong.append((route, "gate", gate.verdict, gate.checks[0].observed))
        if not ignored.analysis_settings or ignored.analysis_settings.get("row_ignore_columns") != [
            "_load_id",
            "_row_id",
        ]:
            wrong.append((route, "settings", ignored.analysis_settings))

        # Exact #1710 date + UUID loader columns: ignored columns stay in the
        # report (so Timeliness/Validity are assessed on them), while duplicate
        # count, uniqueness score, finding and gate all match.
        date_uuid_ign = run(
            tmp_path,
            f"{route}_du",
            with_date_uuid,
            {"row_ignore_columns": ISSUE_IGNORE},
        )
        assert date_uuid_ign.quality is not None and date_uuid_ign.quality.uniqueness is not None
        du_q = date_uuid_ign.quality_summary()
        if (
            date_uuid_ign.quality.uniqueness["duplicate_rows"] != 200
            or du_q is None
            or du_q["uniqueness"] != 50.0
            or "duplicate_rows" not in {f.code for f in date_uuid_ign.findings().findings}
            or date_uuid_ign.check(max_duplicate_rows=0).verdict != "fail"
        ):
            wrong.append((route, "date_uuid", date_uuid_ign.quality.uniqueness, du_q))

    assert not wrong, wrong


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
            "row_ignore_columns": ["_dlt_load_id", "_dlt_id", "_dlt_load_id"],
        }
        base = run(tmp_path, f"{route}_i0", base_rows, opts)
        if not base.analysis_settings or base.analysis_settings.get("row_ignore_columns") != [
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
            "row_ignore_columns": IGNORE,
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

    via_profile = dp.profile(csv_path, row_ignore_columns=IGNORE)
    via_file = dp.profile_file(csv_path, row_ignore_columns=IGNORE)
    cols = list(IGNORE)
    builder = dp.Profiler().row_ignore_columns(cols)
    cols.clear()
    via_builder = builder.profile(csv_path)
    cfg = ProfilerConfig(row_ignore_columns=IGNORE)
    assert cfg.row_ignore_columns == IGNORE
    assert via_profile.row_fingerprint == via_file.row_fingerprint == via_builder.row_fingerprint

    for bad in ("_dlt_id", [123], {"_dlt_id"}):
        bad_arg: Any = bad
        with pytest.raises(TypeError, match="row_ignore_columns must be a list of column names"):
            dp.profile(rows, row_ignore_columns=bad_arg)
    bad_str: Any = "_dlt_id"
    with pytest.raises(TypeError, match="row_ignore_columns must be a list of column names"):
        dp.Profiler().row_ignore_columns(bad_str).profile(rows)

    wrong: list[tuple[Any, ...]] = []
    for route, run in _routes().items():
        try:
            run(tmp_path, f"{route}_missing", rows, {"row_ignore_columns": ["nope"]})
            wrong.append((route, "accepted_missing"))
        except ValueError:
            pass
        try:
            run(
                tmp_path,
                f"{route}_all",
                rows,
                {"row_ignore_columns": list(rows)},
            )
            wrong.append((route, "accepted_all"))
        except ValueError:
            pass
    assert not wrong, wrong


def test_values_nested_late_duplicates_shapes_and_scans(tmp_path: Path) -> None:
    wrong: list[tuple[Any, ...]] = []

    # All-null, text, date, nested (JSONL + Arrow + polars), late JSONL key.
    csv_null = dp.profile(
        b"id,val,meta\n1,a,\n2,b,\n",
        format="csv",
        content_digest=False,
        reference_date="2026-01-01",
        row_ignore_columns=["meta"],
    )
    csv_date = dp.profile(
        b"id,val,meta\n1,a,2026-01-01\n2,b,2026-01-02\n",
        format="csv",
        content_digest=False,
        reference_date="2026-02-15",
        row_ignore_columns=["meta"],
    )
    jsonl_late_nested = dp.profile(
        b'{"id":1,"val":"a"}\n{"id":2,"val":"b","meta":{"run":2,"tags":[1,2]}}\n',
        format="jsonl",
        content_digest=False,
        reference_date="2026-02-15",
        row_ignore_columns=["meta"],
    )
    arrow_nested = dp.profile(
        pa.table({"id": [1, 2], "val": ["a", "b"], "meta": [{"run": 1}, {"run": 2}]}),
        reference_date="2026-02-15",
        row_ignore_columns=["meta"],
    )
    polars_nested = dp.profile(
        pl.DataFrame({"id": [1, 2], "val": ["a", "b"], "meta": [[1, 2], [3]]}),
        reference_date="2026-02-15",
        row_ignore_columns=["meta"],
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

    # Duplicate rows once ignored column is excluded:
    # both row_fingerprint and duplicate_rows follow it.
    dup1 = dp.profile(
        {"id": [1, 1, 2], "meta": ["a", "b", "c"]},
        reference_date="2026-01-01",
        row_ignore_columns=["meta"],
    )
    dup2 = dp.profile(
        {"id": [2, 1, 1], "meta": ["x", "y", "z"]},
        reference_date="2026-02-15",
        row_ignore_columns=["meta"],
    )
    dup3 = dp.profile(
        {"id": [1, 2, 2], "meta": ["a", "b", "c"]},
        reference_date="2026-02-15",
        row_ignore_columns=["meta"],
    )
    if dup1.row_fingerprint != dup2.row_fingerprint or dup1.row_fingerprint == dup3.row_fingerprint:
        wrong.append(
            ("duplicates", dup1.row_fingerprint, dup2.row_fingerprint, dup3.row_fingerprint)
        )
    assert dup1.quality is not None and dup1.quality.uniqueness is not None
    if dup1.quality.uniqueness["duplicate_rows"] != 1:
        wrong.append(("duplicates_metric", dup1.quality.uniqueness))

    # Shapes: boundary collision, all-kept-null, completeness unchanged by ignored nulls.
    boundary = dp.profile(
        {"a": ["a", "a|b"], "meta": ["x1", "x2"], "b": ["b|c", "c"]},
        row_ignore_columns=["meta"],
    )
    assert boundary.quality is not None and boundary.quality.uniqueness is not None
    if boundary.quality.uniqueness["duplicate_rows"] != 0:
        wrong.append(("boundary_collision", boundary.quality.uniqueness))

    all_kept_null = dp.profile(
        {"a": [None, None], "b": [None, None], "meta": ["x1", "x2"]},
        row_ignore_columns=["meta"],
    )
    assert all_kept_null.quality is not None and all_kept_null.quality.uniqueness is not None
    if all_kept_null.quality.uniqueness["duplicate_rows"] != 1:
        wrong.append(("all_kept_null", all_kept_null.quality.uniqueness))

    # Completeness still counts nulls in ignored columns.
    comp_data = {"id": [1, 1, 2], "meta": ["x1", None, "x3"]}
    comp_plain = dp.profile(comp_data)
    comp_ign = dp.profile(comp_data, row_ignore_columns=["meta"])
    assert comp_plain.quality is not None and comp_plain.quality.completeness is not None
    assert comp_ign.quality is not None and comp_ign.quality.completeness is not None
    if (
        comp_ign.quality.completeness["complete_records_ratio"]
        != comp_plain.quality.completeness["complete_records_ratio"]
    ):
        wrong.append(
            ("completeness_moved", comp_plain.quality.completeness, comp_ign.quality.completeness)
        )

    # Exact limit boundary: 50 distinct kept rows twice (100 rows), limit=60.
    rows_50 = _issue_1710_rows(50, with_loader=True)
    lim_plain = dp.profile(rows_50, duplicate_rows_exact_limit=60)
    lim_ign = dp.profile(rows_50, duplicate_rows_exact_limit=60, row_ignore_columns=ISSUE_IGNORE)
    assert lim_plain.quality is not None and lim_plain.quality.uniqueness is not None
    assert lim_ign.quality is not None and lim_ign.quality.uniqueness is not None
    if (
        not lim_plain.quality.uniqueness["duplicate_rows_approximate"]
        or lim_ign.quality.uniqueness["duplicate_rows_approximate"]
        or lim_ign.quality.uniqueness["duplicate_rows"] != 50
    ):
        wrong.append(
            ("exact_limit_boundary", lim_plain.quality.uniqueness, lim_ign.quality.uniqueness)
        )

    # group_by with row_ignore_columns.
    grouped = dp.profile(
        {"region": ["EU", "EU", "US", "US"], "id": [1, 1, 2, 2], "meta": ["a", "b", "c", "d"]},
        group_by="region",
        row_ignore_columns=["meta"],
    )
    assert grouped.quality is not None and grouped.quality.uniqueness is not None
    if grouped.quality.uniqueness["duplicate_rows"] != 2 or grouped.groups is None:
        wrong.append(("group_by", grouped.quality.uniqueness, grouped.groups))

    # Projection with columns= that drops an ignored column across every route.
    rows = _dlt_rows(10, "0001")
    for route, run in _routes().items():
        rep = run(
            tmp_path,
            f"{route}_proj",
            rows,
            {"columns": ["id", "city"], "row_ignore_columns": IGNORE},
        )
        if list(rep.column_profiles) != ["id", "city"] or rep.row_fingerprint is not None:
            wrong.append((route, "projection", list(rep.column_profiles), rep.row_fingerprint))

    # Partial scan withholds row_fingerprint.
    partial = dp.profile(
        _csv(rows).encode(),
        format="csv",
        content_digest=False,
        max_rows=5,
        row_ignore_columns=IGNORE,
    )
    if partial.row_fingerprint is not None:
        wrong.append(("partial", partial.row_fingerprint))

    # Single thread vs multi-thread on a large twice-loaded CSV (> 8192 rows so batches split).
    big = _issue_1710_rows(5_000, with_loader=True)
    big_csv = _csv(big).encode()
    t1 = dp.profile(big_csv, format="csv", threads=1, row_ignore_columns=ISSUE_IGNORE)
    t3 = dp.profile(big_csv, format="csv", threads=3, row_ignore_columns=ISSUE_IGNORE)
    t3_arrow = dp.profile(pa.table(big), threads=3, row_ignore_columns=ISSUE_IGNORE)
    assert t1.quality is not None and t1.quality.uniqueness is not None
    assert t3.quality is not None and t3.quality.uniqueness is not None
    assert t3_arrow.quality is not None and t3_arrow.quality.uniqueness is not None
    if (
        not t1.row_fingerprint
        or not (t1.row_fingerprint == t3.row_fingerprint == t3_arrow.row_fingerprint)
        or not (
            t1.quality.uniqueness["duplicate_rows"]
            == t3.quality.uniqueness["duplicate_rows"]
            == t3_arrow.quality.uniqueness["duplicate_rows"]
            == 5_000
        )
    ):
        wrong.append(
            (
                "threads",
                t1.row_fingerprint,
                t3.row_fingerprint,
                t3_arrow.row_fingerprint,
                t1.quality.uniqueness,
                t3.quality.uniqueness,
                t3_arrow.quality.uniqueness,
            )
        )

    assert not wrong, wrong


def test_different_ignored_sets_score_drops_digest_and_report_forms() -> None:
    rows1 = _dlt_rows(5, "0001")
    rows2 = _dlt_rows(5, "0002")
    changed = _dlt_rows(5, "0002")
    changed["amount"][0] += 10
    doubled = {k: rows1[k] + rows2[k] for k in rows1}

    base_none = dp.profile(rows1, reference_date="2026-01-01")
    curr_one = dp.profile(rows2, reference_date="2026-03-24", row_ignore_columns=["_dlt_id"])
    curr_changed = dp.profile(changed, reference_date="2026-03-24", row_ignore_columns=["_dlt_id"])
    for label, curr in [("unchanged", curr_one), ("changed", curr_changed)]:
        res = curr.check(baseline=base_none, max_unchanged_days=30)
        (check,) = res.checks
        assert res.verdict == "inconclusive", label
        assert check.reason == {
            "reason": "setting_changed",
            "setting": "row_ignore_columns",
        }, (label, check.reason)

    # Different row_ignore_columns leave max_quality_score_drop and uniqueness drop unevaluated,
    # while completeness drop still evaluates, and compare() flags configuration.row_ignore_columns.
    diff_cmp = base_none.compare(curr_one)
    assert diff_cmp["configuration"]["row_ignore_columns"] == {
        "a": [],
        "b": ["_dlt_id"],
        "same": False,
    }
    score_res = curr_one.check(
        baseline=base_none,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"uniqueness": 0.0, "completeness": 0.0},
    )
    by_key = {(c.code, c.dimension): c for c in score_res.checks}
    assert by_key[("max_quality_score_drop", None)].reason == {
        "reason": "setting_changed",
        "setting": "row_ignore_columns",
    }
    assert by_key[("max_dimension_score_drop", "uniqueness")].reason == {
        "reason": "setting_changed",
        "setting": "row_ignore_columns",
    }
    assert by_key[("max_dimension_score_drop", "completeness")].status == "passed"

    # An overall score that does not read uniqueness is compared as usual.
    plain = dp.profile(rows1, quality_dimensions=["completeness"])
    ignoring = dp.profile(doubled, quality_dimensions=["completeness"], row_ignore_columns=IGNORE)
    for base, curr in [(plain, ignoring), (ignoring, plain)]:
        (check,) = curr.check(baseline=base, max_quality_score_drop=0.0).checks
        assert check.status == "passed", check.reason

    # Matching row_ignore_columns evaluate score drops normally.
    base_ign = dp.profile(rows1, reference_date="2026-01-01", row_ignore_columns=IGNORE)
    doubled_ign = dp.profile(doubled, reference_date="2026-01-02", row_ignore_columns=IGNORE)
    same_cmp = base_ign.compare(doubled_ign)
    assert same_cmp["configuration"]["row_ignore_columns"]["same"] is True
    drop_res = doubled_ign.check(
        baseline=base_ign,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"uniqueness": 0.0},
    )
    assert drop_res.verdict == "fail"

    # Equal content_sha256 settles unchanged even with different ignored sets.
    raw = _csv(rows1).encode()
    b_dig = dp.profile(raw, format="csv", reference_date="2026-01-01")
    c_dig = dp.profile(raw, format="csv", reference_date="2026-03-24", row_ignore_columns=IGNORE)
    assert c_dig.check(baseline=b_dig, max_unchanged_days=30).verdict == "fail"

    # Default and empty list omit the field everywhere.
    empty = dp.profile(rows1, reference_date="2026-01-01", row_ignore_columns=[])
    assert base_none.analysis_settings is not None
    assert "row_ignore_columns" not in base_none.analysis_settings
    assert "row_ignore_columns" not in json.loads(base_none.to_json())["analysis_settings"]
    assert "row_ignore_columns" not in base_none.to_dict()["analysis_settings"]
    assert "row_ignore_columns" not in base_none.compare(empty)["configuration"]

    # Round-trip canonical JSON and flat summary dict.
    next_ign = dp.profile(rows2, reference_date="2026-03-24", row_ignore_columns=IGNORE)
    reloaded_json = dp.ProfileReport.from_json(base_ign.to_json())
    reloaded_dict = dp.ProfileReport.from_dict(base_ign.to_dict())
    reloaded_doubled_json = dp.ProfileReport.from_json(doubled_ign.to_json())
    reloaded_doubled_dict = dp.ProfileReport.from_dict(doubled_ign.to_dict())
    assert reloaded_json.analysis_settings is not None
    assert reloaded_dict.analysis_settings is not None
    assert reloaded_json.analysis_settings["row_ignore_columns"] == [
        "_dlt_id",
        "_dlt_load_id",
    ]
    assert reloaded_dict.analysis_settings["row_ignore_columns"] == [
        "_dlt_id",
        "_dlt_load_id",
    ]
    assert reloaded_doubled_json.check(max_duplicate_rows=0).verdict == "fail"
    assert reloaded_doubled_dict.quality is not None
    assert reloaded_doubled_dict.quality.uniqueness is not None
    assert reloaded_doubled_dict.quality.uniqueness["duplicate_rows"] == 5
    assert (
        doubled_ign.check(
            baseline=reloaded_dict,
            max_quality_score_drop=0.0,
            max_dimension_score_drops={"uniqueness": 0.0},
        ).verdict
        == "fail"
    )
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
        "setting": "row_ignore_columns",
    }
    (legacy_u_check,) = next_ign.check(
        baseline=legacy, max_dimension_score_drops={"uniqueness": 0.0}
    ).checks
    assert legacy_u_check.reason == {
        "reason": "setting_changed",
        "setting": "row_ignore_columns",
    }


def test_check_cli_flag(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    accepted = tmp_path / "accepted.json"
    source = tmp_path / "table.csv"
    rows1 = _dlt_rows(20, "0001")
    rows2 = _dlt_rows(20, "0002")
    changed = _dlt_rows(20, "0003")
    changed["amount"][0] += 1

    flags = [
        "--row-ignore-column",
        "_dlt_load_id",
        "--row-ignore-column",
        "_dlt_id",
    ]

    # Twice-loaded table fails --max-duplicate-rows 0 with --row-ignore-column, passes without.
    twice_path = tmp_path / "twice.csv"
    twice_path.write_text(_csv(_issue_1710_rows(50, with_loader=True)), encoding="utf-8")
    assert entrypoint.main([str(twice_path), "--max-duplicate-rows", "0"]) == 0
    capsys.readouterr()
    assert (
        entrypoint.main(
            [
                str(twice_path),
                "--max-duplicate-rows",
                "0",
                "--row-ignore-column",
                "_load_id",
                "--row-ignore-column",
                "_row_id",
            ]
        )
        == 1
    )
    capsys.readouterr()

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

    # Starter policy derivation is unchanged and policy file rejects row_ignore_columns.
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
    assert "row_ignore_columns" not in derived

    bad_policy = tmp_path / "bad.json"
    bad_policy.write_text(
        json.dumps({"max_unchanged_days": 30, "row_ignore_columns": ["_dlt_id"]}),
        encoding="utf-8",
    )
    assert (
        entrypoint.main([str(source), "--policy", str(bad_policy), "--baseline", str(accepted)])
        == 3
    )
    capsys.readouterr()
