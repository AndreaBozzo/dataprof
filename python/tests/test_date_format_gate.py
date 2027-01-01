"""Date spellings on every route, including saved reports (#1544)."""

from __future__ import annotations

import asyncio
import datetime as dt
import io
import json
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from dataprof.check import __main__ as entrypoint

ISO = "2026-01-16"
M = "1/16/2026"
D = "16/1/2026"
N = "1/2/2026"


def forms(report: dp.ProfileReport):
    return [
        report,
        dp.ProfileReport.from_json(report.to_json()),
        dp.ProfileReport.from_dict(report.to_dict()),
    ]


def test_format_table():
    wrong = []
    for old, new, want in [
        ([ISO], [M], "failed"),
        ([ISO], [D], "failed"),
        ([ISO], [N], "failed"),
        ([ISO], [ISO] * 99 + [M], "failed"),
        ([M], [N, D], "failed"),
        ([M], [N], "passed"),
        ([N], [M], "passed"),
        ([N], [D], "passed"),
        ([N], [M, D], "failed"),
        ([ISO, M, M], [ISO, ISO, M], "passed"),
        ([ISO, M], [ISO], "passed"),
        ([ISO], [ISO + " 10:30"], "failed"),
        ([ISO + "T10:30:00Z"], [ISO + " 10:30"], "passed"),
        ([M], ["01/16/2026"], "passed"),
        (["1/16/26"], ["1/16/26 8:30"], "failed"),
        (["1/2/26 8:30"], ["16/1/26 8:30"], "passed"),
        ([M, N], [N, D], "failed"),
        ([M], ["1/16/26"], "failed"),
        (["word"], [ISO], "not_in_baseline"),
        ([ISO], ["word"], "not_assessed"),
        ([ISO], [None], "not_assessed"),
        ([ISO], [dt.date(2026, 1, 16)], "not_assessed"),
        ([dt.datetime(2026, 1, 16)], [ISO], "not_assessed"),
    ]:
        for i, base in enumerate(forms(dp.profile({"date": old}))):
            for j, cur in enumerate(forms(dp.profile({"date": new}))[:2]):
                check = cur.check(baseline=base, forbid_date_format_changes=["date"]).checks[0]
                got = check.reason["reason"] if check.reason else check.status
                if got != want or (
                    old == [M] and new == [N] and "order could not be compared" not in check.message
                ):
                    wrong.append((old, new, i, j, want, check))
    assert not wrong, wrong


def test_issue_and_one_unpadded_date():
    days = [dt.date(2024, 1, 2) + dt.timedelta(days=i) for i in range(57)]

    def report(values: list[str]):
        return dp.profile(
            ("date,close\n" + "".join(f"{v},10.0\n" for v in values)).encode(), format="csv"
        )

    old = report([day.strftime("%m/%d/%Y") for day in days])
    cur = report([day.isoformat() for day in days])
    result = cur.check(
        baseline=old,
        forbid_date_format_changes=["date"],
        forbid_value_changes=["date"],
        column_types={"date": "date"},
        forbid_removed_columns=True,
        min_rows=10,
    )
    (check,) = result.violations
    assert check.column == "date" and check.observed == 57
    assert "MM/DD/YYYY" in check.message and "YYYY-MM-DD" in check.message
    after = report([ISO] * 99 + [M])
    (check,) = after.check(baseline=cur, forbid_date_format_changes=["date"]).violations
    assert check.observed == 1
    assert check.unexpected_values and check.unexpected_values["samples"] == [
        {"value": "MM/DD/YYYY", "count": 1}
    ]


def test_routes(tmp_path: Path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    pd = pytest.importorskip("pandas")
    pl = pytest.importorskip("polars")
    values = [
        ISO,
        "2026/1/16",
        M,
        D,
        N,
        "16-1-2026",
        "16.1.2026",
        "1/16/26",
        "16/1/26",
        "1/2/26",
        "16-01-26",
        "16.01.26",
        "15-Jan-26",
        "2026-01",
        ISO + "T01:02:03",
        ISO + " 01:02",
        "",
        None,
        "2020-01-01",
    ]
    expected = {
        key: 1
        for key in [
            "YYYY-MM-DD",
            "YYYY/MM/DD",
            "MM/DD/YYYY",
            "DD/MM/YYYY",
            "NN/NN/YYYY",
            "NN-NN-YYYY",
            "NN.NN.YYYY",
            "MM/DD/YY",
            "DD/MM/YY",
            "NN/NN/YY",
            "NN-NN-YY",
            "NN.NN.YY",
            "month_name",
            "year_month",
        ]
    }
    expected["YYYY-MM-DD hh:mm"] = 2
    data = {"date": values, "blank": [None] * len(values), "mixed": ["x"] * (len(values) - 1) + [M]}
    rows = [dict(zip(data, row, strict=True)) for row in zip(*data.values(), strict=True)]
    csv = (
        "date,blank,mixed\n" + "".join(f"{row['date'] or ''},,{row['mixed']}\n" for row in rows)
    ).encode()
    file = tmp_path / "dates.csv"
    file.write_bytes(csv)
    buf = io.BytesIO()
    table = pa.table(data)
    pq.write_table(table, buf)
    opts: dict[str, Any] = {"metrics": ["schema"], "null_values": ["2020-01-01", ""]}
    reports = {"async": asyncio.run(asyncio.to_thread(dp.profile, file, **opts))}
    for name, source in [
        ("file", file),
        ("csv", csv),
        ("json", json.dumps(rows).encode()),
        ("jsonl", "\n".join(map(json.dumps, rows)).encode()),
        ("parquet", buf.getvalue()),
        ("arrow", table),
        ("dict", data),
        ("records", rows),
        ("pandas", pd.DataFrame(data)),
        ("polars", pl.DataFrame(data)),
    ]:
        reports[name] = (
            dp.profile(source, format=name, **opts)
            if isinstance(source, bytes)
            else dp.profile(source, **opts)
        )
    wrong = []
    for route, report in reports.items():
        for restored in forms(report):
            got = {col.name: col.date_formats for col in restored.profiles}
            if got != {"date": expected, "blank": {}, "mixed": {"MM/DD/YYYY": 1}}:
                wrong.append((route, got))
    assert not wrong, wrong


def test_native_dates_have_no_text_contract():
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    pd = pytest.importorskip("pandas")
    pl = pytest.importorskip("polars")
    wrong = []
    text = dp.profile({"date": [ISO]})
    for value in [dt.date(2026, 1, 16), dt.datetime(2026, 1, 16, 8, 30)]:
        data = {"date": [value]}
        table = pa.table(data)
        buf = io.BytesIO()
        pq.write_table(table, buf)
        for route, report in [
            ("arrow", dp.profile(table)),
            ("parquet", dp.profile(buf.getvalue(), format="parquet")),
            ("pandas", dp.profile(pd.DataFrame(data))),
            ("polars", dp.profile(pl.DataFrame(data))),
            ("dict", dp.profile(data)),
            ("records", dp.profile([{"date": value}])),
        ]:
            # check() refuses a flat summary as the current report.
            pairs = [(saved, text) for saved in forms(report)[:2]]
            pairs += [(text, saved) for saved in forms(report)]
            for cur, base in pairs:
                check = cur.check(baseline=base, forbid_date_format_changes=["date"]).checks[0]
                if not check.reason or check.reason["reason"] != "not_assessed":
                    wrong.append((value, route, check))
    assert not wrong, wrong


def test_text_mixed_with_typed_dates_agrees_on_every_route():
    pd = pytest.importorskip("pandas")
    text = dp.profile({"date": [ISO]})
    wrong = []
    for typed in [
        dt.date(2026, 1, 17),
        dt.datetime(2026, 1, 17, 8, 30),
        pd.Timestamp("2026-01-17"),
    ]:
        values = [ISO, typed]
        for route, report in [
            ("dict", dp.profile({"date": values})),
            ("records", dp.profile([{"date": value} for value in values])),
            ("pandas", dp.profile(pd.DataFrame({"date": pd.Series(values, dtype=object)}))),
        ]:
            check = report.check(baseline=text, forbid_date_format_changes=["date"]).checks[0]
            if not report["date"].has_native_dates or not check.reason:
                wrong.append((typed, route, report["date"].date_formats, check))
    plain = dp.profile(pd.DataFrame({"date": pd.Series([ISO, True], dtype=object)}))
    assert not plain["date"].has_native_dates
    assert not wrong, wrong


def test_a_column_named_star_is_a_plain_name():
    base = dp.profile({"*": [ISO], "other": [M]})
    cur = dp.profile({"*": [M], "other": [ISO]})
    checks = cur.check(baseline=base, forbid_date_format_changes=["*"]).checks
    assert [(check.column, check.status) for check in checks] == [("*", "failed")]


def test_coverage():
    part = dp.profile({"date": [ISO, M]}, max_rows=1)
    iso = dp.profile({"date": [ISO]})
    slash = dp.profile({"date": [M]})
    wrong = []
    for base, new, want in [
        (part, slash, "evidence_incomplete"),
        (iso, part, "evidence_incomplete"),
        (slash, part, "failed"),
        # The unread baseline rows prove day first.
        (dp.profile({"date": [N, D]}, max_rows=1), slash, "evidence_incomplete"),
        (dp.profile({"date": [N, D]}), slash, "failed"),
        (dp.profile({"date": [N, D]}, max_rows=1), dp.profile({"date": [N]}), "passed"),
    ]:
        for cur in forms(new)[:2]:
            check = cur.check(baseline=base, forbid_date_format_changes=["date"]).checks[0]
            got = check.reason["reason"] if check.reason else check.status
            if got != want:
                wrong.append((want, check))
    assert not wrong, wrong


def test_threaded_scan(tmp_path: Path):
    file = tmp_path / "large.csv"
    file.write_text("date\n" + (N + "\n") * 60000 + M + "\n", encoding="utf-8")
    wrong = []
    for threads, limit in [(1, None), (3, None), (3, 20000)]:
        report = dp.profile_file(file, threads=threads, max_rows=limit, metrics=["schema"])
        want = {"NN/NN/YYYY": 20000} if limit else {"NN/NN/YYYY": 60000, "MM/DD/YYYY": 1}
        if report["date"].date_formats != want:
            wrong.append((threads, limit, report["date"].date_formats))
        check = report.check(
            baseline=dp.profile({"date": [D]}, metrics=["schema"]),
            forbid_date_format_changes=["date"],
        ).checks[0]
        if (limit is None and (check.status != "failed" or check.observed != 1)) or (
            limit and (not check.reason or check.reason["reason"] != "evidence_incomplete")
        ):
            wrong.append((threads, limit, check))
    assert not wrong, wrong


def test_missing_evidence():
    current = dp.profile({"date": [ISO]})
    wrong = []
    for flat in [False, True]:
        for missing, want in [
            ("date_formats", "not_in_baseline"),
            ("date_forms", "definition_not_comparable"),
        ]:
            doc = current.to_dict() if flat else json.loads(current.to_json())
            if missing == "date_forms":
                del doc["metric_semantics"][missing]
            else:
                del doc["columns" if flat else "column_profiles"][0][missing]
            base = dp.ProfileReport.from_dict(doc)
            check = current.check(baseline=base, forbid_date_format_changes=["date"]).checks[0]
            if (
                not check.reason
                or check.reason["reason"] != want
                or (missing == "date_formats" and "promote" not in check.message.lower())
            ):
                wrong.append((flat, missing, check))
    assert not wrong, wrong


def test_native_dates_come_before_missing_formats():
    pa = pytest.importorskip("pyarrow")
    native = dp.profile(pa.table({"date": pa.array([dt.date(2026, 1, 16)], pa.date32())}))
    empty = dp.profile(pa.table({"date": pa.array([None], pa.date32())}))
    wrong = []
    for name, report in [("dates", native), ("all null", empty)]:
        for recorded in [True, False]:
            doc = json.loads(report.to_json())
            if not recorded:
                # As 0.16 saved it.
                del doc["column_profiles"][0]["date_formats"]
                doc["column_profiles"][0].pop("has_native_dates", None)
            base = dp.ProfileReport.from_dict(doc)
            check = (
                dp.profile({"date": [ISO]})
                .check(baseline=base, forbid_date_format_changes=["date"])
                .checks[0]
            )
            if not check.reason or check.reason["reason"] != "not_assessed":
                wrong.append((name, recorded, check.reason, check.message))
    for name, values in [("text", ["unknown"]), ("nulls", [None])]:
        base = dp.profile({"date": values})
        check = native.check(baseline=base, forbid_date_format_changes=["date"]).checks[0]
        if not check.reason or check.reason["reason"] != "not_assessed":
            wrong.append((name, check.reason, check.message))
    assert not wrong, wrong


def test_a_text_baseline_compares_the_dates_it_holds():
    base = dp.profile({"date": ["unknown", "n/a", ISO]})
    assert base["date"].data_type == "string"
    statuses = [
        dp.profile({"date": [value]})
        .check(baseline=base, forbid_date_format_changes=["date"])
        .checks[0]
        .status
        for value in [ISO, D]
    ]
    assert statuses == ["passed", "failed"]


@pytest.mark.parametrize("route", ["flag", "policy file"])
def test_the_command_line_takes_the_rule(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], route: str
):
    source, baseline = tmp_path / "daily.csv", tmp_path / "baseline.json"
    source.write_text("a=b,w\n2026-01-16,2026-01-16\n2026-01-16,2026-01-16\n", encoding="utf-8")
    dp.profile(source).save(baseline)
    source.write_text("a=b,w\n1/16/2026,2026-01-16\n1/16/2026,2026-01-16\n", encoding="utf-8")
    if route == "flag":
        rule = ["--forbid-date-format-change", "a=b", "--forbid-date-format-change", "w"]
    else:
        policy = tmp_path / "policy.json"
        policy.write_text(
            json.dumps({"forbid_date_format_changes": ["a=b", "w"]}), encoding="utf-8"
        )
        rule = ["--policy", str(policy)]
    assert entrypoint.main([str(source), "--baseline", str(baseline), "--json", *rule]) == 1
    document = json.loads(capsys.readouterr().out)
    checks = {check["column"]: check["status"] for check in document["checks"]}
    assert checks == {"a=b": "failed", "w": "passed"}
