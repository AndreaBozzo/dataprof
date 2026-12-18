"""Numeric date candidates across text and typed inputs (#815)."""

import importlib.util
import json
from datetime import datetime

import dataprof as dp
import pytest
from _profile_routes import NAME, _routes

CASES = {
    "day": (["20240115", "20240229"], "compact_date"),
    "stamp": (["20261201003000", "20261228213000"], "compact_date"),
    "fraction": (["20261201033000.125", "20261228213000.123456789"], "compact_date"),
    "bad_day": (["20240231"], None),
    "year": (["17991231"], None),
    "short": (["2024011"], None),
    "bad_clock": (["20240115240000"], None),
    "mixed": (["20240115", "42"], None),
    "early": (["946684799", "1705312200"], None),
    "late": (["1705312200", "4102444800"], None),
    "negative": (["-1705312200"], None),
    "plus": (["+1705312200"], None),
    "zero": (["01705312200"], None),
    "decimal": (["1705312200.0"], None),
    "mixed_units": (["1705312200", "1705312200000"], None),
    "seq": ([str(2_000_000_000 + i) for i in range(60)], None),
    "one": ([str(1_100_000_000 + i) for i in range(60)], None),
    "spread": ([str(1_000_000_000 + i * 150_000_017) for i in range(60)], None),
    "daily": ([str(1_705_312_200 + i * 86_400) for i in range(60)], "epoch_seconds"),
    # YYYYMMDDHH and YYYYMMDDHHMM also fit an epoch window: a day, not seconds.
    "hourly": ([f"20240115{h:02}" for h in range(24)], "compact_date"),
    "minutes": ([f"2024011512{m:02}" for m in range(0, 60, 10)], "compact_date"),
    "bad_hour": (["2024011524"], "epoch_seconds"),  # hour 24: not compact, still epoch
}
for power, unit in enumerate(("seconds", "milliseconds", "microseconds", "nanoseconds")):
    scale = 1000**power
    CASES[unit] = ([str(946684800 * scale), str(4102444800 * scale - 1)], f"epoch_{unit}")


def _check(wrong, label, report, form, size, dtype=None):
    col = report[NAME]
    if dtype and col.data_type != dtype:
        wrong.append(f"{label} type {col.data_type}")
    if form and (col.numeric_date_count, col.numeric_date_form) != (size, form):
        wrong.append(f"{label} count {col.numeric_date_count} form {col.numeric_date_form}")
    expected = (
        []
        if not form
        else [dict(form=form, numeric_count=size, numeric_date_count=size, non_null_count=size)]
    )
    for kind, version in (
        ("native", report),
        ("flat", dp.ProfileReport.from_dict(report.to_dict())),
        ("canonical", dp.ProfileReport.from_dict(json.loads(report.to_json()))),
    ):
        evidence = [f.evidence for f in version.findings().findings if f.code == "numeric_dates"]
        if evidence != expected:
            wrong.append(f"{label} {kind} {evidence}")


def test_text_routes(tmp_path):
    wrong = []
    for route, profile in _routes(tmp_path).items():
        for label, (values, form) in CASES.items():
            dtype = "string" if form == "compact_date" else "integer" if form else None
            _check(wrong, f"{route} {label}", profile(label, values), form, len(values), dtype)
    assert not wrong, "\n".join(wrong)


def test_a_value_that_is_not_a_number_drops_the_form(tmp_path):
    # Year-prefixed codes such as a collision index: the all-digit ones fit
    # the epoch-millisecond window, the others hold letters. Not timestamps.
    cases = {
        "codes": ["2023010419183", "2023010419184", "2023440JH0331"],
        "epoch_and_word": ["1705312200"] * 9 + ["other"],
        "compact_and_word": ["20240115", "20240116", "pending"],
    }
    wrong = []
    for route, profile in _routes(tmp_path).items():
        for label, values in cases.items():
            report = profile(label, values)
            forms = [f for f in report.findings().findings if f.code == "numeric_dates"]
            if forms or report[NAME].numeric_date_form is not None:
                wrong.append(f"{route} {label} {report[NAME].data_type} {forms}")
    assert not wrong, "\n".join(wrong)


def test_numeric_inputs(tmp_path):
    wrong = []
    for label, (strings, form) in CASES.items():
        if label in {"plus", "zero"}:
            continue
        floating = label in {"fraction", "decimal"}
        values = list(map(float if floating else int, strings))
        data = {NAME: values}
        rows = [{NAME: v} for v in values]
        sources = {"dict": data, "records": rows}
        for ext, text in [
            ("json", json.dumps(rows)),
            ("jsonl", "\n".join(map(json.dumps, rows)) + "\n"),
        ]:
            path = tmp_path / f"{label}.{ext}"
            path.write_text(text, encoding="utf-8")
            sources[ext] = str(path)
        if floating:
            for route, source in sources.items():
                _check(
                    wrong,
                    f"{route} {label}",
                    dp.profile(source),
                    form,
                    len(values),
                    "string" if form else "float",
                )
            continue
        if importlib.util.find_spec("pyarrow"):
            import pyarrow as pa
            import pyarrow.parquet as pq

            sources["arrow"] = pa.table(data)
            path = tmp_path / f"{label}.parquet"
            pq.write_table(sources["arrow"], path)
            sources["parquet"] = str(path)
        if importlib.util.find_spec("pandas"):
            import pandas as pd

            for dtype in ("object", "int64"):
                sources[dtype] = pd.DataFrame(data, dtype=dtype)
        if importlib.util.find_spec("polars"):
            import polars as pl

            sources["polars"] = pl.DataFrame(data)
        for route, source in sources.items():
            report = dp.profile(source)
            declared = route in {"arrow", "parquet", "int64", "polars", "object"}
            dtype = "integer" if declared or form else None
            if form == "compact_date" and not declared:
                dtype = "string"
            _check(
                wrong,
                f"{route} {label}",
                report,
                form,
                len(values),
                dtype,
            )
            if form and declared and report[NAME].mean is None:
                wrong.append(f"{route} {label} missing mean")
    assert not wrong, "\n".join(wrong)


def test_exempt_types():
    pa = pytest.importorskip("pyarrow")
    dates = {NAME: [datetime(2024, 1, 15)]}
    reports = {
        "timestamp": dp.profile(pa.table(dates)),
        "float": dp.profile(pa.table({NAME: [1705312200.0]})),
        "identifier": dp.profile({NAME: [1705312200, 1705398600]}, identifier_columns=[NAME]),
    }
    if importlib.util.find_spec("pandas"):
        import pandas as pd

        reports["datetime64"] = dp.profile(pd.DataFrame(dates))
    wrong = []
    for label, report in reports.items():
        _check(wrong, label, report, None, 1)
        if report[NAME].numeric_date_count is not None:
            wrong.append(f"{label} counted")
    assert not wrong, "\n".join(wrong)


def test_policy_and_old_summary():
    report = dp.profile({NAME: ["20240115", "20240229"]})
    assert "compact date" in report.to_llm_context()
    assert report.check(forbid_findings=["numeric_dates"]).checks[0].status == "failed"
    summary = report.to_dict()
    for key in ("numeric_date_count", "numeric_date_form"):
        del summary["columns"][0][key]
    old = dp.ProfileReport.from_dict(summary)
    assert old[NAME].numeric_date_count is None
    assert [r["reason"] for r in old.findings().not_evaluated if r["code"] == "numeric_dates"] == [
        "unrecorded"
    ]


def test_rendered_flag_follows_the_finding_rule():
    # A restored summary can carry a form whose count no longer covers every
    # number; the rendered flag must then stay quiet, as the finding does.
    report = dp.profile({"d": ["20240115", "20240116"]})
    assert "every number could represent a date" in report.to_llm_context()
    data = report.to_dict()
    data["columns"][0]["numeric_date_count"] = 1
    restored = dp.ProfileReport.from_dict(data)
    assert not [f for f in restored.findings().findings if f.code == "numeric_dates"]
    assert "every number could represent a date" not in restored.to_llm_context()


def test_rendered_flag_needs_a_fully_numeric_column():
    # A restored form on a column that also holds a word stays quiet in both
    # the findings and the rendered context.
    data = dp.profile({"d": ["20240115", "20240116", "pending"]}).to_dict()
    column = data["columns"][0]
    assert column["numeric_date_count"] == 2 and "numeric_date_form" not in column
    column["numeric_date_form"] = "compact_date"
    restored = dp.ProfileReport.from_dict(data)
    assert not [f for f in restored.findings().findings if f.code == "numeric_dates"]
    assert "every number could represent a date" not in restored.to_llm_context()
