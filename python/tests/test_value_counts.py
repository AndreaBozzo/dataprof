"""Exact value counts and the allowed_values / forbid_new_values gate rules (#1067)."""

from __future__ import annotations

import datetime as dt
import decimal
import json
from pathlib import Path

import dataprof as dp
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dataprof.check.__main__ import main as check_main


def _write(path: Path, text: str) -> Path:
    path.write_text(text, encoding="utf-8")
    return path


def test_default_report_omits_value_counts(tmp_path: Path) -> None:
    csv_path = _write(tmp_path / "data.csv", "status,amount\nactive,10\nclosed,20\n")
    report = dp.profile(csv_path)
    assert report["status"].value_counts is None
    raw_doc = json.loads(report.to_json())
    assert all("value_counts" not in col for col in raw_doc["column_profiles"])
    assert "value_counts" not in (raw_doc.get("analysis_settings") or {})
    flat = report.to_dict()
    assert all("value_counts" not in col for col in flat["columns"])


def test_supplier_case_from_issue_1067(tmp_path: Path) -> None:
    suppliers = ["SUP_A", "SUP_B", "SUP_C", "SUP_D", "SUP_E", "SUP_F"]
    base_rows = ["supplier,amount"] + [
        f"{suppliers[i % len(suppliers)]},{i + 1}" for i in range(120)
    ]
    defect_rows = base_rows + [f"ND,{1000 + i}" for i in range(836)]
    healthy_rows = base_rows + [f"{suppliers[i % len(suppliers)]},{2000 + i}" for i in range(60)]

    base_path = _write(tmp_path / "day1.csv", "\n".join(base_rows) + "\n")
    defect_path = _write(tmp_path / "day2.csv", "\n".join(defect_rows) + "\n")
    healthy_path = _write(tmp_path / "day3.csv", "\n".join(healthy_rows) + "\n")

    baseline = dp.profile(base_path, value_counts=["supplier"])
    defect = dp.profile(defect_path, value_counts=["supplier"])
    healthy = dp.profile(healthy_path, value_counts=["supplier"])

    # Both rules fail on ND and name it with its count
    res_allowed = defect.check(allowed_values={"supplier": suppliers})
    assert res_allowed.verdict == "fail"
    chk = res_allowed.checks[0]
    assert chk.code == "allowed_values"
    assert "ND" in chk.message and "836" in chk.message
    assert chk.unexpected_values is not None
    assert chk.unexpected_values["samples"] == [{"value": "ND", "count": 836}]

    res_new = defect.check(baseline=baseline, forbid_new_values=["supplier"])
    assert res_new.verdict == "fail"
    chk = res_new.checks[0]
    assert chk.code == "forbid_new_values"
    assert "ND" in chk.message and "836" in chk.message
    assert chk.unexpected_values is not None
    assert chk.unexpected_values["samples"] == [{"value": "ND", "count": 836}]

    # Healthy next day where existing suppliers only gain rows passes both
    assert healthy.check(allowed_values={"supplier": suppliers}).passed
    assert healthy.check(baseline=baseline, forbid_new_values=["supplier"]).passed


def test_route_parity_across_python_inputs(tmp_path: Path) -> None:
    csv_text = (
        "status,flag,num,code,when\n"
        "active,true,1,01,2024-01-02\n"
        "active,TRUE,1.0,01,2024-01-02\n"
        "closed,False,1e0,1,2024-01-03\n"
        " EMEA,false,2, EMEA,2024-01-03\n"
        "EMEA ,true,2.0,EMEA ,2024-01-03\n"
        "emea,True,,emea,\n"
        "NA,NULL,N/A,,\n"
    )
    rows = [
        {"status": "active", "flag": True, "num": 1, "code": "01", "when": "2024-01-02"},
        {"status": "active", "flag": True, "num": 1.0, "code": "01", "when": "2024-01-02"},
        {"status": "closed", "flag": False, "num": 1, "code": "1", "when": "2024-01-03"},
        {"status": " EMEA", "flag": False, "num": 2, "code": " EMEA", "when": "2024-01-03"},
        {"status": "EMEA ", "flag": True, "num": 2.0, "code": "EMEA ", "when": "2024-01-03"},
        {"status": "emea", "flag": True, "num": None, "code": "emea", "when": None},
        {"status": None, "flag": None, "num": None, "code": None, "when": None},
    ]

    csv_path = _write(tmp_path / "data.csv", csv_text)
    json_path = _write(tmp_path / "data.json", json.dumps(rows))
    jsonl_path = _write(tmp_path / "data.jsonl", "\n".join(json.dumps(r) for r in rows) + "\n")

    table = pa.table(
        {
            "status": pa.array(
                ["active", "active", "closed", " EMEA", "EMEA ", "emea", None],
                type=pa.dictionary(pa.int32(), pa.string()),
            ),
            "flag": pa.array([True, True, False, False, True, True, None], type=pa.bool_()),
            "num": pa.array(
                [
                    decimal.Decimal("1.00"),
                    decimal.Decimal("1.00"),
                    decimal.Decimal("1.00"),
                    decimal.Decimal("2.00"),
                    decimal.Decimal("2.00"),
                    None,
                    None,
                ],
                type=pa.decimal128(6, 2),
            ),
            "code": pa.array(["01", "01", "1", " EMEA", "EMEA ", "emea", None], type=pa.string()),
            "when": pa.array(
                [
                    dt.date(2024, 1, 2),
                    dt.date(2024, 1, 2),
                    dt.date(2024, 1, 3),
                    dt.date(2024, 1, 3),
                    dt.date(2024, 1, 3),
                    None,
                    None,
                ],
                type=pa.date32(),
            ),
        }
    )
    pq_path = tmp_path / "data.parquet"
    pq.write_table(table, pq_path)

    pdf = pd.DataFrame(
        {
            "status": pd.Categorical(
                ["active", "active", "closed", " EMEA", "EMEA ", "emea", None]
            ),
            "flag": pd.Series([True, True, False, False, True, True, None], dtype="boolean"),
            "num": pd.Series([1.0, 1.0, 1.0, 2.0, 2.0, None, None], dtype="Float64"),
            "code": pd.Series(["01", "01", "1", " EMEA", "EMEA ", "emea", None], dtype="object"),
            "when": pd.Series(
                [
                    dt.date(2024, 1, 2),
                    dt.date(2024, 1, 2),
                    dt.date(2024, 1, 3),
                    dt.date(2024, 1, 3),
                    dt.date(2024, 1, 3),
                    None,
                    None,
                ],
                dtype="object",
            ),
        }
    )
    pldf = pl.from_arrow(table)
    col_dict = {key: [row[key] for row in rows] for key in rows[0]}

    class _StreamOnly:
        def __init__(self, tbl: pa.Table) -> None:
            self._tbl = tbl

        def __arrow_c_stream__(self, requested_schema=None):
            return self._tbl.to_reader().__arrow_c_stream__(requested_schema)

    cols = ["status", "flag", "num", "code", "when"]
    routes: list[tuple[str, dp.ProfileReport]] = [
        ("CSV path", dp.profile(csv_path, value_counts=cols)),
        ("CSV profile_file", dp.profile_file(csv_path, value_counts=cols)),
        ("CSV Profiler builder", dp.Profiler().value_counts(cols).profile(csv_path)),
        ("CSV bytes", dp.profile(csv_text.encode(), format="csv", value_counts=cols)),
        ("JSON path", dp.profile(json_path, value_counts=cols)),
        ("JSON bytes", dp.profile(json.dumps(rows).encode(), format="json", value_counts=cols)),
        ("JSONL path", dp.profile(jsonl_path, value_counts=cols)),
        ("Parquet path", dp.profile(pq_path, value_counts=cols)),
        ("Parquet bytes", dp.profile(pq_path.read_bytes(), format="parquet", value_counts=cols)),
        ("Arrow Table", dp.profile(table, value_counts=cols)),
        ("Arrow C Stream", dp.profile(_StreamOnly(table), value_counts=cols)),
        ("Arrow batch iterable", dp.profile(table.to_batches(max_chunksize=3), value_counts=cols)),
        ("pandas DataFrame", dp.profile(pdf, value_counts=cols)),
        ("polars DataFrame", dp.profile(pldf, value_counts=cols)),
        ("Python rows", dp.profile(rows, value_counts=cols)),
        ("Python dict", dp.profile(col_dict, value_counts=cols)),
    ]

    expected = {col: routes[0][1][col].value_counts for col in cols}
    wrong: list[str] = []
    for route_name, report in routes:
        for col in cols:
            got = report[col].value_counts
            if got != expected[col]:
                wrong.append(f"({route_name}, {col}): got {got!r}, expected {expected[col]!r}")
    assert not wrong, "Route parity mismatches:\n" + "\n".join(wrong)


def test_caps_validation_and_option_errors(tmp_path: Path) -> None:
    csv_path = _write(tmp_path / "c.csv", "v\na\nb\nc\nd\n")

    # Exact cap -> complete; one more -> exceeded with no values key
    rep_ok = dp.profile(csv_path, value_counts={"v": 4})
    assert rep_ok["v"].value_counts == {
        "state": "complete",
        "limit": 4,
        "values": [
            {"value": "a", "count": 1},
            {"value": "b", "count": 1},
            {"value": "c", "count": 1},
            {"value": "d", "count": 1},
        ],
    }
    rep_ex = dp.profile(csv_path, value_counts={"v": 3})
    assert rep_ex["v"].value_counts == {"state": "exceeded", "limit": 3}
    assert "values" not in rep_ex["v"].value_counts

    # Invalid caps and types refused
    with pytest.raises(ValueError, match="1024"):
        dp.profile(csv_path, value_counts={"v": 0})
    with pytest.raises(ValueError, match="1024"):
        dp.profile(csv_path, value_counts={"v": 1025})
    with pytest.raises(TypeError, match="value_counts"):
        dp.profile(csv_path, value_counts="v")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="value_counts"):
        dp.profile(csv_path, value_counts={"v": True})
    with pytest.raises(ValueError, match="absent"):
        dp.profile(csv_path, value_counts=["nonexistent"])


def test_leaks_and_withheld_across_all_outputs(tmp_path: Path) -> None:
    marker = "SUPER_SECRET_MARKER_8821"
    emails = ["alice@example.com", "bob@example.org", "carol@test.net"]
    csv_text = f"tag,email\n{marker},{emails[0]}\n{marker},{emails[1]}\nother,{emails[2]}\n"
    csv_path = _write(tmp_path / "leaks.csv", csv_text)

    for metrics in (None, ["schema"]):
        report = dp.profile(csv_path, value_counts=["tag", "email"], metrics=metrics)

        # Marker is stored in value_counts / to_dict / to_json, never in LLM/HTML/repr/findings
        assert report["tag"].value_counts is not None
        assert report["tag"].value_counts["state"] == "complete"
        assert marker in report.to_json()
        assert marker in json.dumps(report.to_dict())

        llm_plain = report.to_llm_context(include_samples=False)
        llm_samples = report.to_llm_context(include_samples=True)
        html = report.to_html()
        rep_str = repr(report)
        col_str = repr(report["tag"])
        findings_str = json.dumps(report.findings().to_dict())

        for label, text in [
            ("to_llm_context()", llm_plain),
            ("to_llm_context(include_samples=True)", llm_samples),
            ("to_html()", html),
            ("repr(report)", rep_str),
            ("repr(col)", col_str),
            ("findings()", findings_str),
        ]:
            assert marker not in text, f"marker leaked into {label} (metrics={metrics})"

        # LLM context and HTML report state & count without raw values
        assert "complete (2 values)" in llm_plain
        assert "complete (2 values)" in html
        assert "withheld (Email)" in llm_plain
        assert "withheld (Email)" in html

        # Email column is withheld in every output, with and without patterns pack
        assert report["email"].value_counts == {
            "state": "withheld",
            "limit": 64,
            "reason": "Email",
        }
        res_allowed = report.check(allowed_values={"email": ["other"]})
        assert res_allowed.verdict == "inconclusive"
        res_new = report.check(baseline=report, forbid_new_values=["email"])
        assert res_new.verdict == "inconclusive"

        all_outputs = "\n".join(
            [
                report.to_json(),
                json.dumps(report.to_dict()),
                llm_plain,
                llm_samples,
                html,
                rep_str,
                repr(report["email"]),
                findings_str,
                res_allowed.to_json(),
                str(res_allowed),
                res_new.to_json(),
                str(res_new),
            ]
        )
        for email in emails:
            assert email not in all_outputs, f"email leaked (metrics={metrics})"


def test_report_forms_roundtrip_and_older_report(tmp_path: Path) -> None:
    csv_path = _write(
        tmp_path / "rt.csv",
        "status,email,many\nactive,a@example.com,v1\nclosed,b@example.org,v2\nactive,c@test.net,v3\n",
    )
    report = dp.profile(csv_path, value_counts={"status": 64, "email": 64, "many": 2})

    # Canonical JSON round-trip
    from_json = dp.ProfileReport.from_json(report.to_json())
    # Flat summary dict round-trip
    from_dict = dp.ProfileReport.from_dict(report.to_dict())
    for col in ("status", "email", "many"):
        assert from_json[col].value_counts == report[col].value_counts
        assert from_dict[col].value_counts == report[col].value_counts

    # Older flat summary without value_counts loads with None
    old_dict = report.to_dict()
    for col in old_dict["columns"]:
        col.pop("value_counts", None)
    (old_dict.get("analysis_settings") or {}).pop("value_counts", None)
    old_report = dp.ProfileReport.from_dict(old_dict)
    assert all(old_report[name].value_counts is None for name in old_report)


def test_rules_allowed_values_canonical_and_forbid_new_values(tmp_path: Path) -> None:
    csv_path = _write(tmp_path / "nums.csv", "code\n1\n1.0\n1e0\n01\ntrue\nTRUE\n")
    report = dp.profile(csv_path, value_counts=["code"])

    # 1, 1.0, and "1" are identical; "01" is separate; True == "true"
    assert report.check(allowed_values={"code": [1, "01", True]}).passed
    assert report.check(allowed_values={"code": [1.0, "01", "true"]}).passed
    assert report.check(allowed_values={"code": ["1", "01", "TRUE"]}).passed
    # Missing "01" fails even though 1 is allowed
    res = report.check(allowed_values={"code": [1, True]})
    assert res.verdict == "fail"
    assert res.checks[0].unexpected_values is not None
    assert res.checks[0].unexpected_values["samples"] == [{"value": "01", "count": 1}]

    # Null in allowed_values is refused
    with pytest.raises(ValueError, match="null"):
        report.check(allowed_values={"code": [None]})

    # Policy file works in report.check(policy=...)
    policy_path = _write(
        tmp_path / "policy.json",
        json.dumps({"allowed_values": {"code": [1, 1.0, "01", True]}}),
    )
    assert report.check(policy=policy_path).passed

    # Full evidence table for allowed_values in Python:
    # 1. partial scan with unexpected value -> fail
    partial_bad = dp.profile(
        _write(tmp_path / "pb.csv", "v\nok\nBAD\nok\n"),
        max_rows=2,
        value_counts=["v"],
    )
    res = partial_bad.check(allowed_values={"v": ["ok"]})
    assert res.verdict == "fail"
    assert "BAD" in res.checks[0].message

    # 2. partial scan with nothing outside set -> inconclusive (full_source), pass (observed)
    partial_ok = dp.profile(
        _write(tmp_path / "po.csv", "v\nok\nok\nBAD\n"),
        max_rows=2,
        value_counts=["v"],
    )
    assert partial_ok.check(allowed_values={"v": ["ok"]}).verdict == "inconclusive"
    assert partial_ok.check(allowed_values={"v": ["ok"]}, scope="observed").passed

    # 3. cap exceeded with cap >= allowed set size -> fail (counts only, no values)
    exceeded = dp.profile(
        _write(tmp_path / "ex.csv", "v\na\nb\nc\nd\n"),
        value_counts={"v": 3},
    )
    res_ex_fail = exceeded.check(allowed_values={"v": ["a", "b", "c"]})
    assert res_ex_fail.verdict == "fail"
    assert res_ex_fail.checks[0].unexpected_values == {
        "allowed_count": 3,
        "limit": 3,
    }

    # 4. cap exceeded with allowed set larger than cap -> inconclusive, mentions raising cap
    res_ex_inc = exceeded.check(allowed_values={"v": ["a", "b", "c", "d", "e"]})
    assert res_ex_inc.verdict == "inconclusive"
    assert "raise" in res_ex_inc.checks[0].message.lower()

    # 5. not requested -> inconclusive
    unreq = dp.profile(_write(tmp_path / "ur.csv", "v\na\nb\n"))
    assert unreq.check(allowed_values={"v": ["a", "b"]}).verdict == "inconclusive"

    # Full matrix for forbid_new_values in Python:
    base_full = dp.profile(_write(tmp_path / "bf.csv", "v\na\nb\nc\n"), value_counts=["v"])
    shrunk = dp.profile(_write(tmp_path / "sh.csv", "v\na\nb\n"), value_counts=["v"])
    # disappearing value passes
    assert shrunk.check(baseline=base_full, forbid_new_values=["v"]).passed
    # baseline without map -> inconclusive
    assert shrunk.check(baseline=unreq, forbid_new_values=["v"]).verdict == "inconclusive"
    # partial baseline -> inconclusive
    base_partial = dp.profile(
        _write(tmp_path / "bp.csv", "v\na\nb\n"), max_rows=1, value_counts=["v"]
    )
    assert shrunk.check(baseline=base_partial, forbid_new_values=["v"]).verdict == "inconclusive"
    # exceeded on baseline -> inconclusive
    assert shrunk.check(baseline=exceeded, forbid_new_values=["v"]).verdict == "inconclusive"
    # exceeded on current: limit >= baseline_distinct fails; limit < baseline_distinct inconclusive
    assert exceeded.check(baseline=base_full, forbid_new_values=["v"]).verdict == "fail"
    exceeded_small = dp.profile(_write(tmp_path / "exs.csv", "v\na\nb\nc\n"), value_counts={"v": 2})
    assert (
        exceeded_small.check(baseline=base_full, forbid_new_values=["v"]).verdict == "inconclusive"
    )
    # allow_missing_baseline=True -> not_applicable
    first_run = shrunk.check(allow_missing_baseline=True, forbid_new_values=["v"])
    assert first_run.passed
    assert first_run.checks[0].status == "not_applicable"

    # Mostly plain column holding one email address (1 of 20 distinct = 5%, below
    # the finding predicate's 0.5 confidence bar for Email at 31.25%): not withheld.
    plain_plus_one = _write(
        tmp_path / "plain_email.csv",
        "v\n" + "\n".join([f"code_{i}" for i in range(19)] + ["stray@example.com"]) + "\n",
    )
    rep_plain = dp.profile(plain_plus_one, value_counts=["v"])
    assert rep_plain["v"].value_counts is not None
    assert rep_plain["v"].value_counts["state"] == "complete"


def test_check_cli_flags_and_policy_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    suppliers = ["SUP_A", "SUP_B", "SUP_C", "SUP_D", "SUP_E", "SUP_F"]
    base_csv = _write(
        tmp_path / "base.csv",
        "supplier\n" + "\n".join(suppliers * 2) + "\n",
    )
    bad_csv = _write(
        tmp_path / "bad.csv",
        "supplier\n" + "\n".join(suppliers + ["ND"] * 5) + "\n",
    )
    ok_csv = _write(
        tmp_path / "ok.csv",
        "supplier\n" + "\n".join(suppliers[:4] * 3) + "\n",
    )
    base_json = tmp_path / "base.json"

    # Promote baseline recording value_counts via --value-counts-limit
    rc = check_main(
        [
            str(base_csv),
            "--min-rows",
            "1",
            "--value-counts-limit",
            "supplier=64",
            "--promote",
            str(base_json),
        ]
    )
    assert rc == 0

    # CLI --allowed-values fails on ND and names it with count
    rc = check_main(
        [
            str(bad_csv),
            "--allowed-values",
            "supplier=" + ",".join(suppliers),
            "--json",
        ]
    )
    assert rc == 1
    out = json.loads(capsys.readouterr().out)
    assert out["checks"][0]["code"] == "allowed_values"
    assert "ND" in out["checks"][0]["message"]
    assert "5" in out["checks"][0]["message"]

    # CLI --forbid-new-values fails on bad_csv and passes on ok_csv (even with missing suppliers)
    rc = check_main(
        [
            str(bad_csv),
            "--baseline",
            str(base_json),
            "--forbid-new-values",
            "supplier",
            "--json",
        ]
    )
    assert rc == 1
    out = json.loads(capsys.readouterr().out)
    assert out["checks"][0]["code"] == "forbid_new_values"
    assert out["checks"][0]["unexpected_values"]["samples"] == [{"value": "ND", "count": 5}]

    rc = check_main(
        [
            str(ok_csv),
            "--baseline",
            str(base_json),
            "--forbid-new-values",
            "supplier",
        ]
    )
    assert rc == 0


def test_month_first_dates_and_signed_phones(tmp_path: Path) -> None:
    path = _write(
        tmp_path / "us.csv",
        "day,phone\n03/04/2026,+393331234567\n03/25/2026,+393331234568\n",
    )
    report = dp.profile(str(path), value_counts=["day", "phone"])
    counts = report["day"].value_counts
    assert counts is not None
    assert counts["slash_date_order"] == "month_first"
    assert [item["value"] for item in counts["values"]] == ["2026-03-04", "2026-03-25"]
    assert report.check(allowed_values={"day": ["03/04/2026", "03/25/2026"]}).passed
    restored = dp.ProfileReport.from_dict(report.to_dict())
    assert restored.to_dict() == report.to_dict()
    assert report["phone"].value_counts == {
        "state": "withheld",
        "limit": 64,
        "reason": "Phone (IT)",
    }


def test_allowed_decimals_keep_every_digit(tmp_path: Path) -> None:
    exact = "0.10000000000000001"
    column = pa.array([decimal.Decimal(exact)], pa.decimal128(20, 17))
    frame = pd.DataFrame({"v": [decimal.Decimal(exact)]})
    for source in (pa.table({"v": column}), frame):
        report = dp.profile(source, value_counts=["v"])
        assert report.check(allowed_values={"v": [exact]}).passed
    report = dp.profile(pa.table({"v": column}), value_counts=["v"])
    assert not report.check(allowed_values={"v": ["0.1"]}).passed
    policy = _write(tmp_path / "policy.json", f'{{"allowed_values": {{"v": [{exact}]}}}}')
    assert report.check(policy=policy).passed
    floats = dp.profile(pa.table({"v": [0.1]}), value_counts=["v"])
    assert floats.check(allowed_values={"v": [exact]}).passed
