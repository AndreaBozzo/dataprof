"""Capped slash-date witnesses, paired with tests/it/unsettled_slash_order.rs."""

import asyncio
import csv
import io
import json
from typing import Any, NamedTuple

import dataprof as dp
import dataprof.asyncio as dpa
import pytest
from dataprof.check.__main__ import main


class Case(NamedTuple):
    name: str
    csv: str
    cap: int
    rule: str
    reference: str
    survives: bool = False


CASES = (
    Case("key", "d,k\n2/1/2024,A\n2024-01-02,A\n1/31/2024,B\n", 2, "key", "2024-04-01"),
    Case("future", "event_date\n1/2/2024\n1/13/2024\n", 1, "future_dates", "2024-01-15"),
    Case(
        "pair",
        "start,end\n1/2/2024,2024-01-15\n1/13/2024,2024-01-15\n",
        1,
        "temporal_order_violations",
        "2024-04-01",
    ),
    Case(
        "month-first to mixed",
        "event_date\n2/1/2024\n12/31/2023\n31/12/2023\n",
        2,
        "future_dates",
        "2024-01-15",
    ),
    Case(
        "key in both orders",
        "d,k\n2/1/2024,A\n02/01/2024,A\n1/31/2024,B\n",
        2,
        "key",
        "2024-04-01",
        True,
    ),
    Case(
        "ISO key",
        "d,k\n2024-01-02,A\n2024-01-02,A\n2024-01-31,B\n",
        2,
        "key",
        "2024-04-01",
        True,
    ),
    Case(
        "future in both orders",
        "event_date\n2/3/2024\n1/13/2024\n",
        1,
        "future_dates",
        "2024-01-15",
        True,
    ),
    Case(
        "unambiguous slash future",
        "event_date\n1/31/2024\n1/13/2024\n",
        1,
        "future_dates",
        "2024-01-15",
        True,
    ),
    Case(
        "pair in both orders",
        "start,end\n2/3/2024,2024-01-15\n1/13/2024,2024-01-15\n",
        1,
        "temporal_order_violations",
        "2024-04-01",
        True,
    ),
)

SCOPES = ("full_source", "observed")


def profile_options(case: Case) -> dict[str, Any]:
    options: dict[str, Any] = {"reference_date": case.reference}
    if case.rule == "key":
        options["unique_keys"] = [["d", "k"]]
    return options


def policy_options(case: Case) -> dict[str, Any]:
    if case.rule == "key":
        return {"unique_columns": [["d", "k"]]}
    return {"forbid_findings": [case.rule]}


def expected(case: Case, capped: bool, scope: str) -> str:
    if case.survives:
        return "fail"
    if capped:
        return "inconclusive" if scope == "full_source" else "fail"
    return "pass"


def verify_check(label, verdict, check, case, capped, scope, wrong):
    wanted = expected(case, capped, scope)
    status = {"pass": "passed", "fail": "failed", "inconclusive": "not_evaluated"}[wanted]
    if (verdict, check["status"], check["observed"]) != (wanted, status, int(wanted != "pass")):
        wrong.append(f"{label}/{scope}: expected {wanted}, got {verdict} {check}")
    if wanted == "inconclusive" and (
        check.get("reason") != "evidence_incomplete"
        or "slash-date order is not settled by the rows read" not in check["message"]
        or "Read every row" not in check["message"]
    ):
        wrong.append(f"{label}/{scope}: missing slash-date explanation in {check}")


def verify_report(label, report, case, capped, wrong):
    for scope in SCOPES:
        try:
            result = report.check(scope=scope, **policy_options(case))
            (check,) = result.to_dict()["checks"]
            verify_check(label, result.verdict, check, case, capped, scope, wrong)
        except Exception as exc:
            wrong.append(f"{label}/{scope}: {exc!r}")


def test_unsettled_slash_order_sync(tmp_path):
    wrong: list[str] = []
    path = tmp_path / "source.csv"
    for case in CASES:
        path.write_text(case.csv, encoding="utf-8")
        for cap in (case.cap, None):
            for route in ("auto", "incremental", "columnar", "row stop", "CSV bytes"):
                label = f"{case.name}/{route}/{cap}"
                try:
                    options = profile_options(case)
                    if route == "row stop":
                        if cap is not None:
                            options["stop_condition"] = dp.StopCondition.max_rows(cap)
                        report = dp.profile_file(path, engine="incremental", **options)
                    elif route == "CSV bytes":
                        report = dp.profile(
                            case.csv.encode(), format="csv", max_rows=cap, **options
                        )
                    else:
                        if route == "columnar" and not dp.capabilities().arrow_interop:
                            continue
                        report = dp.profile_file(path, engine=route, max_rows=cap, **options)
                    verify_report(label, report, case, cap is not None, wrong)
                    if route == "CSV bytes":
                        saved = tmp_path / "report.json"
                        report.save(saved)
                        verify_report(
                            f"{label}/saved",
                            dp.ProfileReport.load(saved),
                            case,
                            cap is not None,
                            wrong,
                        )
                except Exception as exc:
                    wrong.append(f"{label}: {exc!r}")
        header, *rows = case.csv.splitlines()
        sampled_csv = (
            header + "\n" + "".join(f"{row}\n{rows[case.cap]}\n" for row in rows[: case.cap])
        )
        path.write_text(sampled_csv, encoding="utf-8")
        try:
            sampled = dp.profile_file(
                path, sampling=dp.SamplingStrategy.systematic(2), **profile_options(case)
            )
            verify_report(f"{case.name}/systematic sample", sampled, case, True, wrong)
        except Exception as exc:
            wrong.append(f"{case.name}/systematic sample: {exc!r}")
    assert not wrong, "\n".join(wrong)


def test_unsettled_slash_order_on_older_canonical_reports():
    wrong: list[str] = []
    for case in (*CASES[:3], next(case for case in CASES if case.name == "ISO key")):
        report = dp.profile(
            case.csv.encode(), format="csv", max_rows=case.cap, **profile_options(case)
        )
        document = json.loads(report.to_json())
        flat = dp.ProfileReport.from_dict(report.to_dict())
        if case.rule == "key":
            del document["composite_keys"][0]["repeat_survives_slash_order"]
            if flat.composite_keys != report.composite_keys:
                wrong.append(f"{case.name}: the flat summary lost key evidence")
        else:
            timeliness = document["quality"]["metrics"]["timeliness"]
            field = (
                "future_dates_survive_slash_order"
                if case.rule == "future_dates"
                else "temporal_violations_survive_slash_order"
            )
            flags = flat.to_dict()["quality"]["timeliness"]
            if flags.get(field) != timeliness.pop(field):
                wrong.append(f"{case.name}: the flat summary lost timeliness evidence")
        restored = dp.ProfileReport.from_json(json.dumps(document))
        verify_report(f"{case.name}/older report", restored, case, True, wrong)
    assert not wrong, "\n".join(wrong)


def test_unsettled_slash_order_async():
    if not dp.capabilities().async_streaming:
        pytest.skip("async streaming is required")
    wrong: list[str] = []

    async def verify():
        for case in CASES:
            records = list(csv.DictReader(io.StringIO(case.csv)))
            for fmt, raw in (
                ("csv", case.csv),
                ("json", json.dumps(records)),
                ("jsonl", "\n".join(map(json.dumps, records)) + "\n"),
            ):
                for cap in (case.cap, None):
                    label = f"{case.name}/async {fmt}/{cap}"
                    try:
                        report = await dpa.profile_bytes(
                            raw.encode(), format=fmt, max_rows=cap, **profile_options(case)
                        )
                        verify_report(label, report, case, cap is not None, wrong)
                    except Exception as exc:
                        wrong.append(f"{label}: {exc!r}")

    asyncio.run(verify())
    assert not wrong, "\n".join(wrong)


def test_unsettled_slash_order_cli(tmp_path, capsys):
    wrong: list[str] = []
    path = tmp_path / "source.csv"
    for case in CASES:
        path.write_text(case.csv, encoding="utf-8")
        for cap in (case.cap, None):
            for scope in SCOPES:
                label = f"{case.name}/CLI/{cap}/{scope}"
                args = [str(path), "--scope", scope, "--reference-date", case.reference, "--json"]
                args += (
                    ["--unique-key", "d,k"]
                    if case.rule == "key"
                    else ["--forbid-finding", case.rule]
                )
                if cap is not None:
                    args += ["--max-rows", str(cap)]
                try:
                    status = main(args)
                    document = json.loads(capsys.readouterr().out)
                    verdict = expected(case, cap is not None, scope)
                    if status != {"pass": 0, "fail": 1, "inconclusive": 2}[verdict]:
                        wrong.append(f"{label}: expected {verdict}, got exit {status}")
                    (check,) = document["checks"]
                    verify_check(
                        label, document["verdict"], check, case, cap is not None, scope, wrong
                    )
                except (Exception, SystemExit) as exc:
                    wrong.append(f"{label}: {exc!r}")
    assert not wrong, "\n".join(wrong)
