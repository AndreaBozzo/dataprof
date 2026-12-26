"""``csv_skip_lines`` reads a CSV from past the lines written above its header.

An hourly export starting with ``# exported <timestamp>`` profiled as one text
column with another name every hour, and only row counts could be checked
(#1510). ``tests/it/csv_skip_lines.rs`` is the Rust twin.
"""

from __future__ import annotations

import json
from io import BytesIO
from pathlib import Path

import dataprof as dp
import pytest
from dataprof.check.__main__ import main

BODY = "id,amount,created_at\n1,10.5,2026-12-01\n2,7.25,2026-12-02\n3,3.0,2026-12-03\n"
EXPORT = "# exported 2026-12-05T10:00:00Z, License: x\n" + BODY


@pytest.fixture
def export(tmp_path: Path) -> Path:
    path = tmp_path / "export.csv"
    path.write_bytes(EXPORT.encode())
    return path


def test_every_entry_point_reads_the_real_columns(export: Path) -> None:
    data = EXPORT.encode()
    reports = {
        "profile path": dp.profile(export, csv_skip_lines=1),
        "profile_file": dp.profile_file(export, csv_skip_lines=1),
        "bytes": dp.profile(data, format="csv", csv_skip_lines=1),
        "BytesIO": dp.profile(BytesIO(data), format="csv", csv_skip_lines=1),
        "builder": dp.Profiler().csv_skip_lines(1).profile(export),
    }
    wrong = []
    for route, report in reports.items():
        if list(report) != ["id", "amount", "created_at"] or report.rows != 3:
            wrong.append(f"{route}: {list(report)}, {report.rows} rows")
        if (report.csv_metadata or {}).get("skip_lines") != 1:
            wrong.append(f"{route}: {report.csv_metadata}")
        if report.check(unique_columns=["id"]).verdict != "pass":
            wrong.append(f"{route}: the key cannot be checked")
    assert not wrong, "\n".join(wrong)


def test_both_saved_forms_keep_the_number(export: Path, tmp_path: Path) -> None:
    report = dp.profile(export, csv_skip_lines=1)
    saved = tmp_path / "report.json"
    report.save(saved)
    loaded = dp.ProfileReport.load(saved).csv_metadata
    assert loaded is not None and loaded["skip_lines"] == 1
    assert report.to_dict()["csv_metadata"]["skip_lines"] == 1
    assert "skip_lines" not in (dp.profile(export).csv_metadata or {})


@pytest.mark.parametrize("value", [-1, 1.5, "1"])
def test_an_invalid_number_names_the_option(export: Path, value: object) -> None:
    with pytest.raises((TypeError, ValueError), match="csv_skip_lines"):
        dp.profile(export, csv_skip_lines=value)  # ty: ignore[invalid-argument-type]


def test_input_that_is_not_csv_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "rows.jsonl"
    path.write_text('{"a": 1}\n')
    for source in (path, {"a": [1]}, [{"a": 1}]):
        with pytest.raises(ValueError, match="csv_skip_lines"):
            dp.profile(source, csv_skip_lines=1)


def test_the_command_checks_a_changing_preamble_against_a_baseline(
    export: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    baseline = tmp_path / "baseline.json"
    flags = ["--csv-skip-lines", "1", "--json"]
    assert main([str(export), *flags, "--unique-column", "id", "--report", str(baseline)]) == 0
    export.write_bytes(EXPORT.replace("T10", "T11").encode() + b"4,1.0,2026-12-04\n")
    capsys.readouterr()
    assert main([str(export), *flags, "--baseline", str(baseline)]) == 0
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"
    # Without the option the header is another one on every export.
    assert main([str(export), "--json", "--baseline", str(baseline)]) == 1
