"""``csv_skip_lines`` reads a CSV from past the lines written above its header.

An hourly export starting with ``# exported <timestamp>`` profiled as one text
column with another name every hour, and only row counts could be checked
(#1510). ``tests/it/csv_skip_lines.rs`` is the Rust twin.
"""

from __future__ import annotations

import codecs
import json
import subprocess
import sys
from io import BytesIO
from itertools import product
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


MARKS = (
    ("utf-16le", codecs.BOM_UTF16_LE, 0),
    ("utf-16be", codecs.BOM_UTF16_BE, 0),
    ("utf-32le", codecs.BOM_UTF32_LE, 0),
    ("utf-32be", codecs.BOM_UTF32_BE, 2),
)


def test_marked_csv_is_refused_before_skipping(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The Python API and check command agree on the source's encoding (#1712)."""
    path = tmp_path / "marked.csv"
    wrong = []
    for (encoding, mark, offset), end in product(MARKS, ("\n", "\r\n", "\r")):
        text = end.join(("# export", "# date", "id,amount", "1,100", "2,200", ""))
        data = mark + text.encode(encoding)
        path.write_bytes(data)
        expected = f"looks like {encoding}; first invalid UTF-8 byte at offset {offset}"
        for threads, skip in product((1, 3), (None, 1, 2, 20)):
            case = f"{encoding} {end!r}, threads {threads}, skip {skip}"
            sources = (("file", path), ("bytes", data), ("BytesIO", BytesIO(data)))
            for (route, source), metrics in product(sources, (None, ["schema"])):
                try:
                    dp.profile(
                        source, format="csv", threads=threads, csv_skip_lines=skip, metrics=metrics
                    )
                except Exception as exc:
                    if type(exc) is not ValueError or expected not in str(exc):
                        wrong.append(f"{case}, {route}, {metrics}: {exc!r}")
                else:
                    wrong.append(f"{case}, {route}, {metrics}: returned a report")

            args = [str(path), "--json", "--min-rows", "1", "--threads", str(threads)]
            if skip is not None:
                args.extend(("--csv-skip-lines", str(skip)))
            code = main(args)
            output = capsys.readouterr().out
            error = json.loads(output).get("error", {})
            if (
                code != 3
                or error.get("kind") != "input"
                or expected not in error.get("message", "")
            ):
                wrong.append(f"{case}, check: exit {code}, {output}")

    assert not wrong, "\n".join(wrong)


def test_module_entrypoint_refuses_utf16_with_skipped_lines(tmp_path: Path) -> None:
    path = tmp_path / "marked.csv"
    path.write_bytes(codecs.BOM_UTF16_LE + "# export\r\nid,amount\r\n1,100\r\n".encode("utf-16le"))
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "dataprof.check",
            str(path),
            "--json",
            "--min-rows",
            "1",
            "--csv-skip-lines",
            "1",
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
        check=False,
    )
    assert result.returncode == 3, (result.stdout, result.stderr)
    error = json.loads(result.stdout)["error"]
    assert error["kind"] == "input"
    assert "looks like utf-16le; first invalid UTF-8 byte at offset 0" in error["message"]


def test_skipped_preamble_and_csv_encoding_keep_their_meaning(tmp_path: Path) -> None:
    path = tmp_path / "export.csv"
    cases = (
        ("UTF-8 BOM", codecs.BOM_UTF8 + b"# title\r\nid,amount\r\n1,100\r\n", None, "id"),
        ("Latin-1 preamble", b"caf\xe9\nid,amount\n1,100\n", None, "id"),
        ("declared Latin-1", b"\xff\xfe title\rcaf\xe9,amount\r1,100\r", "latin-1", "café"),
        ("UTF-8 with NUL", b"\0 title\r\ni\0d,amount\r\n1,100\r\n", "utf-8", "i\0d"),
    )
    wrong = []
    for case, data, encoding, name in cases:
        path.write_bytes(data)
        for source in (path, data, BytesIO(data)):
            try:
                report = dp.profile(source, format="csv", csv_skip_lines=1, encoding=encoding)
            except Exception as exc:
                wrong.append(f"{case}, {type(source).__name__}: {exc!r}")
                continue
            if list(report) != [name, "amount"] or report.rows != 1:
                wrong.append(f"{case}, {type(source).__name__}: {list(report)}, {report.rows} rows")
    assert not wrong, "\n".join(wrong)
