"""File-oriented routes report a directory consistently."""

import asyncio
import json
from pathlib import Path

import dataprof as dp
import pytest
from dataprof import asyncio as async_dp, interop
from dataprof.check import __main__ as entrypoint


def directory_message(path: Path) -> str:
    return (
        f"I/O error: {path} is a directory\n"
        "A directory cannot be profiled as one source yet. Profile one part file or run "
        "`python -m dataprof.check DIR` to check each supported file separately."
    )


def test_sync_file_routes_report_directory(tmp_path: Path):
    wrong = []
    for name in ("parts", "parts.csv", "parts.parquet", "permission denied.csv"):
        path = tmp_path / name
        path.mkdir()
        for route, profile in (
            ("profile", dp.profile),
            ("profile_file", dp.profile_file),
            ("Profiler.profile", dp.Profiler().profile),
            ("interop.analyze_file", interop.analyze_file),
            ("infer_schema", dp.infer_schema),
            ("quick_row_count", dp.quick_row_count),
            ("analyze_structure", dp.analyze_structure),
        ):
            try:
                profile(path)
            except Exception as error:
                if type(error) is not OSError or str(error) != directory_message(path):
                    wrong.append(f"{route} ({name}): {type(error).__name__}: {error}")
            else:
                wrong.append(f"{route} ({name}): succeeded unexpectedly")
    assert not wrong, "\n".join(wrong)


@pytest.mark.skipif(not dp.capabilities().async_streaming, reason="async support not compiled")
def test_async_file_route_reports_directory(tmp_path: Path):
    wrong = []
    for name in ("parts", "parts.csv", "parts.parquet"):
        path = tmp_path / name
        path.mkdir()
        try:
            asyncio.run(async_dp.profile_file(path))
        except Exception as error:
            if type(error) is not OSError or str(error) != directory_message(path):
                wrong.append(f"asyncio.profile_file ({name}): {type(error).__name__}: {error}")
        else:
            wrong.append(f"asyncio.profile_file ({name}): succeeded unexpectedly")
    assert not wrong, "\n".join(wrong)


def test_check_single_source_reports_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    # Simulate the source being replaced with a directory after dispatch.
    monkeypatch.setattr(entrypoint, "_is_directory", lambda path: False)
    code = entrypoint.main([str(tmp_path), "--json", "--min-rows", "1"])
    output = capsys.readouterr()
    assert (code, json.loads(output.out)) == (
        3,
        {"error": {"kind": "input", "message": directory_message(tmp_path), "path": str(tmp_path)}},
    )
