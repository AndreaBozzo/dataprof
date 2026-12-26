"""File-oriented routes report a directory consistently."""

import json
from pathlib import Path

import dataprof as dp
import pytest
from dataprof.check import __main__ as entrypoint


def test_sync_file_routes_report_directory(tmp_path: Path):
    wrong = []
    for name in ("parts", "parts.csv", "parts.parquet", "permission denied.csv"):
        path = tmp_path / name
        path.mkdir()
        for route, profile in (
            ("profile", dp.profile),
            ("profile_file", dp.profile_file),
            ("Profiler.profile", dp.Profiler().profile),
        ):
            try:
                profile(path)
            except Exception as error:
                if not isinstance(error, ValueError) or f"{path}: no .parquet parts" not in str(
                    error
                ):
                    wrong.append(f"{route} ({name}): {type(error).__name__}: {error}")
            else:
                wrong.append(f"{route} ({name}): succeeded unexpectedly")
    assert not wrong, "\n".join(wrong)


def test_check_single_source_reports_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    # Simulate the source being replaced with a directory after dispatch.
    monkeypatch.setattr(entrypoint, "_is_directory", lambda path: False)
    code = entrypoint.main([str(tmp_path), "--json", "--min-rows", "1"])
    output = capsys.readouterr()
    assert code == 3
    error = json.loads(output.out)["error"]
    assert error["path"] == str(tmp_path)
    assert f"{tmp_path}: no .parquet parts" in error["message"]
