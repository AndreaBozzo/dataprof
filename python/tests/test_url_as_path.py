"""A URL given where a local path belongs is refused without repeating it."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

URL = "https://MARKUSER:MARKPASS@example.invalid/data.csv?sig=MARKQUERY"


def _async_profile_file(url: str) -> Any:
    return asyncio.run(dp.asyncio.profile_file(url))


@pytest.mark.parametrize(
    "call",
    [dp.profile, dp.profile_file, dp.infer_schema, dp.quick_row_count, _async_profile_file],
    ids=lambda call: call.__name__,
)
def test_a_url_is_refused_with_the_function_that_reads_it(call: Callable[[str], Any]) -> None:
    with pytest.raises(FileNotFoundError, match=r"dataprof\.asyncio\.profile_url") as caught:
        call(URL)
    assert "MARK" not in repr(caught.value)


def test_a_url_held_by_a_path_object_is_refused_too() -> None:
    with pytest.raises(FileNotFoundError, match=r"dataprof\.asyncio\.profile_url") as caught:
        dp.profile(Path(URL))
    assert "MARK" not in repr(caught.value)


def test_another_scheme_is_refused_too() -> None:
    with pytest.raises(FileNotFoundError, match=r"got a URL \(s3\)") as caught:
        dp.profile("s3://MARKBUCKET/data.parquet")
    assert "MARK" not in repr(caught.value)


@pytest.mark.parametrize("sources", [[URL], [URL, "other.csv"]], ids=["one", "several"])
@pytest.mark.parametrize("flags", [[], ["--json"]], ids=["text", "json"])
def test_the_check_entrypoint_does_not_repeat_a_url(sources: list[str], flags: list[str]) -> None:
    command = [sys.executable, "-m", "dataprof.check", *sources, "--min-rows", "1", *flags]
    run = subprocess.run(command, capture_output=True, text=True, check=False)
    assert run.returncode == 3
    assert "profile_url" in run.stdout + run.stderr
    assert "MARK" not in run.stdout + run.stderr
    if flags:
        assert json.loads(run.stdout)["error"]["kind"] == "argument"
