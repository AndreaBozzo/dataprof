"""A file under an extension no reader claims is refused, not read as CSV (#511).

``tests/it/unknown_extension.rs`` is the Rust twin.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

try:
    import dataprof as dp
except ImportError:
    pytest.skip(
        "dataprof native extension not built. Run: maturin develop",
        allow_module_level=True,
    )

CSV_TEXT = b"id,city\n1,Rome\n2,Milan\n"


@pytest.mark.parametrize("route", [dp.profile, dp.profile_file])
def test_an_unknown_extension_is_refused_with_the_override(tmp_path: Path, route) -> None:
    path = tmp_path / "export.dat"
    path.write_bytes(CSV_TEXT)
    with pytest.raises(ValueError, match=r"Unsupported file format: dat") as caught:
        route(path)
    assert "format=" in str(caught.value)


def test_the_format_override_reads_an_unknown_extension(tmp_path: Path) -> None:
    path = tmp_path / "export.dat"
    path.write_bytes(CSV_TEXT)
    assert dp.profile(path, format="csv").rows == 2


def test_check_refuses_an_unknown_extension(tmp_path: Path) -> None:
    path = tmp_path / "export.dat"
    path.write_bytes(CSV_TEXT)
    result = subprocess.run(
        [sys.executable, "-m", "dataprof.check", str(path), "--min-rows", "1"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 3, result.stderr
    assert "Unsupported file format: dat" in result.stderr
    assert "Traceback" not in result.stderr
