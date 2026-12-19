"""Binary files bound for a text reader fail with what they are (#893).

A gzip file named ``data.csv.gz``, or a Parquet file without a ``.parquet``
extension, used to reach the CSV engines and fail with advice about delimiters
and column counts. Every file route now checks the signature bytes first and
raises ``ValueError`` naming the format and the way forward.

``tests/it/binary_input.rs`` is the Rust twin.
"""

from __future__ import annotations

import bz2
import gzip
import io
import lzma
import os
import re
import shutil
import subprocess
import sys
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

try:
    import dataprof as dp
except ImportError:
    pytest.skip(
        "dataprof native extension not built. Run: maturin develop",
        allow_module_level=True,
    )

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

CSV_TEXT = b"id,city\n1,Rome\n2,\n3,Milan\n"


def _zstd(payload: bytes) -> bytes:
    """Real zstd where the standard library has it (3.14+), else its signature."""
    try:
        from compression import zstd  # ty: ignore[import-not-found]
    except ImportError:
        return b"\x28\xb5\x2f\xfd" + b"\x00\xff\x8b\x02"
    return zstd.compress(payload)


def _zip(payload: bytes) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("data.csv", payload)
    return buffer.getvalue()


def _parquet() -> bytes:
    table = pa.table({"id": [1, 2, 3], "city": ["Rome", None, "Milan"]})
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    return buffer.getvalue()


def _binary_files(tmp_path: Path) -> list[tuple[Path, str]]:
    gz, zst, zp, parquet = gzip.compress(CSV_TEXT), _zstd(CSV_TEXT), _zip(CSV_TEXT), _parquet()
    files = [
        ("data.csv.gz", gz, "gzip-compressed"),
        ("gzip.csv", gz, "gzip-compressed"),
        ("gzip.jsonl", gz, "gzip-compressed"),
        ("data.csv.zst", zst, "zstd-compressed"),
        ("data.zip", zp, "a zip archive"),
        ("zip.csv", zp, "a zip archive"),
        ("parquet.csv", parquet, "a Parquet file"),
        ("parquet_no_extension", parquet, "a Parquet file"),
    ]
    written = []
    for name, payload, detected in files:
        path = tmp_path / name
        path.write_bytes(payload)
        written.append((path, detected))
    return written


ROUTES: list[tuple[str, Callable[[Path], Any]]] = [
    ("profile", lambda p: dp.profile(p)),
    ("profile columnar", lambda p: dp.profile(p)),
    ("profile_file", lambda p: dp.profile_file(p)),
]


def test_binary_files_fail_with_what_they_are_on_every_file_route(tmp_path: Path) -> None:
    wrong = []
    for path, detected in _binary_files(tmp_path):
        for route, run in ROUTES:
            try:
                run(path)
            except ValueError as err:
                message = str(err)
                if detected not in message:
                    wrong.append(f"{route} / {path.name}: does not say {detected!r}: {message}")
                elif "column count" in message or "delimiter" in message.lower():
                    wrong.append(f"{route} / {path.name}: parsing advice: {message}")
            except Exception as err:  # noqa: BLE001 - the type is what is checked
                wrong.append(f"{route} / {path.name}: {type(err).__name__}: {err}")
            else:
                wrong.append(f"{route} / {path.name}: profiled a binary file as text")
    assert not wrong, "\n".join(wrong)


def test_a_misnamed_parquet_file_profiles_once_the_format_is_selected(tmp_path: Path) -> None:
    path = tmp_path / "export.csv"
    path.write_bytes(_parquet())

    with pytest.raises(ValueError, match=r'format="parquet"'):
        dp.profile(path)

    report = dp.profile(path, format="parquet")
    assert report.rows == 3


_OVERRIDDEN_PARQUET = (
    "The format was overridden and set to JSON. Select Parquet "
    "(`--format parquet` on the command line, `.format(FileFormat::Parquet)` in Rust, "
    '`format="parquet"` in Python), or leave the format out to use the `.parquet` extension.'
)


def test_an_explicit_text_format_on_a_parquet_path_names_the_override(tmp_path: Path) -> None:
    """An explicit text format on a path that already ends in ``.parquet`` overrode it.

    The hint names the command line, Rust, and Python, and does not tell the
    caller to add the extension the file already has (#1356).
    """
    path = tmp_path / "data.parquet"
    path.write_bytes(_parquet())
    with pytest.raises(ValueError) as excinfo:
        dp.profile(path, format="json")
    message = str(excinfo.value)
    assert _OVERRIDDEN_PARQUET in message
    assert "give it a `.parquet` extension" not in message

    upper = tmp_path / "DATA.PARQUET"
    upper.write_bytes(_parquet())
    with pytest.raises(ValueError, match=r"set to CSV") as upper_error:
        dp.profile(upper, format="csv")
    assert "give it a `.parquet` extension" not in str(upper_error.value)

    other = tmp_path / "export.csv"
    other.write_bytes(_parquet())
    with pytest.raises(ValueError) as other_error:
        dp.profile(other, format="json")
    other_message = str(other_error.value)
    assert "The format was set to JSON." in other_message
    assert "give it a `.parquet` extension" in other_message
    assert "--format parquet" in other_message
    assert ".format(FileFormat::Parquet)" in other_message
    assert 'format="parquet"' in other_message


def test_check_names_the_format_override_for_a_parquet_path(tmp_path: Path) -> None:
    path = tmp_path / "data.parquet"
    path.write_bytes(_parquet())
    # A gate requirement is what lets the command reach the read. With none,
    # it stops on the empty policy before it opens the file.
    result = subprocess.run(
        [sys.executable, "-m", "dataprof.check", str(path), "--format", "json", "--min-rows", "1"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 3, result.stderr
    assert result.stdout == ""
    assert _OVERRIDDEN_PARQUET in result.stderr
    assert "give it a `.parquet` extension" not in result.stderr
    assert "Traceback" not in result.stderr


def test_arrow_ipc_suggestions_run_as_pasted(tmp_path: Path) -> None:
    """Each pyarrow call in the Arrow IPC refusal runs in a fresh interpreter.

    The path has a backslash and an apostrophe, which a single-quoted Python
    literal could not carry, and a decomposed ``café``, whose combining accent
    Rust's ``{:?}`` escaped as ``\\u{301}``, which Python rejects. A fresh
    interpreter has only imported what the snippet imports.
    """
    pytest.importorskip("pyarrow.feather")
    pytest.importorskip("pyarrow.dataset")
    # On Windows the directory part already carries the backslashes.
    name = "O'Brien cafe" + chr(0x301) + ".csv"
    path = tmp_path / (name if os.name == "nt" else "O'Brien\\" + name)
    assert "\\" in str(path)
    table = pa.table({"id": [1, 2, 3]})
    with pa.ipc.new_file(path, table.schema) as writer:
        writer.write_table(table)

    with pytest.raises(ValueError, match="an Arrow IPC file") as excinfo:
        dp.profile(path)
    snippets = re.findall(r"`(import pyarrow[^`]*)`", str(excinfo.value))
    assert len(snippets) == 2, excinfo.value

    for snippet in snippets:
        result = subprocess.run(
            [sys.executable, "-c", snippet],
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, f"{snippet}\n{result.stderr}"


def test_text_that_starts_like_a_signature_is_not_refused(tmp_path: Path) -> None:
    wrong = []
    for name, payload in [
        ("par1.csv", b"PAR1,PAR2\n1,2\n3,4\n"),
        # The ORC, Avro and bzip2 markers in text (#891).
        ("orc.csv", b"ORC,x\n1,2\n3,ORC\n"),
        ("obj.csv", b"Obj,x\n1,2\n3,4\n"),
        ("bzh.csv", b"BZh9,x\n1,2\n3,4\n"),
    ]:
        path = tmp_path / name
        path.write_bytes(payload)
        report = dp.profile(path)
        if report.rows != 2:
            wrong.append(f"{name}: {report.rows} rows")
    assert not wrong, wrong


def _orc() -> bytes:
    orc = pytest.importorskip("pyarrow.orc")
    buffer = io.BytesIO()
    orc.write_table(pa.table({"id": [1, 2, 3], "city": ["Rome", None, "Milan"]}), buffer)
    return buffer.getvalue()


def _avro() -> bytes:
    pl = pytest.importorskip("polars")
    buffer = io.BytesIO()
    pl.DataFrame({"id": [1, 2, 3], "city": ["Rome", None, "Milan"]}).write_avro(buffer)
    return buffer.getvalue()


_OLE2 = bytes.fromhex("d0cf11e0a1b11ae1") + bytes(504)


def test_more_binary_formats_fail_with_what_they_are_even_with_an_encoding(
    tmp_path: Path,
) -> None:
    """bzip2, xz, ORC, Avro and legacy Excel files are named, not decoded (#891).

    They used to reach the CSV reader, which called them windows-1252 or
    latin-1 text and suggested that encoding; with it, the file profiled as
    garbage and a gate judged that report.
    """
    files = [
        ("data.csv.bz2", bz2.compress(CSV_TEXT), "bzip2-compressed"),
        ("bzip2.csv", bz2.compress(CSV_TEXT), "bzip2-compressed"),
        ("empty_bzip2.csv", bz2.compress(b""), "bzip2-compressed"),
        ("xz.csv", lzma.compress(CSV_TEXT), "xz-compressed"),
        ("orc.csv", _orc(), "an ORC file"),
        ("orc_no_extension", _orc(), "an ORC file"),
        ("avro.jsonl", _avro(), "an Avro container file"),
        ("sheet.csv", _OLE2, "a legacy Office file"),
    ]
    wrong = []
    for name, payload, detected in files:
        path = tmp_path / name
        path.write_bytes(payload)
        for label, run in [
            ("profile", lambda p: dp.profile(p)),
            ("profile windows-1252", lambda p: dp.profile(p, encoding="windows-1252")),
        ]:
            try:
                run(path)
            except ValueError as err:
                # The encoding option is refused outright for a name that is
                # not CSV; on a CSV name the file must be named for what it is.
                named = label == "profile" or name.endswith(".csv")
                if named and detected not in str(err):
                    wrong.append(f"{label} / {name}: does not say {detected!r}: {err}")
            else:
                wrong.append(f"{label} / {name}: profiled a binary file as text")
    assert not wrong, "\n".join(wrong)


def test_orc_and_avro_suggestions_profile_the_file_as_pasted(tmp_path: Path) -> None:
    """The reader call in each refusal, run in a fresh interpreter, gives a
    table or frame that dataprof profiles with every row."""
    wrong = []
    for name, payload, detected in [
        ("orc.csv", _orc(), "an ORC file"),
        ("avro.csv", _avro(), "an Avro container file"),
    ]:
        path = tmp_path / name
        path.write_bytes(payload)
        with pytest.raises(ValueError, match=detected) as excinfo:
            dp.profile(path)
        snippets = re.findall(r"`(import [^`]*)`", str(excinfo.value))
        if len(snippets) != 1:
            wrong.append(f"{name}: snippets {snippets}: {excinfo.value}")
            continue
        module, call = snippets[0].removeprefix("import ").split("; ", 1)
        script = f"import {module}, dataprof\nprint(dataprof.profile({call}).rows)"
        result = subprocess.run(
            [sys.executable, "-c", script], capture_output=True, text=True, check=False
        )
        if result.returncode != 0 or result.stdout.strip() != "3":
            wrong.append(f"{name}: {snippets[0]}: {result.stdout}{result.stderr}")
    assert not wrong, "\n".join(wrong)


@pytest.mark.parametrize(
    ("compress", "tool"), [(bz2.compress, "bunzip2"), (lzma.compress, "xz")], ids=["bzip2", "xz"]
)
def test_decompress_suggestions_run_as_pasted(
    tmp_path: Path, compress: Callable[[bytes], bytes], tool: str
) -> None:
    """The command in a bzip2 or xz refusal decompresses the file beside it."""
    if os.name != "nt" and shutil.which(tool) is None:
        pytest.skip(f"{tool} is not installed")
    suffix = ".bz2" if tool == "bunzip2" else ".xz"
    path = tmp_path / f"data.csv{suffix}"
    path.write_bytes(compress(CSV_TEXT))
    with pytest.raises(ValueError) as excinfo:
        dp.profile(path)
    commands = re.findall(r"\(e\.g\. `([^`]*)`\)", str(excinfo.value))
    assert len(commands) == 1, excinfo.value
    command = commands[0]
    if os.name == "nt":
        # The hint says `python`; run the interpreter of this test instead.
        command = f'"{sys.executable}"' + command.removeprefix("python")
    result = subprocess.run(command, shell=True, capture_output=True, text=True, check=False)
    assert result.returncode == 0, f"{command}\n{result.stderr}"
    assert path.exists()
    assert dp.profile(tmp_path / "data.csv").rows == 3
