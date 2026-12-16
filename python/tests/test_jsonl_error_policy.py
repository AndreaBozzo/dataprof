"""JSONL malformed-record policy parity across file and bytes inputs (#382).

The same malformed input must behave identically regardless of transport:
default (skip) yields a partial profile with ``execution.error_count`` set;
``jsonl_on_error="strict"`` raises a ValueError carrying line context, never a
raw ``json.JSONDecodeError`` and never the record contents.

Run after building the extension:
    maturin develop
    pytest python/tests/test_jsonl_error_policy.py -v
"""

from __future__ import annotations

import json
from pathlib import Path

import dataprof
import pytest

# Malformed record in the middle position.
MIXED = b'{"id":1,"x":10}\nnot-json\n{"id":2,"x":20}\n'
ALL_BAD = b"not-json\nalso-bad\n"
TRUNCATED = b'{"id":1}\n{"id":2'


def _write(tmp_path: Path, data: bytes) -> str:
    """Write ``data`` to a JSONL file under pytest's per-test ``tmp_path``.

    Using the fixture directory means pytest cleans the files up automatically.
    """
    target = tmp_path / "data.jsonl"
    target.write_bytes(data)
    return str(target)


# --- Tolerant (default) parity ---------------------------------------------


def test_file_tolerant_reports_partial_and_error_count(tmp_path):
    path = _write(tmp_path, MIXED)
    report = dataprof.profile(path, format="jsonl")
    assert report.rows == 2
    assert report.error_count == 1


def test_bytes_tolerant_reports_partial_and_error_count():
    report = dataprof.profile(MIXED, format="jsonl")
    assert report.rows == 2
    assert report.error_count == 1


@pytest.mark.parametrize("constant", [b"NaN", b"Infinity", b"-Infinity"])
def test_bytes_tolerant_counts_non_standard_numeric_constants(constant):
    data = b'{"id":1}\n{"id":' + constant + b"}\n"
    report = dataprof.profile(data, format="jsonl")
    assert report.rows == 1
    assert report.error_count == 1


@pytest.mark.parametrize(
    ("constant", "reason"),
    [
        (b"NaN", "column 7: expected value"),
        (b"Infinity", "column 7: expected value"),
        (b"-Infinity", "column 8: invalid number"),
    ],
)
def test_bytes_strict_rejects_non_standard_numeric_constants(constant, reason):
    data = b'{"id":1}\n{"id":' + constant + b"}\n"
    with pytest.raises(ValueError, match=f"line 2, {reason}"):
        dataprof.profile(data, format="jsonl", jsonl_on_error="strict")


# --- Strict parity ----------------------------------------------------------


@pytest.mark.parametrize(
    "data",
    [
        b'not-json\n{"id":1}\n{"id":2}\n',  # first
        b'{"id":1}\nnot-json\n{"id":2}\n',  # middle
        b'{"id":1}\n{"id":2}\nnot-json\n',  # last
    ],
)
def test_file_strict_raises_valueerror(tmp_path, data):
    path = _write(tmp_path, data)
    with pytest.raises(ValueError) as excinfo:
        dataprof.profile(path, format="jsonl", jsonl_on_error="strict")
    # A dataprof error category, not a raw decoder exception.
    assert not isinstance(excinfo.value, json.JSONDecodeError)


def test_bytes_strict_raises_valueerror_with_line_and_no_record():
    with pytest.raises(ValueError) as excinfo:
        dataprof.profile(MIXED, format="jsonl", jsonl_on_error="strict")
    message = str(excinfo.value)
    assert not isinstance(excinfo.value, json.JSONDecodeError)
    assert "line 2" in message
    # The offending record text must never be echoed back.
    assert "not-json" not in message


# --- Edge cases -------------------------------------------------------------


def test_all_malformed_file_and_bytes_fail(tmp_path):
    path = _write(tmp_path, ALL_BAD)
    with pytest.raises(ValueError):
        dataprof.profile(path, format="jsonl")
    with pytest.raises(ValueError):
        dataprof.profile(ALL_BAD, format="jsonl")


def test_blank_lines_are_not_counted():
    data = b'{"id":1}\n\n   \n{"id":2}\n'
    report = dataprof.profile(data, format="jsonl")
    assert report.rows == 2
    assert report.error_count == 0


def test_truncated_final_record_tolerant_parity(tmp_path):
    path = _write(tmp_path, TRUNCATED)
    for source in (path, TRUNCATED):
        report = dataprof.profile(source, format="jsonl")
        assert report.rows == 1
        assert report.error_count == 1


def test_truncated_final_record_strict_parity(tmp_path):
    path = _write(tmp_path, TRUNCATED)
    for source in (path, TRUNCATED):
        with pytest.raises(ValueError):
            dataprof.profile(source, format="jsonl", jsonl_on_error="strict")


def test_invalid_policy_value_rejected():
    with pytest.raises(ValueError):
        dataprof.profile(MIXED, format="jsonl", jsonl_on_error="lenient")


def test_clean_input_has_zero_error_count():
    data = b'{"id":1}\n{"id":2}\n{"id":3}\n'
    report = dataprof.profile(data, format="jsonl")
    assert report.rows == 3
    assert report.error_count == 0
