"""Structural JSON-array errors must never produce a clean profile.

Both routes retain a valid prefix under skip and reject the fault under strict.
"""

from __future__ import annotations

from pathlib import Path

import dataprof
import pytest

INVALID_WITH_VALID_PREFIX = [
    (b'[{"id":1}', "missing closing bracket"),
    (b'[{"id":1},', "comma followed by EOF"),
    (b'[{"id":1} {"id":2}]', "missing comma"),
    (b'[{"id":1},,{"id":2}]', "doubled comma"),
    (b'[{"id":1},]', "trailing comma"),
    (b'[{"id":1}] trailing', "trailing content"),
    (b'[{"id":1}][{"id":2}]', "second top-level value"),
]


def _write(tmp_path: Path, data: bytes) -> Path:
    target = tmp_path / "data.json"
    target.write_bytes(data)
    return target


@pytest.mark.parametrize(("data", "case"), INVALID_WITH_VALID_PREFIX)
def test_file_tolerant_surfaces_invalid_container(tmp_path, data, case):
    report = dataprof.profile(_write(tmp_path, data), format="json")

    assert report.rows == 1, case
    assert report.error_count == 1, case


@pytest.mark.parametrize(("data", "case"), INVALID_WITH_VALID_PREFIX)
def test_file_strict_rejects_invalid_container(tmp_path, data, case):
    with pytest.raises(ValueError, match="malformed JSON array"):
        dataprof.profile(
            _write(tmp_path, data),
            format="json",
            jsonl_on_error="strict",
        )


@pytest.mark.parametrize(("data", "case"), INVALID_WITH_VALID_PREFIX)
def test_bytes_count_invalid_container(data, case):
    report = dataprof.profile(data, format="json")
    assert (report.rows, report.error_count) == (1, 1), case
    with pytest.raises(ValueError, match="malformed JSON array"):
        dataprof.profile(data, format="json", jsonl_on_error="strict")


@pytest.mark.parametrize("constant", [b"NaN", b"Infinity", b"-Infinity"])
def test_bytes_reject_non_standard_numeric_constants(constant):
    data = b'[{"id":1},{"id":' + constant + b"}]"
    report = dataprof.profile(data, format="json")
    assert (report.rows, report.error_count) == (1, 1)
    with pytest.raises(ValueError, match="malformed JSON"):
        dataprof.profile(data, format="json", jsonl_on_error="strict")


@pytest.mark.parametrize("source_kind", ["file", "bytes"])
def test_invalid_before_first_value_fails(tmp_path, source_kind):
    data = b'[,{"id":1}]'
    source = _write(tmp_path, data) if source_kind == "file" else data

    with pytest.raises(ValueError):
        dataprof.profile(source, format="json")


def test_file_max_rows_does_not_validate_unread_suffix(tmp_path):
    report = dataprof.profile(
        _write(tmp_path, b'[{"id":1},not-valid-json'),
        format="json",
        max_rows=1,
    )

    assert report.rows == 1
    assert report.error_count == 0
    assert not report.source_exhausted
