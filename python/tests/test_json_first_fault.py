"""An input whose every JSON record is refused names the first fault (#1536).

The default ``jsonl_on_error="skip"`` ended in "No valid JSON records found in
file" with no line and no cause. ``tests/it/json_first_fault.rs`` is the Rust
twin and holds the full table of faults.
"""

from __future__ import annotations

import io
from pathlib import Path

import dataprof
import pytest

BOUNDARY = "a JSONL record must be one complete JSON value on one line"

#: (label, input, what the error says about the first fault)
CASES = [
    (
        "two objects on one line",
        b'{"id":1}{"id":2}\n',
        f"malformed JSON record on line 1, column 9: trailing characters; {BOUNDARY}",
    ),
    (
        "syntax after blank lines",
        b'\n\r\n{"id":"s3cret" "x":2}\nnope\n',
        "malformed JSON record on line 3, column 16: expected `,` or `}`",
    ),
    (
        "not an object, after blank lines",
        b'\n\n"s3cret"\n',
        "non-object JSON record on line 3: expected an object with fields to profile, found string",
    ),
    (
        "integer outside the 64-bit range",
        b'\n{"id":18446744073709551616}\n',
        "JSON record on line 2 holds an integer outside the 64-bit range",
    ),
]


def _sources(tmp_path: Path, data: bytes) -> list:
    path = tmp_path / "broken.jsonl"
    path.write_bytes(data)
    return [str(path), data, io.BytesIO(data)]


@pytest.mark.parametrize(("label", "data", "fault"), CASES, ids=[case[0] for case in CASES])
@pytest.mark.parametrize("policy", ["skip", "strict"])
def test_the_error_names_the_line_and_the_cause(tmp_path, label, data, fault, policy):
    for source in _sources(tmp_path, data):
        with pytest.raises(ValueError) as excinfo:
            dataprof.profile(source, format="jsonl", jsonl_on_error=policy)
        message = str(excinfo.value)
        assert fault in message
        assert ("First fault: " + fault in message) == (policy == "skip")
        assert "s3cret" not in message


@pytest.mark.parametrize("policy", ["skip", "strict"])
def test_invalid_utf8_names_its_line(tmp_path, policy):
    for source in _sources(tmp_path, b'{"id":1}\n\n{"id":"\xff"}\n'):
        with pytest.raises(OSError, match="valid UTF-8 on line 3, column 8"):
            dataprof.profile(source, format="jsonl", jsonl_on_error=policy)


@pytest.mark.parametrize(
    "option",
    [
        {"columns": ["a"]},
        {"group_by": "a"},
        {"unique_keys": [["a"]]},
        {"value_counts": ["a"]},
        {"unchanged_ignore_columns": ["a"]},
        {"unique_count_exact_limits": {"a": 5}},
    ],
    ids=lambda option: next(iter(option)),
)
def test_an_option_that_names_a_column_does_not_hide_the_fault(tmp_path, option):
    for source in _sources(tmp_path, b'\n\n"s3cret"\n4\n'):
        with pytest.raises(ValueError, match="First fault: non-object JSON record on line 3"):
            dataprof.profile(source, format="jsonl", **option)
    with pytest.raises(
        ValueError, match="First fault: malformed JSON record: .* at line 1 column 3"
    ):
        dataprof.profile(b"[{x}]", format="json", **option)
    # With a row, a wrong name is still refused.
    with pytest.raises(ValueError, match="a"):
        dataprof.profile(b'{"b":1}\n', format="jsonl", **option)
