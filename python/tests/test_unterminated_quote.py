"""A CSV quote that is never closed must not read as a clean file (#782).

The CSV parsers accept end of input inside a quoted field as the end of that
field, so an unclosed quote swallows every following row into one value.
``report.unterminated_quote`` is the sign of it on the paths that recover, and
the Rust twin is ``tests/it/unterminated_quote.rs``:

Files and bytes record the flag by default and reject the input in strict mode.

``None`` means the check did not run: non-CSV input, or a scan that stopped
before the end of its source, where that quote sits.
"""

from __future__ import annotations

from pathlib import Path

import dataprof as dp
import pytest

UNCLOSED = b'id,text\n1,"never closed\n2,x\n3,y\n'
CLOSED_ACROSS_LINES = b'id,text\n1,"line one\nline two"\n2,x\n'


def _write(tmp_path: Path, data: bytes, name: str = "data.csv") -> Path:
    target = tmp_path / name
    target.write_bytes(data)
    return target


def test_an_unclosed_quote_is_reported(tmp_path):
    report = dp.profile_file(_write(tmp_path, UNCLOSED))
    assert report.rows == 1
    assert report.unterminated_quote is True
    assert [f.code for f in report.findings()].count("unterminated_quote") == 1


def test_a_closed_quote_across_lines_is_clean(tmp_path):
    report = dp.profile_file(_write(tmp_path, CLOSED_ACROSS_LINES))
    assert report.rows == 2
    assert report.unterminated_quote is False
    assert "unterminated_quote" not in [f.code for f in report.findings()]


def test_strict_parsing_refuses(tmp_path):
    with pytest.raises(ValueError, match="ends inside a quoted field"):
        dp.profile_file(_write(tmp_path, UNCLOSED), csv_flexible=False)


def test_a_scan_stopped_before_the_end_does_not_answer(tmp_path):
    path = _write(tmp_path, b'id,text\n1,a\n2,b\n3,"open\n4,x\n')
    report = dp.profile_file(path, stop_condition=dp.StopCondition.max_rows(1))
    assert not report.source_exhausted
    assert report.unterminated_quote is None


def test_json_input_is_not_checked(tmp_path):
    path = _write(tmp_path, b'{"text": "a \\"quoted\\" value"}\n', "data.jsonl")
    assert dp.profile_file(path).unterminated_quote is None


def test_bytes_flag_unclosed_quotes_and_refuse_in_strict_mode():
    assert dp.profile(UNCLOSED, format="csv").unterminated_quote is True
    with pytest.raises(ValueError, match="never closed"):
        dp.profile(UNCLOSED, format="csv", csv_flexible=False)
    assert dp.profile(CLOSED_ACROSS_LINES, format="csv").rows == 2


def test_a_saved_report_keeps_the_flag_and_the_finding(tmp_path):
    report = dp.profile_file(_write(tmp_path, UNCLOSED))
    document = report.to_dict()
    assert document["execution"]["unterminated_quote"] is True
    loaded = dp.ProfileReport.from_dict(document)
    assert loaded.unterminated_quote is True
    assert "unterminated_quote" in [f.code for f in loaded.findings()]
    assert loaded.to_dict()["execution"]["unterminated_quote"] is True

    # An unchecked report omits the field and reads back as unchecked.
    json_path = _write(tmp_path, b'{"a": 1}\n', "data.jsonl")
    document = dp.profile_file(json_path).to_dict()
    assert "unterminated_quote" not in document["execution"]
    assert dp.ProfileReport.from_dict(document).unterminated_quote is None
