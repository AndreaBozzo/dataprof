"""Non-UTF-8 CSV input surfaces one clean encoding diagnostic (#426).

A latin-1 / windows-1252 CSV used to fail with stacked engine errors and
misleading advice. It should now raise a single ValueError that names the file,
guesses the encoding, and tells the caller to re-encode as UTF-8.

Run after building the extension:
    maturin develop --features python
    pytest python/tests/test_encoding.py -v
"""

from __future__ import annotations

import json
import sys

import dataprof
import pytest

# The re-encode command is written for the shell of the platform (#1164).
REENCODE_TOOL = "python -c" if sys.platform == "win32" else "iconv"


@pytest.mark.parametrize("engine", ["auto", "incremental", "columnar"])
def test_latin1_csv_raises_clean_value_error(tmp_path, engine):
    path = tmp_path / "latin1.csv"
    # "José" / "Málaga" encoded as latin-1 — invalid UTF-8.
    path.write_bytes("name,city\nJosé,Málaga\n".encode("latin-1"))

    try:
        dataprof.profile(str(path), engine=engine)
    except ValueError as exc:
        message = str(exc)
        assert "utf-8" in message.lower()
        # Actionable re-encode guidance, not the old stacked-engine noise.
        assert REENCODE_TOOL in message
        assert "All engines failed" not in message
        assert "check file permissions" not in message.lower()
    else:
        raise AssertionError("non-UTF-8 CSV must raise, not profile silently")


@pytest.mark.parametrize("engine", ["auto", "incremental", "columnar"])
@pytest.mark.parametrize("data", [b"v\n\xcd\n\x9c\n", b"a,b\n\xcd,\x9c\n"], ids=["rows", "fields"])
def test_utf8_split_across_fields_is_refused_by_every_engine(tmp_path, engine, data):
    """Bytes invalid alone but valid joined used to pass the columnar engine
    (#963); every engine raises the same encoding error."""
    path = tmp_path / "split.csv"
    path.write_bytes(data)
    with pytest.raises(ValueError) as excinfo:
        dataprof.profile(str(path), engine=engine)
    assert "utf-8" in str(excinfo.value).lower()
    assert REENCODE_TOOL in str(excinfo.value)


@pytest.mark.parametrize("engine", ["auto", "columnar"])
def test_utf8_fault_past_the_sniff_window_raises_the_same_value_error(tmp_path, engine):
    """The facade sniffs the first 1 MiB for the encoding diagnosis. A fault
    beyond it is the same ValueError as one inside it, offset included (#1567)."""
    early = tmp_path / "early.csv"
    early.write_bytes(b"name,city\nJos\xe9,Malaga\n")
    late = tmp_path / "late.csv"
    late.write_bytes(b"name,city\n" + b"ada,rome\n" * 120_000 + b"Jos\xe9,Malaga\n")
    offset = late.stat().st_size - 12 + 3
    assert offset > 1 << 20

    with pytest.raises(ValueError) as early_error:
        dataprof.profile(str(early), engine=engine)
    with pytest.raises(ValueError) as late_error:
        dataprof.profile(str(late), engine=engine)

    assert type(late_error.value) is type(early_error.value)
    message = str(late_error.value)
    assert f"offset {offset}" in message
    assert "latin-1" in message
    assert REENCODE_TOOL in message


def test_windows1252_csv_is_flagged(tmp_path):
    path = tmp_path / "cp1252.csv"
    # 0x93/0x94 are windows-1252 smart quotes (invalid UTF-8).
    path.write_bytes(b"quote\n\x93hi\x94\n")

    with pytest.raises(ValueError) as excinfo:
        dataprof.profile(str(path))
    assert "utf-8" in str(excinfo.value).lower()


def test_valid_utf8_csv_still_profiles(tmp_path):
    path = tmp_path / "utf8.csv"
    path.write_text("name,city\nJosé,Málaga\n", encoding="utf-8")
    report = dataprof.profile(str(path))
    assert report.rows == 1


@pytest.mark.parametrize(
    ("encoding", "legacy", "original"),
    [
        (
            "latin-1",
            b"ville;montant\nMontr\xe9al;10\nQu\xe9bec;12\n",
            "ville;montant\nMontréal;10\nQuébec;12\n",
        ),
        (
            "windows-1252",
            b"produit;prix\x80\ncaf\xe9;10\nc\x9cur;12\n",
            "produit;prix€\ncafé;10\ncœur;12\n",
        ),
    ],
)
@pytest.mark.parametrize("route", ["bytes", "auto", "incremental", "columnar"])
def test_explicit_csv_encoding_matches_utf8(tmp_path, encoding, legacy, original, route):
    reference_bytes = original.encode("utf-8")
    if route == "bytes":
        reference = dataprof.profile(reference_bytes, format="csv")
        report = dataprof.profile(legacy, format="csv", encoding=encoding)
    else:
        reference_file = tmp_path / "utf8.csv"
        legacy_file = tmp_path / "legacy.csv"
        reference_file.write_bytes(reference_bytes)
        legacy_file.write_bytes(legacy)
        reference = dataprof.profile_file(reference_file, engine=route)
        report = dataprof.profile_file(legacy_file, engine=route, encoding=encoding)

    reference_doc = json.loads(reference.to_json())
    document = json.loads(report.to_json())
    assert document["column_profiles"] == reference_doc["column_profiles"]
    assert document["quality"] == reference_doc["quality"]
    assert document["data_source"]["size_bytes"] == len(legacy)
    assert document["data_source"]["csv_metadata"]["encoding"] == encoding
    assert "encoding" not in reference_doc["data_source"]["csv_metadata"]
    assert report.to_dict()["csv_metadata"]["encoding"] == encoding


def test_csv_bytes_require_explicit_legacy_encoding():
    legacy = b"name,price\ncaf\xe9,10\n"
    with pytest.raises(UnicodeDecodeError):
        dataprof.profile(legacy, format="csv")
    with pytest.raises(ValueError, match="encoding"):
        dataprof.profile(legacy, format="csv", encoding="unsupported")


@pytest.mark.parametrize("encoding", ["utf-8", "latin-1", "windows-1252"])
def test_csv_encoding_survives_flat_report_round_trip(encoding):
    data = "name,price\ncafé,10\n".encode(encoding)
    report = dataprof.profile(data, format="csv", encoding=encoding)
    restored = dataprof.ProfileReport.from_dict(report.to_dict())
    assert restored.csv_metadata == report.csv_metadata


def test_report_loaders_validate_csv_encoding():
    report = dataprof.profile(b"name,price\ncaf\xe9,10\n", format="csv", encoding="latin-1")
    flat = report.to_dict()
    canonical = json.loads(report.to_json())
    flat["csv_metadata"]["encoding"] = "LATIN1"
    canonical["data_source"]["csv_metadata"]["encoding"] = "LATIN1"

    with pytest.raises(ValueError, match="encoding"):
        dataprof.ProfileReport.from_dict(flat)
    with pytest.raises(ValueError, match="LATIN1"):
        dataprof.ProfileReport.from_json(json.dumps(canonical))

    flat["csv_metadata"]["encoding"] = None
    canonical["data_source"]["csv_metadata"]["encoding"] = None
    flat_metadata = dataprof.ProfileReport.from_dict(flat).csv_metadata
    canonical_metadata = dataprof.ProfileReport.from_json(json.dumps(canonical)).csv_metadata
    assert flat_metadata is not None and "encoding" not in flat_metadata
    assert canonical_metadata is not None and "encoding" not in canonical_metadata


@pytest.mark.parametrize("encoding", ["latin-1", "windows-1252"])
def test_strict_incremental_legacy_csv_uses_raw_error_offset(tmp_path, encoding):
    text = "name,price\ncafé,10\n" if encoding == "latin-1" else "name,price\ncafé€,10\n"
    prefix = text.encode(encoding)
    path = tmp_path / "ragged.csv"
    path.write_bytes(prefix + b"short\n")

    with pytest.raises(ValueError, match=rf"data record 2 \(byte {len(prefix)}\)"):
        dataprof.profile(path, engine="incremental", encoding=encoding, csv_flexible=False)


def test_encoding_option_is_only_for_csv(tmp_path):
    source = tmp_path / "rows.json"
    source.write_text('[{"amount": 1}]', encoding="utf-8")
    with pytest.raises(ValueError, match="encoding"):
        dataprof.profile_file(source, encoding="latin-1")
    with pytest.raises(ValueError, match="encoding"):
        dataprof.profile(source.read_bytes(), format="json", encoding="latin-1")
