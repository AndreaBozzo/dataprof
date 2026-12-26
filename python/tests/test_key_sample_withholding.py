"""Samples of repeated keys leave out columns that look sensitive (#1154)."""

from __future__ import annotations

import json
from pathlib import Path

import dataprof as dp
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROWS = [{"country": c, "email": f"leaky-{c}@example.com"} for c in ("IT", "IT", "FR", "FR")]
KEY = ["country", "email"]


def test_every_input_withholds_the_samples(tmp_path: Path) -> None:
    parquet = tmp_path / "rows.parquet"
    pq.write_table(pa.Table.from_pylist(ROWS), parquet)
    for name, data in {
        "rows": ROWS,
        "parquet": str(parquet),
        "arrow": pa.Table.from_pylist(ROWS),
        "pandas": pd.DataFrame(ROWS),
        "dictionary": pa.table(
            {k: pa.array([r[k] for r in ROWS]).dictionary_encode() for k in KEY}
        ),
    }.items():
        report = dp.profile(data, unique_keys=[KEY])
        assert report.composite_keys is not None
        entry = report.composite_keys[0]
        assert entry["sample_repeated_keys"] == [], name
        assert entry["samples_withheld"] == {"column": "email", "reason": "Email"}, name
        result = report.check(unique_columns=[KEY])
        assert result.verdict == "fail", name
        assert "Sample keys withheld: column 'email' matches Email" in str(result), name
        written = json.dumps(report.composite_keys) + result.to_json() + str(result)
        assert "leaky" not in written, name
        loaded = dp.ProfileReport.from_dict(report.to_dict())
        assert loaded.to_dict()["composite_keys"] == report.composite_keys, name


def test_a_frequent_number_is_withheld_among_other_repeats() -> None:
    # One of five sampled keys is a card number, and it fills most rows.
    values = [4111111111111111] * 95 + [1, 1, 2, 2, 3, 3, 4, 4]
    ints = pa.array(values, pa.int64())
    exposed = []
    for name, data in {
        "rows": [{"card": value} for value in values],
        "int64": pa.table({"card": ints}),
        "float64": pa.table({"card": ints.cast(pa.float64())}),
        "decimal128": pa.table({"card": ints.cast(pa.decimal128(20, 0))}),
        "dictionary": pa.table({"card": ints.dictionary_encode()}),
        "pandas": pd.DataFrame({"card": values}),
    }.items():
        keys = dp.profile(data, unique_keys=[["card"]]).composite_keys
        assert keys is not None
        if keys[0].get("samples_withheld") != {"column": "card", "reason": "Credit Card"}:
            exposed.append(name)
    assert exposed == []


def test_a_number_column_is_read_by_its_sampled_values() -> None:
    cards = pa.table({"card": pa.array([4111111111111111, 4111111111111111, 7], pa.int64())})
    report = dp.profile(cards, unique_keys=[["card"]])
    assert report.composite_keys is not None
    assert report.composite_keys[0]["sample_repeated_keys"] == []
    assert report.composite_keys[0]["samples_withheld"]["column"] == "card"


def test_uppercase_country_names_are_not_withheld_as_swift_bic(tmp_path: Path) -> None:
    names = [
        "COLOMBIA",
        "THAILAND",
        "CAMBODIA",
        "MALAYSIA",
        "PARAGUAY",
        "HONDURAS",
        "PAKISTAN",
        "SRI LANKA",
        "BRAZIL",
        "INDIA",
    ]
    rows = [f"{name},{week}" for week in range(20) for name in names] + ["COLOMBIA,1"]
    csv = tmp_path / "weekly.csv"
    csv.write_text("country,week\n" + "\n".join(rows) + "\n", encoding="utf-8")

    report = dp.profile(str(csv), unique_keys=[["country", "week"]])
    assert [f.code for f in report.findings()].count("sensitive_pattern") == 0
    assert report.composite_keys is not None
    entry = report.composite_keys[0]
    assert entry.get("samples_withheld") is None
    assert entry["sample_repeated_keys"] == [["COLOMBIA", "1"]]
