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


def test_a_number_column_is_read_by_its_sampled_values() -> None:
    cards = pa.table({"card": pa.array([4111111111111111, 4111111111111111, 7], pa.int64())})
    report = dp.profile(cards, unique_keys=[["card"]])
    assert report.composite_keys is not None
    assert report.composite_keys[0]["sample_repeated_keys"] == []
    assert report.composite_keys[0]["samples_withheld"]["column"] == "card"
