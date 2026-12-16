"""Batch boundaries and source exhaustion under the shared scan driver (#886)."""

from pathlib import Path

import dataprof as dp
import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")


@pytest.mark.parametrize("cap", [0, 1, 2, 3])
def test_known_batch_sources_and_one_shot_streams(tmp_path: Path, cap: int):
    pd = pytest.importorskip("pandas")
    pl = pytest.importorskip("polars")
    table = pa.table({"n": [1, 2]})
    path = tmp_path / "source.parquet"
    pq.write_table(table, path, row_group_size=1)
    expected = f"max_rows({cap})" if cap < 2 else None
    for source in (
        path,
        table,
        table.to_batches()[0],
        pd.DataFrame({"n": [1, 2]}),
        pl.from_arrow(table),
    ):
        report = dp.profile(source, max_rows=cap)
        assert report.rows == min(2, cap)
        assert report.truncation_reason == expected
        assert report.source_exhausted == (cap >= 2)
    buffer = dp.profile(path.read_bytes(), format="parquet", max_rows=cap)
    assert buffer.rows == min(2, cap)
    assert buffer.truncation_reason == expected
    stream = dp.profile(table.to_reader(max_chunksize=1), max_rows=cap)
    assert stream.rows == min(2, cap)
    assert stream.truncation_reason == (f"max_rows({cap})" if cap <= 2 else None)
    assert stream.source_exhausted == (cap > 2)


def test_row_evidence_survives_batch_boundaries(tmp_path: Path):
    # Put the two repeats just past the default CSV batch of 8,192 rows.
    rows = [
        ("1", "A", "2024-01-01", "2024-01-02"),
        ("2", "B", "2024-01-03", "2024-01-02"),
        *((str(i), "C", "2024-01-01", "2024-01-02") for i in range(3, 8193)),
        ("1", "A", "2024-01-01", "2024-01-02"),
        ("2", "B", "2024-01-03", ""),
    ]
    names = ["n", "code", "start_date", "end_date"]
    table = pa.table(dict(zip(names, zip(*rows, strict=True), strict=True)))
    csv = tmp_path / "events.csv"
    csv.write_text(",".join(names) + "\n" + "".join(",".join(row) + "\n" for row in rows))
    for source in (table.to_reader(max_chunksize=8192), csv):
        report = dp.profile(
            source, unique_keys=[["n", "code"]], temporal_pairs=[("start_date", "end_date")]
        )
        assert report.composite_keys is not None
        assert report.composite_keys[0]["distinct_keys"] == 8192
        assert report.composite_keys[0]["repeated_rows"] == 2
        quality = report.to_dict()["quality"]
        assert quality["uniqueness"]["duplicate_rows"] == 1
        assert quality["completeness"]["complete_records_ratio"] == 99.99
        assert quality["timeliness"]["temporal_pairs_checked"] == 8193
        assert quality["timeliness"]["temporal_violations"] == 1


def test_stream_error_beyond_cap_is_only_raised_when_pulled():
    batch = pa.record_batch({"n": [1, 2]})

    def batches():
        yield batch
        raise ValueError("middle batch failed")

    capped = dp.profile(pa.RecordBatchReader.from_batches(batch.schema, batches()), max_rows=2)
    assert capped.rows == 2
    assert capped.truncation_reason == "max_rows(2)"
    with pytest.raises(RuntimeError, match="middle batch failed"):
        dp.profile(pa.RecordBatchReader.from_batches(batch.schema, batches()), max_rows=3)
