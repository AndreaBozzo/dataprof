"""Input errors reach Python as ValueError on each transport (#719)."""

import dataprof as dp
import pytest


@pytest.mark.parametrize("route", ["csv", "dict", "records", "arrow", "stream", "parquet", "bytes"])
def test_duplicate_column_names(tmp_path, route):
    # Distinct Python keys become the same column name after string conversion.
    if route == "dict":
        source = {1: [2], "1": [3]}
    elif route == "records":
        source = [{1: 2, "1": 3}]
    elif route == "csv":
        source = tmp_path / "duplicate.csv"
        source.write_bytes(b"1,1\n2,3\n")
    else:
        pa = pytest.importorskip("pyarrow")
        table = pa.Table.from_arrays([pa.array([2]), pa.array([3])], names=["1", "1"])
        if route in {"arrow", "stream"}:
            source = table if route == "arrow" else table.to_reader()
        else:
            pq = pytest.importorskip("pyarrow.parquet")
            path = tmp_path / "duplicate.parquet"
            pq.write_table(table, path)
            source = path.read_bytes() if route == "bytes" else path

    with pytest.raises(ValueError, match="[Dd]uplicate column name|column keys collide"):
        dp.profile(source, format="parquet" if route == "bytes" else None)


def test_malformed_csv(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_bytes(b'id,text\n1,"unclosed\n')
    with pytest.raises(ValueError, match="ends inside a quoted field"):
        dp.profile_file(path, csv_flexible=False)


@pytest.mark.parametrize("buffered", [False, True])
def test_malformed_parquet(tmp_path, buffered):
    path = tmp_path / "bad.parquet"
    path.write_bytes(b"not a parquet file")
    with pytest.raises(ValueError, match="Analysis failed: Parquet processing failed:") as caught:
        if buffered:
            dp.profile(path.read_bytes(), format="parquet")
        else:
            dp.profile(path)
    assert caught.value.__cause__ is not None
    assert str(caught.value.__cause__) in str(caught.value)


def test_malformed_dict():
    with pytest.raises(ValueError, match="differing lengths"):
        dp.profile({"x": [1], "y": [2, 3]})


@pytest.mark.parametrize("stream", [False, True])
def test_malformed_arrow(stream):
    pa = pytest.importorskip("pyarrow")
    invalid = pa.DictionaryArray.from_arrays(
        pa.array([2], type=pa.int8()), pa.array(["only"]), safe=False
    )
    table = pa.table({"x": invalid})
    source = table.to_reader() if stream else table
    with pytest.raises(ValueError, match="Arrow columnar spec") as caught:
        dp.profile(source)
    assert caught.value.__cause__ is not None
    assert str(caught.value.__cause__) in str(caught.value)


def test_arrow_mask_failure_preserves_cause():
    pa = pytest.importorskip("pyarrow")
    child = pa.UnionArray.from_sparse(pa.array([0], pa.int8()), [pa.array([1])])
    data = pa.StructArray.from_arrays([child], names=["u"], mask=pa.array([True]))
    with pytest.raises(ValueError, match="Arrow struct array cannot be profiled") as caught:
        dp.profile(data)
    assert caught.value.__cause__ is not None
    assert "cannot apply parent struct null mask" in str(caught.value.__cause__)
