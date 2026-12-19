"""Typed missing cells retain their nulls across input routes (#1560)."""

import dataprof as dp
import pytest
from dataprof._inputs import _column

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")


@pytest.mark.parametrize("route", ["dict", "rows", "pandas", "arrow"])
@pytest.mark.parametrize(
    "cells",
    [
        pytest.param([pd.NA, 1], id="pandas-na"),
        pytest.param([pd.NaT, pd.Timestamp("2024-01-01")], id="pandas-nat"),
        pytest.param([np.datetime64("NaT", "D"), np.datetime64("2024-01-01")], id="numpy-date"),
        pytest.param([np.timedelta64("NaT", "s"), np.timedelta64(1, "s")], id="numpy-delta"),
    ],
)
def test_missing_cells(cells, route):
    if route == "dict":
        source = {"a": cells}
    elif route == "rows":
        source = [{"a": cell} for cell in cells]
    else:
        pa = pytest.importorskip("pyarrow")
        frame = pd.DataFrame({"a": cells})
        source = frame if route == "pandas" else pa.Table.from_pandas(frame, preserve_index=False)
    assert dp.profile(source).to_dict()["columns"][0]["null_count"] == 1

    if route == "dict":
        _, values, containers, scalars, numbers = _column("a", cells)
        assert values[0] is None
        assert 0 not in containers
        assert 0 not in scalars
        assert 0 not in numbers


def test_datetime_frame_to_dict():
    pytest.importorskip("pyarrow")
    frame = pd.DataFrame({"t": pd.to_datetime([None, "2024-01-01", "2024-01-02"])})
    for source in (frame, frame.to_dict(orient="list")):
        assert dp.profile(source).to_dict()["columns"][0]["null_count"] == 1


@pytest.mark.parametrize(("dtype", "value"), [("Int64", 1), ("string", "one")])
def test_nullable_series_to_list(dtype, value):
    cells = pd.Series([None, value], dtype=dtype).tolist()
    assert dp.profile({"a": cells}).to_dict()["columns"][0]["null_count"] == 1


def test_missing_spellings_are_text():
    assert dp.profile({"a": ["<NA>", "NaT"]}).to_dict()["columns"][0]["null_count"] == 0


def test_nat_with_text_marker():
    report = dp.profile({"a": [pd.NaT]}, null_values=["NaT"])
    assert report.to_dict()["columns"][0]["null_count"] == 1
