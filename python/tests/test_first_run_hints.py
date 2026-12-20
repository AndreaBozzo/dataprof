"""Errors a first-time pipeline author meets say what to do instead."""

from __future__ import annotations

from typing import Any

import dataprof as dp
import pytest

pa = pytest.importorskip("pyarrow")


class _Relation:
    """Stands in for a query result that exports Arrow by method, as a dlt relation does."""

    def __init__(self, table: Any) -> None:
        self._table = table

    def iter_arrow(self, chunk_size: int = 2) -> object:
        return iter(self._table.to_batches(max_chunksize=chunk_size))

    def arrow(self) -> object:
        return self._table


def test_unsupported_source_with_arrow_methods_names_them() -> None:
    relation = _Relation(pa.table({"a": [1, 2, 3]}))
    with pytest.raises(
        TypeError, match=r"It exports Arrow: pass its \.iter_arrow\(\) or \.arrow\(\) result\."
    ):
        dp.profile(relation)
    # The advice works.
    assert dp.profile(relation.iter_arrow()).rows == dp.profile(relation.arrow()).rows == 3


def test_unsupported_source_without_arrow_methods_has_no_export_hint() -> None:
    with pytest.raises(TypeError) as error:
        dp.profile(object())
    assert "exports Arrow" not in str(error.value)


@pytest.mark.parametrize(
    ("first", "second"),
    [
        pytest.param({"a": 1, "n": None}, {"a": 2, "n": "x"}, id="all-null-column"),
        pytest.param({"a": 1}, {"a": 2.5}, id="int-then-float"),
        pytest.param({"a": 1, "b": 1}, {"a": 2}, id="missing-key"),
    ],
)
def test_page_schema_drift_names_the_fix_and_the_fix_works(first: dict, second: dict) -> None:
    pages = [pa.Table.from_pylist([first]), pa.Table.from_pylist([second])]
    with pytest.raises(ValueError) as error:
        dp.profile(pages)
    message = str(error.value)
    assert "schema differs from item 0" in message
    assert 'pa.concat_tables(pages, promote_options="permissive")' in message
    assert dp.profile(pa.concat_tables(pages, promote_options="permissive")).rows == 2


def test_page_schema_drift_hint_covers_record_batch_pages() -> None:
    batches = [
        pa.RecordBatch.from_pylist([{"a": 1, "b": 1}]),
        pa.RecordBatch.from_pylist([{"a": 2}]),
    ]
    with pytest.raises(ValueError) as error:
        dp.profile(batches)
    message = str(error.value)
    assert "pa.Table.from_batches([page])" in message
    assert "a cast to one schema cannot add a missing key" in message
    pages = [pa.Table.from_batches([page]) for page in batches]
    assert dp.profile(pa.concat_tables(pages, promote_options="permissive")).rows == 2
