"""Iterables of Arrow tables, record batches, or streams profile as one stream (#1618)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

pa = pytest.importorskip("pyarrow")

_FLAT_PROVENANCE_KEYS = {
    "source",
    "source_type",
    "source_format",
    "source_library",
    "memory_bytes",
    "columns_declared",
}
_JSON_PROVENANCE_KEYS = {"id", "timestamp", "data_source"}
_EXECUTION_TIMING_KEYS = {"scan_time_ms", "throughput_rows_sec", "memory_peak_mb"}


def _strip_flat_provenance(doc: dict[str, Any]) -> dict[str, Any]:
    cleaned = {k: v for k, v in doc.items() if k not in _FLAT_PROVENANCE_KEYS}
    if isinstance(cleaned.get("execution"), dict):
        cleaned["execution"] = {
            k: v for k, v in cleaned["execution"].items() if k not in _EXECUTION_TIMING_KEYS
        }
    return cleaned


def _strip_json_provenance(doc: dict[str, Any]) -> dict[str, Any]:
    cleaned = {k: v for k, v in doc.items() if k not in _JSON_PROVENANCE_KEYS}
    if isinstance(cleaned.get("execution"), dict):
        cleaned["execution"] = {
            k: v for k, v in cleaned["execution"].items() if k not in _EXECUTION_TIMING_KEYS
        }
    return cleaned


class _CustomIterable:
    def __init__(self, items: list[Any]) -> None:
        self._items = items

    def __iter__(self):
        return iter(self._items)


def _wrap_container(container_kind: str, items: list[Any]) -> Any:
    if container_kind == "list":
        return list(items)
    if container_kind == "tuple":
        return tuple(items)
    if container_kind == "generator":
        return (item for item in items)
    if container_kind == "iter_list":
        return iter(items)
    if container_kind == "custom_iterable":
        return _CustomIterable(items)
    raise ValueError(f"unknown container_kind: {container_kind}")


def _base_tables() -> list[Any]:
    # Chunk 0 is multi-batch to verify multi-batch stream items inside an iterable.
    chunk0 = pa.Table.from_batches(
        [
            pa.record_batch(
                {
                    "id": pa.array([1, 2], type=pa.int64()),
                    "amount": pa.array([10.5, None], type=pa.float64()),
                    "city": pa.array(["Rome", "Milan"], type=pa.string()),
                    "active": pa.array([True, False], type=pa.bool_()),
                }
            ),
            pa.record_batch(
                {
                    "id": pa.array([3], type=pa.int64()),
                    "amount": pa.array([25.0], type=pa.float64()),
                    "city": pa.array([None], type=pa.string()),
                    "active": pa.array([True], type=pa.bool_()),
                }
            ),
        ]
    )
    chunk1 = pa.table(
        {
            "id": pa.array([4, 5, 6], type=pa.int64()),
            "amount": pa.array([10.5, 42.25, -3.5], type=pa.float64()),
            "city": pa.array(["Rome", "Turin", "Milan"], type=pa.string()),
            "active": pa.array([None, True, False], type=pa.bool_()),
        }
    )
    return [chunk0, chunk1]


def _items_for_kind(item_kind: str, tables: list[Any]) -> tuple[list[Any], Any]:
    """Return ``(items, concat_reference_table)`` for the requested item kind."""
    if item_kind == "pa_table":
        return list(tables), pa.concat_tables(tables)
    if item_kind == "pa_record_batch":
        batches = [batch for table in tables for batch in table.to_batches()]
        return batches, pa.concat_tables(tables)
    if item_kind == "pa_reader":
        return [table.to_reader() for table in tables], pa.concat_tables(tables)
    if item_kind == "polars_df":
        pl = pytest.importorskip("polars")
        frames = [pl.from_arrow(table) for table in tables]
        # Polars exports Utf8View via __arrow_c_stream__; build the reference
        # table from the same Polars Arrow representation so native_type matches.
        ref = pa.concat_tables([pa.table(frame) for frame in frames])
        return frames, ref
    if item_kind == "arro3_table":
        ac = pytest.importorskip("arro3.core")
        return [ac.Table.from_arrow(table) for table in tables], pa.concat_tables(tables)
    if item_kind == "arro3_record_batch":
        ac = pytest.importorskip("arro3.core")
        batches = [
            ac.RecordBatch.from_arrow(batch) for table in tables for batch in table.to_batches()
        ]
        # arro3 RecordBatch exposes __arrow_c_array__ only (no __arrow_c_stream__).
        assert all(
            hasattr(b, "__arrow_c_array__") and not hasattr(b, "__arrow_c_stream__")
            for b in batches
        )
        return batches, pa.concat_tables(tables)
    if item_kind == "arro3_reader":
        ac = pytest.importorskip("arro3.core")
        return [ac.RecordBatchReader.from_arrow(table) for table in tables], pa.concat_tables(
            tables
        )
    if item_kind == "mixed":
        ac = pytest.importorskip("arro3.core")
        t0_batches = tables[0].to_batches()
        items = [
            pa.Table.from_batches([t0_batches[0]]),
            ac.RecordBatch.from_arrow(t0_batches[1]),
            tables[1].to_reader(),
        ]
        return items, pa.concat_tables(tables)
    raise ValueError(f"unknown item_kind: {item_kind}")


def test_container_x_item_kind_matches_concat_table():
    tables = _base_tables()
    containers = ["list", "tuple", "generator", "iter_list", "custom_iterable"]
    item_kinds = [
        "pa_table",
        "pa_record_batch",
        "pa_reader",
        "polars_df",
        "arro3_table",
        "arro3_record_batch",
        "arro3_reader",
        "mixed",
    ]
    wrong: list[tuple[str, str, str, Any]] = []

    for item_kind in item_kinds:
        _, ref_table = _items_for_kind(item_kind, tables)
        ref_report = dp.profile(ref_table)
        ref_dict = _strip_flat_provenance(ref_report.to_dict())
        ref_json = _strip_json_provenance(json.loads(ref_report.to_json()))
        ref_check = ref_report.check(min_rows=6, max_null_percentage=50.0)

        for container in containers:
            items, _ = _items_for_kind(item_kind, tables)
            source = _wrap_container(container, items)
            report = dp.profile(source)

            got_dict = _strip_flat_provenance(report.to_dict())
            got_json = _strip_json_provenance(json.loads(report.to_json()))
            got_check = report.check(min_rows=6, max_null_percentage=50.0)

            if got_dict != ref_dict:
                wrong.append((item_kind, container, "to_dict", (got_dict, ref_dict)))
            if got_json != ref_json:
                wrong.append((item_kind, container, "to_json", (got_json, ref_json)))
            if (got_check.verdict, got_check.checks) != (ref_check.verdict, ref_check.checks):
                wrong.append(
                    (
                        item_kind,
                        container,
                        "check",
                        (
                            (got_check.verdict, got_check.checks),
                            (ref_check.verdict, ref_check.checks),
                        ),
                    )
                )
            if (
                report.source_type != "stream"
                or report.source != "arrow_c_stream[arrow_stream]-batch:all"
            ):
                wrong.append(
                    (item_kind, container, "provenance", (report.source_type, report.source))
                )

    assert not wrong, f"Mismatches across container x item kind ({len(wrong)}): {wrong[:3]}"


def test_values_nulls_all_null_zero_row_and_dictionary():
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("score", pa.float64()),
            ("tag", pa.dictionary(pa.int8(), pa.string())),
        ]
    )
    empty_table = pa.Table.from_batches([], schema=schema)
    empty_batch = pa.RecordBatch.from_arrays(
        [
            pa.array([], type=pa.int64()),
            pa.array([], type=pa.float64()),
            pa.DictionaryArray.from_arrays(
                pa.array([], type=pa.int8()), pa.array([], type=pa.string())
            ),
        ],
        schema=schema,
    )
    all_null = pa.table(
        {
            "id": pa.array([None, None], type=pa.int64()),
            "score": pa.array([None, None], type=pa.float64()),
            "tag": pa.DictionaryArray.from_arrays(
                pa.array([None, None], type=pa.int8()), pa.array(["a", "b"])
            ),
        }
    )
    chunk_a = pa.table(
        {
            "id": pa.array([1, None, 3], type=pa.int64()),
            "score": pa.array([1.5, 2.5, None], type=pa.float64()),
            "tag": pa.DictionaryArray.from_arrays(
                pa.array([0, 1, None], type=pa.int8()), pa.array(["alpha", "beta"])
            ),
        }
    )
    chunk_b = pa.table(
        {
            "id": pa.array([4, 5], type=pa.int64()),
            "score": pa.array([3.5, 4.5], type=pa.float64()),
            # Different dictionary values for the same dictionary type across chunks.
            "tag": pa.DictionaryArray.from_arrays(
                pa.array([0, 1], type=pa.int8()), pa.array(["gamma", "alpha"])
            ),
        }
    )

    cases = [
        (
            "all_null_between",
            [chunk_a, all_null, chunk_b],
            pa.concat_tables([chunk_a, all_null, chunk_b]),
        ),
        ("all_null_first", [all_null, chunk_a], pa.concat_tables([all_null, chunk_a])),
        (
            "zero_row_middle",
            [chunk_a, empty_table, chunk_b],
            pa.concat_tables([chunk_a, empty_table, chunk_b]),
        ),
        (
            "zero_row_first",
            [empty_table, chunk_a, chunk_b],
            pa.concat_tables([empty_table, chunk_a, chunk_b]),
        ),
        ("zero_row_only", [empty_table], empty_table),
        (
            "zero_row_batch_first_and_middle",
            [empty_batch, chunk_a.to_batches()[0], empty_batch, chunk_b.to_batches()[0]],
            pa.concat_tables([chunk_a, chunk_b]),
        ),
    ]
    wrong = []
    for label, chunks, ref_table in cases:
        for container in ("list", "generator"):
            report = dp.profile(_wrap_container(container, chunks))
            ref = dp.profile(ref_table)
            if _strip_flat_provenance(report.to_dict()) != _strip_flat_provenance(ref.to_dict()):
                wrong.append((label, container, "to_dict"))
            if _strip_json_provenance(json.loads(report.to_json())) != _strip_json_provenance(
                json.loads(ref.to_json())
            ):
                wrong.append((label, container, "to_json"))

    assert not wrong, f"Value edge-case mismatches: {wrong}"


@pytest.mark.parametrize(
    "nested_type, values",
    [
        (pa.list_(pa.int64()), [[1, 2], [3]]),
        (pa.struct([("k", pa.int64())]), [{"k": 1}, {"k": 2}]),
        (pa.map_(pa.string(), pa.int64()), [[("a", 1)], [("b", 2)]]),
    ],
)
def test_nested_columns_match_table_with_and_without_projection(nested_type, values):
    t1 = pa.table({"flat": [1, 2], "nested": pa.array(values, type=nested_type)})
    t2 = pa.table({"flat": [3, 4], "nested": pa.array(values, type=nested_type)})

    table = pa.concat_tables([t1, t2])
    expected = _strip_flat_provenance(dp.profile(table).to_dict())
    for source in (table.to_reader(), [t1, t2], iter(table.to_batches())):
        assert _strip_flat_provenance(dp.profile(source).to_dict()) == expected

    projected = dp.profile((t for t in [t1, t2]), columns=["flat"])
    reference = dp.profile(pa.concat_tables([t1, t2]), columns=["flat"])
    assert projected.rows == 4
    assert _strip_flat_provenance(projected.to_dict()) == _strip_flat_provenance(
        reference.to_dict()
    )


def test_schema_mismatch_fails_naming_item_index_and_column():
    t0 = pa.table({"id": pa.array([1, 2], type=pa.int64()), "city": pa.array(["Rome", "Milan"])})
    t_same = pa.table(
        {"id": pa.array([3, 4], type=pa.int64()), "city": pa.array(["Turin", "Naples"])}
    )

    # Differing column name at item 1
    bad_name = pa.table({"id": pa.array([3], type=pa.int64()), "town": pa.array(["Turin"])})
    with pytest.raises(ValueError, match=r"item 1") as err:
        dp.profile([t0, bad_name])
    assert "city" in str(err.value) and "town" in str(err.value)

    # Differing column type at item 2
    bad_type = pa.table(
        {"id": pa.array([5], type=pa.int64()), "city": pa.array([99], type=pa.int64())}
    )
    with pytest.raises(ValueError, match=r"item 2") as err:
        dp.profile(t for t in [t0, t_same, bad_type])
    assert "city" in str(err.value)

    # Extra column at item 1
    extra_col = pa.table(
        {
            "id": pa.array([3], type=pa.int64()),
            "city": pa.array(["Turin"]),
            "country": pa.array(["IT"]),
        }
    )
    with pytest.raises(ValueError, match=r"item 1") as err:
        dp.profile([t0, extra_col])
    assert "country" in str(err.value)

    # Missing column at item 1
    missing_col = pa.table({"id": pa.array([3], type=pa.int64())})
    with pytest.raises(ValueError, match=r"item 1") as err:
        dp.profile([t0, missing_col])
    assert "city" in str(err.value)

    # Zero-row item 1 with a mismatched schema is still caught
    empty_bad = pa.Table.from_batches(
        [], schema=pa.schema([("id", pa.int64()), ("city", pa.float64())])
    )
    with pytest.raises(ValueError, match=r"item 1") as err:
        dp.profile([t0, empty_bad])
    assert "city" in str(err.value)

    # Mixed table + record batch with mismatched schema
    bad_batch = pa.record_batch(
        {"id": pa.array([3], type=pa.float64()), "city": pa.array(["Turin"])}
    )
    with pytest.raises(ValueError, match=r"item 1") as err:
        dp.profile([t0, bad_batch])
    assert "id" in str(err.value)

    # Top-level nullability difference is accepted, matching the batch route (#1483)
    not_null_schema = pa.schema(
        [pa.field("id", pa.int64(), nullable=False), pa.field("city", pa.string(), nullable=False)]
    )
    t_non_null = pa.Table.from_arrays(
        [pa.array([1, 2], type=pa.int64()), pa.array(["Rome", "Milan"])], schema=not_null_schema
    )
    report = dp.profile([t_non_null, t_same])
    assert report.rows == 4


@pytest.mark.parametrize(
    "empty_source",
    [
        (),
        iter([]),
        _CustomIterable([]),
    ],
    ids=["tuple", "iter_list", "custom_iterable"],
)
def test_empty_iterable_raises_value_error(empty_source):
    with pytest.raises(ValueError, match=r"empty.*schema|no item"):
        dp.profile(empty_source)


def test_empty_generator_raises_value_error_and_empty_list_stays_row_records():
    with pytest.raises(ValueError, match=r"empty.*schema|no item"):
        dp.profile(t for t in [])

    # An empty list keeps its existing row-records meaning (0 rows, 0 columns).
    report = dp.profile([])
    assert (report.rows, report.columns) == (0, 0)
    # A list of dicts keeps its row-records meaning.
    dict_report = dp.profile([{"a": 1}, {"a": 2}])
    assert (dict_report.rows, dict_report.columns) == (2, 1)


def test_non_arrow_items_raise_type_error_naming_index_and_type():
    t0 = pa.table({"a": [1, 2]})

    class FakePandasFrame:
        pass

    FakePandasFrame.__module__ = "pandas.core.frame"

    # Dict in a generator (item 0)
    with pytest.raises(TypeError, match=r"builtins\.dict.*item 0") as err:
        dp.profile(d for d in [{"a": 1}])
    assert "__arrow_c_stream__" in str(err.value)
    assert "pass list(rows)" in str(err.value)
    assert 'ds.with_format("arrow").iter(batch_size=1000)' in str(err.value)

    # Number in a tuple (item 0)
    with pytest.raises(TypeError, match=r"builtins\.int.*item 0") as err:
        dp.profile((42,))
    # The first item decides the source kind, so every accepted input is named.
    assert "a file path (str/Path)" in str(err.value)

    # Number after a valid table in a list (item 1)
    with pytest.raises(TypeError, match=r"builtins\.int.*item 1") as err:
        dp.profile([t0, 42])
    assert "file path" not in str(err.value)

    # Pandas-like object without Arrow protocol (item 0 in generator, item 1 in list)
    with pytest.raises(TypeError, match=r"FakePandasFrame.*item 0"):
        dp.profile(x for x in [FakePandasFrame()])
    with pytest.raises(TypeError, match=r"FakePandasFrame.*item 1"):
        dp.profile([t0, FakePandasFrame()])

    # Non-struct Arrow array or stream inside an iterable
    with pytest.raises(TypeError, match=r"item 0"):
        dp.profile([pa.array([1, 2])])
    with pytest.raises(TypeError, match=r"item 0"):
        dp.profile([pa.chunked_array([[1, 2]])])

    # A list starting with a dict keeps the existing list-of-dicts error
    with pytest.raises(TypeError, match=r"A list source must contain one dict per row"):
        dp.profile([{"a": 1}, t0])


@pytest.mark.parametrize(
    "kind, limit, expected_pulled",
    [
        ("table", 0, 1),
        ("table", 2, 1),
        ("table", 3, 1),
        ("table", 4, 2),
        ("table", 6, 2),
        ("batch", 0, 1),
        ("batch", 2, 1),
        ("batch", 3, 1),
        ("batch", 4, 2),
        ("batch", 6, 2),
    ],
)
def test_max_rows_stops_pulling_generator(kind, limit, expected_pulled):
    pulled = 0

    def chunks():
        nonlocal pulled
        for i in range(5):
            pulled += 1
            base = i * 3
            if kind == "table":
                yield pa.table({"id": [base, base + 1, base + 2]})
            else:
                yield pa.record_batch({"id": [base, base + 1, base + 2]})

    report = dp.profile(chunks(), max_rows=limit)
    assert report.rows == limit
    assert pulled == expected_pulled
    assert report.truncation_reason is not None


def test_stop_condition_max_rows_stops_pulling_generator():
    pulled = 0

    def chunks():
        nonlocal pulled
        for i in range(4):
            pulled += 1
            yield pa.table({"id": [i * 2, i * 2 + 1]})

    report = dp.profile(chunks(), stop_condition=dp.StopCondition.max_rows(3))
    assert report.rows == 3
    assert pulled == 2
    assert report.truncation_reason is not None


@pytest.mark.parametrize(
    "kwargs",
    [
        {"memory_limit_mb": 64},
        {"format": "csv"},
        {"csv_delimiter": ","},
        {"csv_flexible": True},
        {"jsonl_on_error": "strict"},
        {"content_digest": True},
        {"encoding": "utf-8"},
        {"engine": "columnar"},
        {"chunk_size": 10},
        {"sampling": "random"},
        {"max_rows": 2, "stop_condition": dp.StopCondition.max_rows(2)},
        {"stop_condition": dp.StopCondition.max_bytes(100)},
        {"metrics": ["statistics"], "positive_columns": ["id"]},
    ],
)
def test_file_only_and_invalid_controls_fail_before_pulling(kwargs):
    pulled = 0

    def chunks():
        nonlocal pulled
        pulled += 1
        yield pa.table({"id": [1, 2]})

    with pytest.raises(ValueError):
        dp.profile(chunks(), **kwargs)
    assert pulled == 0


def test_provenance_profiler_builder_and_check():
    from jsonschema import Draft202012Validator

    t1 = pa.table({"id": [1, 2], "amount": [10.0, 20.0]})
    t2 = pa.table({"id": [3, 4], "amount": [30.0, 40.0]})

    default_report = dp.profile([t1, t2])
    assert default_report.source_type == "stream"
    assert default_report.source == "arrow_c_stream[arrow_stream]-batch:all"
    default_doc = json.loads(default_report.to_json())
    assert default_doc["data_source"]["topic"] == "arrow_stream"
    assert default_doc["data_source"]["batch_id"] == "all"
    assert default_doc["data_source"]["source_system"] == "arrow_c_stream"
    assert default_doc["data_source"]["format"] == "arrow"

    named_report = (
        dp.Profiler()
        .name("dlt_orders")
        .source_version("load-42")
        .max_rows(3)
        .profile(t for t in [t1, t2])
    )
    assert named_report.rows == 3
    assert named_report.source == "arrow_c_stream[dlt_orders]-batch:all"
    assert named_report.source_identity == {"version": "load-42"}
    assert named_report.truncation_reason is not None

    schema_path = Path(__file__).resolve().parents[2] / "docs/schema/profile-report.v1.schema.json"
    Draft202012Validator(json.loads(schema_path.read_text(encoding="utf-8"))).validate(
        named_report.to_dict()
    )
    restored = dp.ProfileReport.from_json(named_report.to_json())
    assert restored.to_dict() == named_report.to_dict()

    verdict = default_report.check(min_rows=4, max_null_percentage=0.0)
    assert verdict.passed


def test_iterable_releases_batches_during_consumption():
    schema = pa.schema([("n", pa.int64())])
    before = pa.total_allocated_bytes()
    observations: list[int] = []

    def produce():
        for _ in range(12):
            batch = pa.record_batch([pa.array(range(4096), type=pa.int64())], schema=schema)
            observations.append(pa.total_allocated_bytes() - before)
            yield batch

    assert dp.profile(produce()).rows == 12 * 4096
    assert max(observations) <= 3 * 4096 * 8


_PYTHON_FS_ITERABLE_SCAN = r"""
import os
import sys

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.fs as pafs

import dataprof


class PythonFiles(pafs.FileSystemHandler):
    def __init__(self):
        self.local = pafs.LocalFileSystem()

    def __eq__(self, other):
        return isinstance(other, PythonFiles)

    def __ne__(self, other):
        return not self == other

    def get_type_name(self):
        return "python-files"

    def equals(self, other):
        return self == other

    def normalize_path(self, path):
        return path

    def get_file_info(self, paths):
        return self.local.get_file_info(paths)

    def get_file_info_selector(self, selector):
        return self.local.get_file_info(selector)

    def open_input_file(self, path):
        return pa.PythonFile(open(path, "rb"), mode="r")

    open_input_stream = open_input_file

    def _unsupported(self, *args):
        raise NotImplementedError

    create_dir = delete_dir = delete_dir_contents = delete_root_dir_contents = _unsupported
    delete_file = move = copy_file = open_output_stream = open_append_stream = _unsupported


root1, root2, marker = sys.argv[1:]
fs = pafs.PyFileSystem(PythonFiles())


def readers():
    for root in (root1, root2):
        yield ds.dataset(root, filesystem=fs, format="parquet").scanner().to_reader()


open(marker, "x").close()
report = dataprof.profile(readers())
print(f"rows: {report.rows}")
sys.stdout.flush()
os._exit(0)
"""


def test_iterable_of_python_fs_scanners_does_not_deadlock(tmp_path):
    pq = pytest.importorskip("pyarrow.parquet")
    pytest.importorskip("pyarrow.dataset")
    roots = []
    for idx in range(2):
        data = tmp_path / f"dir{idx}"
        data.mkdir()
        for part in range(4):
            values = list(range(part * 500, (part + 1) * 500))
            pq.write_table(
                pa.table({"x": values}), data / f"part{part}.parquet", row_group_size=100
            )
        roots.append(data)
    marker = tmp_path / "profile-called"
    command = [
        sys.executable,
        "-c",
        _PYTHON_FS_ITERABLE_SCAN,
        roots[0].as_posix(),
        roots[1].as_posix(),
        str(marker),
    ]
    result = subprocess.run(command, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    assert result.stdout.startswith("rows: 4000"), result.stdout


def _nested_result(source, *, parquet=False, **options):
    try:
        report = dp.profile(source, **options)
    except (TypeError, ValueError) as error:
        return type(error), str(error)
    doc = _strip_json_provenance(json.loads(report.to_json()))
    if parquet:
        # Parquet can rename list children and lower views to ordinary lists.
        doc["execution"].pop("engine")
        for column in doc["column_profiles"]:
            column.pop("native_type", None)
    return doc, report.findings(), report.check(unique_columns=["v"]).verdict


def test_nested_batch_boundaries_and_parquet(tmp_path):
    """Compare every serialized metric, including absence, across cuts (#1537)."""
    import pyarrow.parquet as pq

    class Tokens(pa.ExtensionType):
        def __init__(self):
            super().__init__(pa.list_(pa.int64()), "test.tokens")

        def __arrow_ext_serialize__(self):
            return b""

        @classmethod
        def __arrow_ext_deserialize__(cls, storage, serialized):
            return cls()

    lists = pa.array([[1, None], [], None, [1, None]])
    cases = {
        "list": lists,
        "large": lists.cast(pa.large_list(pa.int64())),
        "fixed": pa.array([[1, None], [2, 3], [4, 5], [1, None]], pa.list_(pa.int64(), 2)),
        "map": pa.array([[("x", 1)], [], None, [("x", 1)]], pa.map_(pa.string(), pa.int64())),
        "struct": pa.StructArray.from_arrays(
            [pa.array([1, 9, 3, 1])], names=["x"], mask=pa.array([False, True, False, False])
        ),
        "nested": pa.array([[{"x": [1]}], [], None, [{"x": [1]}]]),
        "nulls": pa.nulls(4, lists.type),
    }
    if hasattr(pa, "list_view"):
        for name, kind in [("view", pa.list_view), ("large_view", pa.large_list_view)]:
            cases[name] = pa.array(lists.to_pylist(), kind(pa.int64()))
    physical = set(cases)
    cases.update(
        {
            "dictionary": pa.DictionaryArray.from_arrays([0, 1, None, 0], lists),
            "runs": pa.RunEndEncodedArray.from_arrays(
                pa.array([2, 3, 4], pa.int32()), lists.slice(0, 3)
            ),
            "union": pa.UnionArray.from_sparse(
                pa.array([0, 1, 1, 0], pa.int8()),
                [pa.array([1, 2, 3, 1]), pa.array(["a", "b", "c", "a"])],
            ),
            "extension": pa.ExtensionArray.from_storage(Tokens(), lists),
        }
    )
    wrong = []
    for name, array in cases.items():
        table = pa.table({"v": array})
        expected = _nested_result(table)
        if not isinstance(expected[0], dict):
            wrong.append((name, "table", expected))
            continue
        batches = table.to_batches(max_chunksize=1)
        batches.insert(1, batches[0].slice(0, 0))
        for route, source in [
            ("reader", table.to_reader()),
            ("slices", pa.RecordBatchReader.from_batches(table.schema, batches)),
            ("arrays", batches),
            ("tables", (pa.Table.from_batches([batch]) for batch in batches)),
        ]:
            actual = _nested_result(source)
            if actual != expected:
                wrong.append(
                    (name, route, actual if not isinstance(actual[0], dict) else "different report")
                )
        if name in physical:
            path = tmp_path / f"{name}.parquet"
            pq.write_table(table, path)
            if _nested_result(str(path), parquet=True) != _nested_result(table, parquet=True):
                wrong.append((name, "parquet"))
    assert not wrong, wrong


def test_a_batch_only_reads_the_child_values_its_rows_refer_to():
    """Slices export the whole child, so reading all of it per batch is quadratic (#1537).

    The value no row refers to is invalid UTF-8, which a full read refuses.
    """
    offsets = pa.py_buffer(pa.array([0, 1, 2, 3], pa.int32()).buffers()[1])
    text = pa.StringArray.from_buffers(3, offsets, pa.py_buffer(b"a\xffa"))
    items = pa.StructArray.from_arrays([text], names=["x"])
    numbers = pa.array([1, 2, 1])
    columns = {
        "list": pa.ListArray.from_arrays(pa.array([0, 1, 2, 3], pa.int32()), text),
        "large": pa.LargeListArray.from_arrays(pa.array([0, 1, 2, 3], pa.int64()), items),
        "fixed": pa.FixedSizeListArray.from_arrays(text, 1),
        "map": pa.MapArray.from_arrays(pa.array([0, 1, 2, 3], pa.int32()), text, numbers),
    }
    columns["struct"] = pa.StructArray.from_arrays([columns["list"]], names=["x"])
    columns["lists"] = pa.ListArray.from_arrays(pa.array([0, 1, 2, 3], pa.int32()), columns["list"])
    wrong = []
    for name, column in columns.items():
        table = pa.table({"v": column})
        rows = [table.slice(0, 1), table.slice(2, 1)]
        clean = pa.table({"v": pa.array([column[0].as_py(), column[2].as_py()], column.type)})
        actual, expected = _nested_result(rows), _nested_result(clean)
        if actual != expected:
            wrong.append((name, actual if not isinstance(actual[0], dict) else "different report"))
        if _nested_result([table])[0] is not ValueError:
            wrong.append((name, "accepted the invalid value"))
    assert not wrong, wrong


def test_nested_stream_options():
    table = pa.table({"v": [[1], [], None, [1]], "city": ["NA", "A", "B", "NA"]})
    wrong = []
    for options in [
        {"columns": ["v"]},
        {"columns": ["city"]},
        {"max_rows": 2},
        {"null_values": ["NA"]},
        {"group_by": "city"},
        {"group_by": "v"},
        {"unique_keys": [["v"]]},
        {"value_counts": ["v"]},
        {"value_bounds": {"v": (1, 2)}},
        {"threads": 2},
    ]:
        expected = _nested_result(table, **options)
        for source in (table.to_reader(max_chunksize=1), table.to_batches(max_chunksize=1)):
            actual = _nested_result(source, **options)
            if actual != expected:
                wrong.append(
                    (
                        options,
                        type(source),
                        actual if not isinstance(actual[0], dict) else "different report",
                    )
                )
    assert not wrong, wrong


def test_token_lists_in_stored_and_rebatched_arrow_data():
    tokens = pa.array([[1, 2], [], None] * 701, pa.list_(pa.int32()))
    table = pa.table({"v": tokens})
    stored = pa.concat_tables([table.slice(0, 7), table.slice(7, 1500), table.slice(1507)])
    expected = _nested_result(table)
    wrong = []
    for name, source in [
        ("stored", stored.to_reader()),
        ("rebatched", table.to_reader(max_chunksize=1000)),
        ("arrow iterator", (table.slice(i, 1000) for i in range(0, len(table), 1000))),
    ]:
        if _nested_result(source) != expected:
            wrong.append(name)
    assert not wrong, wrong
