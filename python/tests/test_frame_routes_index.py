"""Narwhals frames, frame iterables, and TextFileReader drop pandas indexes (#1634)."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from _provenance import without_native_type

pa = pytest.importorskip("pyarrow")
pd = pytest.importorskip("pandas")
pl = pytest.importorskip("polars")
nw = pytest.importorskip("narwhals")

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


def _strip_flat(report: dp.ProfileReport) -> dict[str, Any]:
    doc = {k: v for k, v in report.to_dict().items() if k not in _FLAT_PROVENANCE_KEYS}
    if isinstance(doc.get("execution"), dict):
        doc["execution"] = {
            k: v for k, v in doc["execution"].items() if k not in _EXECUTION_TIMING_KEYS
        }
    if "columns" in doc:
        doc["columns"] = without_native_type(doc["columns"])
    return doc


def _strip_json(report: dp.ProfileReport) -> dict[str, Any]:
    doc = {k: v for k, v in json.loads(report.to_json()).items() if k not in _JSON_PROVENANCE_KEYS}
    if isinstance(doc.get("execution"), dict):
        doc["execution"] = {
            k: v for k, v in doc["execution"].items() if k not in _EXECUTION_TIMING_KEYS
        }
    if "column_profiles" in doc:
        doc["column_profiles"] = without_native_type(doc["column_profiles"])
    return doc


def _make_indexed_pandas(index_kind: str) -> Any:
    raw = {"a": [1, 2, 1, 1], "b": [10, 20, 10, 10]}
    filtered = {"a": [1, 1, 1], "b": [10, 10, 10]}
    if index_kind == "default":
        return pd.DataFrame(filtered)
    if index_kind == "filtered":
        df = pd.DataFrame(raw)
        return df[df["a"] != 2]
    if index_kind == "named":
        return pd.DataFrame(filtered, index=pd.Index([100, 200, 300], name="row_id"))
    if index_kind == "multiindex":
        idx = pd.MultiIndex.from_tuples([("x", 1), ("y", 2), ("z", 3)], names=["k1", "k2"])
        return pd.DataFrame(filtered, index=idx)
    raise ValueError(f"unknown index_kind: {index_kind}")


def test_issue_1634_routes_and_indexes_match_serialized_report(tmp_path: Path) -> None:
    """Every frame, Narwhals, iterable, and TextFileReader route drops the pandas index."""
    base_data = {"a": [1, 2, 1, 1], "b": [10, 20, 10, 10]}
    pl_filtered = pl.DataFrame(base_data).filter(pl.col("a") != 2)
    baseline = dp.profile(pd.DataFrame({"a": [1, 1, 1], "b": [10, 10, 10]}))
    want_flat = _strip_flat(baseline)
    want_json = _strip_json(baseline)

    csv_default = tmp_path / "default.csv"
    pd.DataFrame({"a": [1, 1, 1], "b": [10, 10, 10]}).to_csv(csv_default, index=False)
    csv_named = tmp_path / "named.csv"
    pd.DataFrame(
        {"a": [1, 1, 1], "b": [10, 10, 10]},
        index=pd.Index([100, 200, 300], name="row_id"),
    ).to_csv(csv_named, index=True)

    cases: list[tuple[str, str, Any]] = []
    for index_kind in ("default", "filtered", "named", "multiindex"):
        pdf = _make_indexed_pandas(index_kind)
        cases.extend(
            [
                ("pandas", index_kind, pdf),
                ("narwhals(pandas)", index_kind, nw.from_native(pdf)),
                ("pandas_iterable_list", index_kind, [pdf.iloc[:2], pdf.iloc[2:]]),
                (
                    "pandas_iterable_gen",
                    index_kind,
                    (chunk for chunk in [pdf.iloc[:2], pdf.iloc[2:]]),
                ),
                (
                    "narwhals_pandas_iterable",
                    index_kind,
                    [nw.from_native(pdf.iloc[:2]), nw.from_native(pdf.iloc[2:])],
                ),
            ]
        )

    cases.extend(
        [
            (
                "narwhals(pandas)_filtered_expr",
                "filtered",
                nw.from_native(pd.DataFrame(base_data)).filter(nw.col("a") != 2),
            ),
            ("polars", "default", pl_filtered),
            (
                "narwhals(polars)",
                "filtered",
                nw.from_native(pl.DataFrame(base_data)).filter(nw.col("a") != 2),
            ),
            ("polars_iterable_list", "default", [pl_filtered.slice(0, 2), pl_filtered.slice(2)]),
            (
                "polars_iterable_gen",
                "default",
                (chunk for chunk in [pl_filtered.slice(0, 2), pl_filtered.slice(2)]),
            ),
            ("text_file_reader", "default", pd.read_csv(csv_default, chunksize=2)),
            ("text_file_reader", "named", pd.read_csv(csv_named, index_col="row_id", chunksize=2)),
        ]
    )

    wrong: list[str] = []
    for route, case, source in cases:
        report = dp.profile(source)
        if list(report) != ["a", "b"]:
            wrong.append(f"({route}, {case}): columns {list(report)} != ['a', 'b']")
        verdict = report.check(max_duplicate_rows=0).verdict
        if verdict != "fail":
            wrong.append(f"({route}, {case}): max_duplicate_rows=0 verdict {verdict!r} != 'fail'")
        if _strip_flat(report) != want_flat:
            wrong.append(f"({route}, {case}): to_dict() mismatch")
        if _strip_json(report) != want_json:
            wrong.append(f"({route}, {case}): to_json() mismatch")

    assert not wrong, "\n".join(wrong)


def test_narwhals_provenance_and_other_backends() -> None:
    """Narwhals over pandas/polars matches native provenance; other backends keep their route."""
    data = {"a": [1, 1, 2], "b": [10, 10, 20]}
    pdf = pd.DataFrame(data, index=pd.Index([5, 6, 7], name="idx"))
    pldf = pl.DataFrame(data)
    patbl = pa.table(data)

    r_pd = dp.profile(pdf)
    r_nw_pd = dp.profile(nw.from_native(pdf))
    r_pl = dp.profile(pldf)
    r_nw_pl = dp.profile(nw.from_native(pldf))
    r_nw_pa = dp.profile(nw.from_native(patbl))

    wrong: list[str] = []
    for label, got, want in (
        ("narwhals(pandas)", r_nw_pd, r_pd),
        ("narwhals(polars)", r_nw_pl, r_pl),
    ):
        got_prov = (got.source_type, got.to_dict().get("source_library"))
        want_prov = (want.source_type, want.to_dict().get("source_library"))
        if got_prov != want_prov:
            wrong.append(f"{label}: provenance {got_prov} != {want_prov}")
        got_nt = [c.native_type for c in got.column_profiles.values()]
        want_nt = [c.native_type for c in want.column_profiles.values()]
        if got_nt != want_nt:
            wrong.append(f"{label}: native_type {got_nt} != {want_nt}")

    if r_nw_pa.source_type != "stream" or list(r_nw_pa) != ["a", "b"]:
        wrong.append(f"narwhals(pyarrow): {(r_nw_pa.source_type, list(r_nw_pa))}")

    assert not wrong, "\n".join(wrong)

    # Narwhals LazyFrame keeps its explicit TypeError hint.
    with pytest.raises(TypeError, match=r"Narwhals lazy frame") as excinfo:
        dp.profile(nw.from_native(pldf.lazy()))
    assert ".collect()" in str(excinfo.value)
    assert ".to_native()" in str(excinfo.value)


def test_mixed_object_column_across_pandas_narwhals_and_iterables() -> None:
    """Mixed object columns match across pandas, Narwhals(pandas), and frame iterables (#1645)."""
    index = pd.Index([10, 20, 30, 40], name="row_id")
    base = pd.DataFrame(
        {
            "id": [1, 2, 1, 2],
            "mixed": pd.Series([10, "x", 10, "x"], dtype=object, index=index),
        },
        index=index,
    )
    assert base["mixed"].tolist() == [10, "x", 10, "x"]
    baseline = dp.profile(base)
    want_flat = _strip_flat(baseline)
    want_json = _strip_json(baseline)
    want_nt = [c.native_type for c in baseline.column_profiles.values()]

    wrong: list[str] = []
    for route, source in (
        ("pandas", base),
        ("narwhals(pandas)", nw.from_native(base)),
        ("pandas_iterable_list", [base.iloc[:2], base.iloc[2:]]),
        ("pandas_iterable_gen", (chunk for chunk in [base.iloc[:2], base.iloc[2:]])),
        (
            "narwhals_pandas_iterable",
            [nw.from_native(base.iloc[:2]), nw.from_native(base.iloc[2:])],
        ),
    ):
        report = dp.profile(source)
        if list(report) != ["id", "mixed"]:
            wrong.append(f"{route}: columns {list(report)} != ['id', 'mixed']")
        if report.check(max_duplicate_rows=0).verdict != "fail":
            wrong.append(f"{route}: max_duplicate_rows=0 did not fail")
        if [c.native_type for c in report.column_profiles.values()] != want_nt:
            wrong.append(f"{route}: native_type mismatch")
        if _strip_flat(report) != want_flat:
            wrong.append(f"{route}: to_dict() mismatch")
        if _strip_json(report) != want_json:
            wrong.append(f"{route}: to_json() mismatch")
    assert not wrong, "\n".join(wrong)


def test_frame_iterables_preserve_typed_cells_instead_of_counting_them_as_text() -> None:
    """Typed numbers and booleans among text keep their markers across frame iterables (#1645)."""
    numbers = pd.DataFrame({"x": [Decimal("1.100"), Decimal("27.977"), Decimal("519.779"), "bad"]})
    num_ref = dp.profile(numbers)
    num_iter = dp.profile([numbers])
    assert num_ref.to_dict()["columns"][0]["dot_grouped_count"] == 0
    assert num_iter.to_dict()["columns"][0]["dot_grouped_count"] == 0
    assert _strip_flat(num_iter) == _strip_flat(num_ref)
    assert _strip_json(num_iter) == _strip_json(num_ref)
    assert num_iter["x"].native_type == num_ref["x"].native_type

    booleans = pd.DataFrame({"b": [True, "true", "x", "y"]})
    bool_ref = dp.profile(booleans, null_values=["true"])
    bool_iter = dp.profile([booleans], null_values=["true"])
    assert bool_ref["b"].null_count == 1
    assert bool_iter["b"].null_count == 1
    assert _strip_flat(bool_iter) == _strip_flat(bool_ref)
    assert _strip_json(bool_iter) == _strip_json(bool_ref)
    assert bool_iter["b"].native_type == bool_ref["b"].native_type


def test_list_column_across_frames_narwhals_and_iterables() -> None:
    """List columns profile identically on pandas/polars/Narwhals; iterables match stream rules."""
    idx = pd.MultiIndex.from_tuples([("a", 1), ("b", 2), ("c", 3)], names=["k1", "k2"])
    pdf = pd.DataFrame(
        {"id": [1, 2, 1], "tags": pd.Series([[1, 2], [3], [1, 2]], index=idx, dtype=object)},
        index=idx,
    )
    pldf = pl.DataFrame({"id": [1, 2, 1], "tags": [[1, 2], [3], [1, 2]]})

    baseline = dp.profile(pdf)
    want_flat = _strip_flat(baseline)
    want_json = _strip_json(baseline)

    wrong: list[str] = []
    for route, source in (
        ("pandas", pdf),
        ("narwhals(pandas)", nw.from_native(pdf)),
        ("polars", pldf),
        ("narwhals(polars)", nw.from_native(pldf)),
    ):
        report = dp.profile(source)
        if list(report) != ["id", "tags"]:
            wrong.append(f"{route}: columns {list(report)} != ['id', 'tags']")
        if report["tags"].data_type != "nested":
            wrong.append(f"{route}: tags data_type {report['tags'].data_type!r} != 'nested'")
        if report.check(max_duplicate_rows=0).verdict != "fail":
            wrong.append(f"{route}: max_duplicate_rows=0 did not fail")
        if _strip_flat(report) != want_flat:
            wrong.append(f"{route}: to_dict() mismatch")
        if _strip_json(report) != want_json:
            wrong.append(f"{route}: to_json() mismatch")

    # Frame iterables follow the Arrow stream rule for nested columns: reject
    # nested columns unless projected out to flat columns.
    for route, source in (
        ("pandas_iterable", [pdf.iloc[:2], pdf.iloc[2:]]),
        ("polars_iterable", [pldf.slice(0, 2), pldf.slice(2)]),
    ):
        try:
            dp.profile(source)
        except TypeError as exc:
            if "tags" not in str(exc):
                wrong.append(f"{route}: TypeError did not name 'tags': {exc}")
        else:
            wrong.append(f"{route}: unexpectedly accepted nested column on stream route")

    proj_ref = _strip_flat(dp.profile(pdf, columns=["id"]))
    for route, source in (
        ("pandas_iterable_proj", [pdf.iloc[:2], pdf.iloc[2:]]),
        ("polars_iterable_proj", [pldf.slice(0, 2), pldf.slice(2)]),
    ):
        report = dp.profile(source, columns=["id"])
        if _strip_flat(report) != proj_ref:
            wrong.append(f"{route}: projected to_dict() mismatch")

    assert not wrong, "\n".join(wrong)


def test_pandas_iterable_and_text_file_reader_stay_lazy(tmp_path: Path) -> None:
    """Pandas iterables and TextFileReader pull only as many chunks as max_rows needs."""
    pulled = 0

    def chunks():
        nonlocal pulled
        for i in range(5):
            pulled += 1
            yield pd.DataFrame(
                {"a": [i, i], "b": [10, 10]},
                index=pd.Index([i * 10, i * 10 + 1], name="row_id"),
            )

    # Invalid stream control must fail before pulling chunk 0.
    with pytest.raises(ValueError):
        dp.profile(chunks(), memory_limit_mb=64)
    assert pulled == 0

    report = dp.profile(chunks(), max_rows=3)
    assert list(report) == ["a", "b"]
    assert report.rows == 3
    assert pulled == 2
    assert report.truncation_reason is not None

    csv_path = tmp_path / "chunked.csv"
    pd.DataFrame({"a": [1, 1, 2, 2, 3, 3], "b": [10] * 6}).to_csv(csv_path, index=False)
    with pd.read_csv(csv_path, chunksize=2) as reader:
        capped = dp.profile(reader, max_rows=3)
    assert list(capped) == ["a", "b"]
    assert capped.rows == 3
    assert capped.truncation_reason is not None
