"""Guards for the single Rust flat-summary decoder (#1246)."""

from __future__ import annotations

import copy
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from dataprof import _dataprof

FIXTURES = Path(__file__).resolve().parents[2] / "tests" / "fixtures"
LEGACY_0_11 = json.loads((FIXTURES / "legacy_0_11_non_ascii.summary.json").read_text("utf-8"))
STRUCT_0_14_1 = json.loads(
    (FIXTURES / "release_baselines" / "struct-0.14.1.flat.report.json").read_text("utf-8")
)
PRE_0_10: dict[str, Any] = {
    "source": "old.csv",
    "columns": [
        {
            "name": "a",
            "data_type": "integer",
            "total_count": 5,
            "null_count": 0,
        }
    ],
    "execution": {"rows_processed": 5},
}

RICH_CSV = (
    b"id,amount,created,updated,email,flag,city\n"
    b"1,10.50,2024-01-01,2024-01-02,a@example.com,true,Roma\n"
    b"2,20.50,2024-01-03,2024-01-04,b@example.com,false,Milano\n"
    b"3,30.50,2024-01-05,2024-01-06,c@example.com,true,Napoli\n"
)


@pytest.fixture(scope="module")
def rich_report() -> dp.ProfileReport:
    return dp.profile(
        RICH_CSV,
        format="csv",
        encoding="utf-8",
        positive_columns=["amount"],
        identifier_columns=["id"],
        temporal_pairs=[("created", "updated")],
        unique_keys=[["id", "city"]],
        source_version="v1",
    )


def _mutate_at(doc: dict[str, Any], path: tuple[str | int, ...], op: str) -> bool:
    cur: Any = doc
    for seg in path[:-1]:
        if isinstance(seg, int):
            if not isinstance(cur, list) or seg >= len(cur):
                return False
            cur = cur[seg]
        else:
            if not isinstance(cur, dict) or seg not in cur:
                return False
            cur = cur[seg]
    if not isinstance(cur, dict):
        return False
    key = path[-1]
    assert isinstance(key, str)
    if op == "drop":
        cur.pop(key, None)
    elif op == "null":
        cur[key] = None
    elif op == "wrong_type":
        existing = cur.get(key)
        if isinstance(existing, bool):
            cur[key] = "not-a-bool"
        elif isinstance(existing, str):
            cur[key] = 12345
        elif isinstance(existing, int | float):
            cur[key] = "not-a-number"
        elif isinstance(existing, list):
            cur[key] = {"not": "a-list"}
        elif isinstance(existing, dict):
            cur[key] = ["not", "a-dict"]
        else:
            cur[key] = {"unexpected": [1, 2, 3]}
    else:
        raise AssertionError(op)
    return True


_MATRIX_FIELDS: tuple[tuple[str | int, ...], ...] = (
    ("schema_version",),
    ("source",),
    ("source_type",),
    ("source_format",),
    ("columns_declared",),
    ("execution",),
    ("execution", "engine"),
    ("execution", "recovery_events"),
    ("execution", "rows_processed"),
    ("execution", "columns_detected"),
    ("execution", "scan_time_ms"),
    ("execution", "source_exhausted"),
    ("execution", "truncation_reason"),
    ("execution", "bytes_consumed"),
    ("execution", "throughput_rows_sec"),
    ("execution", "memory_peak_mb"),
    ("execution", "error_count"),
    ("execution", "ragged_row_count"),
    ("execution", "unterminated_quote"),
    ("execution", "nested_records"),
    ("execution", "sampling_applied"),
    ("execution", "sampling_ratio"),
    ("execution", "sampled_row_ranges"),
    ("columns",),
    ("columns", 0, "name"),
    ("columns", 0, "data_type"),
    ("columns", 0, "total_count"),
    ("columns", 0, "null_count"),
    ("columns", 0, "fingerprint"),
    ("columns", 0, "null_percentage"),
    ("columns", 0, "unique_count"),
    ("columns", 0, "unique_count_is_approximate"),
    ("columns", 0, "uniqueness_ratio"),
    ("columns", 0, "invalid_count"),
    ("columns", 0, "type_homogeneity"),
    ("columns", 0, "locale_number_count"),
    ("columns", 0, "zero_padded_count"),
    ("columns", 0, "numeric_date_count"),
    ("columns", 0, "numeric_date_form"),
    ("columns", 0, "pattern_values_checked"),
    ("columns", 0, "native_type"),
    ("columns", 0, "stats"),
    ("columns", 0, "patterns"),
    ("quality",),
    ("quality", "overall_score"),
    ("quality", "assessed_dimensions"),
    ("quality", "dimension_scores"),
    ("quality", "low_sample_warning"),
    ("quality", "exact_dimensions"),
    ("quality", "sampled_dimensions"),
    ("quality", "diagnostic_sampled_dimensions"),
    ("quality", "score_bounds"),
    ("quality", "columns_without_value_checks"),
    ("quality", "score_weights"),
    ("quality", "completeness"),
    ("quality", "consistency"),
    ("quality", "uniqueness"),
    ("quality", "accuracy"),
    ("quality", "timeliness"),
    ("quality", "validity"),
    ("quality", "precision"),
    ("quality_status",),
    ("semantic_hint_bindings",),
    ("metric_semantics",),
    ("struct_parent_null_columns",),
    ("analysis_settings",),
    ("composite_keys",),
    ("generator",),
    ("source_identity",),
    ("csv_metadata",),
)


_COUNTS = (("columns", 0, "total_count"), ("columns", 0, "null_count"))


def test_from_dict_findings_compare_and_check_agree_across_shapes(
    rich_report: dp.ProfileReport,
) -> None:
    """Drop, null, and wrong-type every known field across current and legacy shapes.

    `from_dict()`, `findings()`, `compare()`, and baseline `check()` must agree on
    whether each mutated document is readable.
    """
    shapes = (
        ("current", rich_report.to_dict()),
        ("legacy_0_11", LEGACY_0_11),
        ("struct_0_14_1", STRUCT_0_14_1),
        ("pre_0_10", PRE_0_10),
    )

    disagreements: list[str] = []
    for shape_name, base in shapes:
        for field in _MATRIX_FIELDS:
            for op in ("drop", "null", "wrong_type"):
                doc = copy.deepcopy(base)
                if not _mutate_at(doc, field, op):
                    continue
                # Rust's reader of the JSON form must give the same answer.
                try:
                    _dataprof.report_delta_json(json.dumps(doc), rich_report._delta_input())
                    raw_error = None
                except ValueError as exc:
                    raw_error = exc
                try:
                    loaded = dp.ProfileReport.from_dict(doc)
                except ValueError:
                    if raw_error is None:
                        disagreements.append(
                            f"{shape_name} {field} ({op}): from_dict refused, delta accepted"
                        )
                    continue
                if raw_error is not None:
                    disagreements.append(
                        f"{shape_name} {field} ({op}): from_dict accepted, delta raised {raw_error}"
                    )

                # Once from_dict() succeeds, findings(), compare(), and baseline check()
                # must all succeed without raising.
                for surface, fn in (
                    # A column without its counts is refused by findings() alone.
                    *(() if field in _COUNTS else (("findings", lambda r=loaded: r.findings()),)),
                    ("compare", lambda r=loaded: r.compare(rich_report)),
                    (
                        "check(baseline=...)",
                        lambda r=loaded: rich_report.check(baseline=r, max_row_count_drop=50),
                    ),
                ):
                    try:
                        fn()
                    except Exception as exc:
                        disagreements.append(
                            f"{shape_name} {field} ({op}): from_dict accepted, "
                            f"{surface} raised {exc!r}"
                        )
    assert not disagreements, "\n".join(disagreements)


def test_csv_summary_without_csv_metadata_marks_delimiter_findings_unrecorded(
    rich_report: dp.ProfileReport,
) -> None:
    """CSV flat summary without csv_metadata lists delimiter rules as unrecorded (#1246)."""
    summary = rich_report.to_dict()
    del summary["csv_metadata"]
    loaded = dp.ProfileReport.from_dict(summary)
    not_eval = {(entry["code"], entry["reason"]) for entry in loaded.findings().not_evaluated}
    assert ("delimiter_ambiguous", "unrecorded") in not_eval
    assert ("header_not_split", "unrecorded") in not_eval

    # Older summary with no source_format keeps existing behaviour (neither listed).
    del summary["source_format"]
    older = dp.ProfileReport.from_dict(summary)
    older_codes = {entry["code"] for entry in older.findings().not_evaluated}
    assert "delimiter_ambiguous" not in older_codes
    assert "header_not_split" not in older_codes


@pytest.mark.parametrize(
    ("path", "list_value"),
    [
        (("generator",), ["0.15.1", None, False]),
        (("source_identity",), ["v1", None, None]),
        (("csv_metadata",), [",", None, None]),
        (("metric_semantics",), []),
        (("analysis_settings",), ["none", {"selection": "all"}]),
        (("quality", "score_weights"), [0.25, 0.2, 0.15, 0.15, 0.1, 0.1, 0.05]),
        (("quality", "completeness"), [0.0, 100.0, [], 10, None]),
        (("columns", 0, "type_homogeneity"), [3, 0, 0, 0]),
    ],
)
def test_json_list_in_place_of_struct_is_refused(
    rich_report: dp.ProfileReport, path: tuple[str | int, ...], list_value: list[Any]
) -> None:
    """A JSON list in place of an object is refused for structs in flat summaries."""
    summary = rich_report.to_dict()
    cur: Any = summary
    for seg in path[:-1]:
        cur = cur[seg]
    cur[path[-1]] = list_value
    with pytest.raises(ValueError, match=r"^from_dict\(\): "):
        dp.ProfileReport.from_dict(summary)


def test_json_list_in_place_of_struct_is_refused_in_canonical_document(
    rich_report: dp.ProfileReport,
) -> None:
    """Canonical ProfileReport shares object-only struct decoding."""
    canonical = json.loads(rich_report.to_json())
    canonical["generator"] = ["0.15.1", None, False]
    with pytest.raises(ValueError):
        dp.ProfileReport.from_dict(canonical)
    with pytest.raises(ValueError):
        dp.ProfileReport.from_json(json.dumps(canonical))


@pytest.mark.parametrize("op", ["drop", "null"])
def test_omitted_or_null_violation_counters_with_positive_checked_are_refused(
    rich_report: dp.ProfileReport, op: str
) -> None:
    """rule_violating_values / invalid_date_values must not default to 0 when *_checked > 0."""
    for dim, checked_key, failing_key in (
        ("accuracy", "rule_values_checked", "rule_violating_values"),
        ("timeliness", "date_values_checked", "invalid_date_values"),
    ):
        flat = rich_report.to_dict()
        block = flat["quality"][dim]
        block[checked_key] = 3
        if op == "drop":
            block.pop(failing_key, None)
        else:
            block[failing_key] = None
        with pytest.raises(ValueError):
            dp.ProfileReport.from_dict(flat)

        canon = json.loads(rich_report.to_json())
        c_block = canon["quality"]["metrics"][dim]
        c_block[checked_key] = 3
        if op == "drop":
            c_block.pop(failing_key, None)
        else:
            c_block[failing_key] = None
        with pytest.raises(ValueError):
            dp.ProfileReport.from_dict(canon)

    # Omitting with *_checked == 0 remains readable for legacy summaries.
    for dim, checked_key, failing_key in (
        ("accuracy", "rule_values_checked", "rule_violating_values"),
        ("timeliness", "date_values_checked", "invalid_date_values"),
    ):
        flat = rich_report.to_dict()
        block = flat["quality"][dim]
        block[checked_key] = 0
        block.pop(failing_key, None)
        loaded = dp.ProfileReport.from_dict(flat)
        # The export says the counter was not recorded, never zero.
        assert failing_key not in getattr(loaded.quality, dim)


def test_python_dict_edge_cases_never_panic_or_silently_coerce(
    rich_report: dp.ProfileReport,
) -> None:
    """NaN/Inf, non-string keys, tuples, huge ints, numpy scalars, and deep/cyclic dicts."""
    base = rich_report.to_dict()

    # Non-finite floats
    for bad_float in (float("nan"), float("inf"), float("-inf")):
        doc = copy.deepcopy(base)
        doc["quality"]["overall_score"] = bad_float
        with pytest.raises(ValueError, match=r"quality\.overall_score"):
            dp.ProfileReport.from_dict(doc)

    # Non-string keys
    for place in (
        lambda d: d["quality"].__setitem__("dimension_scores", {1: 90.0}),
        lambda d: d["columns"][2]["stats"].__setitem__("year_distribution", {2024: 3}),
        lambda d: d["generator"].__setitem__(1, "extra"),
    ):
        doc = copy.deepcopy(base)
        place(doc)
        with pytest.raises(ValueError):
            dp.ProfileReport.from_dict(doc)

    # Tuples where lists are expected
    for place in (
        lambda d: d.__setitem__("columns", tuple(d["columns"])),
        lambda d: d["quality"].__setitem__(
            "assessed_dimensions", tuple(d["quality"]["assessed_dimensions"])
        ),
        lambda d: d.__setitem__("struct_parent_null_columns", ("a",)),
    ):
        doc = copy.deepcopy(base)
        place(doc)
        with pytest.raises(ValueError):
            dp.ProfileReport.from_dict(doc)

    # Huge integers out of range -> ValueError (never OverflowError)
    for huge in (10**309, -(10**309)):
        doc = copy.deepcopy(base)
        doc["quality"]["overall_score"] = huge
        with pytest.raises(ValueError):
            dp.ProfileReport.from_dict(doc)
    doc = copy.deepcopy(base)
    doc["execution"]["rows_processed"] = 2**128
    with pytest.raises(ValueError):
        dp.ProfileReport.from_dict(doc)

    # Integers past 2^53 keep exact digits in to_dict()
    big = 2**53 + 1
    doc = copy.deepcopy(base)
    doc["execution"]["rows_processed"] = big
    doc["columns"][0]["total_count"] = big
    out = dp.ProfileReport.from_dict(doc).to_dict()
    assert out["execution"]["rows_processed"] == big
    assert type(out["execution"]["rows_processed"]) is int
    assert out["columns"][0]["total_count"] == big
    assert type(out["columns"][0]["total_count"]) is int

    # Numpy scalars (when numpy is installed)
    np = pytest.importorskip("numpy")
    doc_np_float = copy.deepcopy(base)
    doc_np_float["quality"]["overall_score"] = np.float64(99.5)
    assert dp.ProfileReport.from_dict(doc_np_float).quality_score == 99.5

    for bad_np in (np.int64(5), np.bool_(True), np.float32(1.5)):
        doc_np = copy.deepcopy(base)
        doc_np["execution"]["rows_processed"] = bad_np
        with pytest.raises(ValueError):
            dp.ProfileReport.from_dict(doc_np)


def test_caller_dict_is_never_mutated_or_aliased(rich_report: dp.ProfileReport) -> None:
    """Mutating the input dict or the returned report containers cannot affect each other."""
    original = rich_report.to_dict()
    snapshot = copy.deepcopy(original)
    loaded = dp.ProfileReport.from_dict(original)

    assert original == snapshot

    # Mutate input dict after loading
    original["source"] = "mutated"
    original["columns"][0]["name"] = "mutated"
    original["quality"]["assessed_dimensions"].append("mutated")
    assert loaded.source == snapshot["source"]
    assert loaded.profiles[0].name == snapshot["columns"][0]["name"]
    assert loaded.quality is not None
    assert "mutated" not in loaded.quality.assessed_dimensions()

    # Mutate returned dicts/lists from report accessors
    loaded.quality.assessed_dimensions().append("tampered")
    assert "tampered" not in loaded.quality.assessed_dimensions()


def test_removed_binding_helpers_are_absent() -> None:
    """Dead flat-summary binding helpers were removed (#1246)."""
    for name in (
        "decode_null_tokens_json",
        "findings_from_input_json",
        "summary_unlisted_components",
    ):
        assert not hasattr(_dataprof, name), f"_dataprof.{name} should have been removed"


OLD_SUMMARY: dict[str, Any] = {
    # A 0.9 summary: its quality blocks predate the `*_checked` counters.
    "source": "old.csv",
    "columns": [{"name": "a", "data_type": "integer", "total_count": 5, "null_count": 0}],
    "execution": {"rows_processed": 5, "source_exhausted": True},
    "quality": {
        "overall_score": 90.0,
        "completeness": {
            "missing_values_ratio": 0.0,
            "complete_records_ratio": 100.0,
            "null_columns": [],
        },
        "consistency": {
            "data_type_consistency": 100.0,
            "format_violations": 0,
            "encoding_issues": 0,
        },
        "uniqueness": {
            "duplicate_rows": 0,
            "key_uniqueness": None,
            "high_cardinality_warning": False,
        },
        "accuracy": {
            "outlier_ratio": 0.0,
            "range_violations": 0,
            "negative_values_in_positive": 0,
        },
        "timeliness": {
            "future_dates_count": 0,
            "stale_data_ratio": 0.0,
            "temporal_violations": 0,
        },
    },
}


def test_an_export_does_not_record_counters_the_summary_did_not() -> None:
    report = dp.ProfileReport.from_dict(OLD_SUMMARY)
    exported = report.to_dict()["quality"]
    for block in ("completeness", "consistency", "uniqueness", "accuracy", "timeliness"):
        assert exported[block] == OLD_SUMMARY["quality"][block], block
    assert report.quality is not None
    assert report.quality.completeness is not None
    assert "total_cells" not in report.quality.completeness


def _without(document: Any, path: tuple[Any, ...]) -> Any:
    copied = copy.deepcopy(document)
    parent = copied
    for key in path[:-1]:
        parent = parent[key]
    del parent[path[-1]]
    return copied


def _paths(value: Any, prefix: tuple[Any, ...] = ()) -> Iterator[tuple[Any, ...]]:
    entries = value.items() if isinstance(value, dict) else enumerate(value)
    for key, item in entries:
        yield (*prefix, key)
        if isinstance(item, (dict, list)):
            yield from _paths(item, (*prefix, key))


def test_a_loaded_summary_is_readable_after_it_is_written_back() -> None:
    """Whatever field a summary lacks, `to_dict()` of it loads again."""
    current = dp.profile({"e": ["a@x.it", "b@x.it"], "n": [1, 2.5]}).to_dict()
    unreadable, accepted = {}, 0
    for name, document in (("current", current), ("old", OLD_SUMMARY)):
        for path in _paths(document):
            try:
                report = dp.ProfileReport.from_dict(_without(document, path))
            except ValueError:
                continue
            accepted += 1
            try:
                dp.ProfileReport.from_dict(report.to_dict())
            except ValueError as error:
                unreadable[name, path] = str(error)
    assert unreadable == {}
    assert accepted > 50


@pytest.mark.parametrize("field", ["total_count", "null_count"])
def test_findings_refuse_a_column_without_its_counts(field: str) -> None:
    summary = dp.profile({"a": [1, None]}).to_dict()
    del summary["columns"][0][field]
    report = dp.ProfileReport.from_dict(summary)
    with pytest.raises(ValueError, match=rf"findings\(\): .*'{field}' for column 'a'"):
        report.findings()


@pytest.mark.parametrize(
    "field", ["regex", "match_count", "match_percentage", "category", "confidence"]
)
def test_a_pattern_without_a_field_is_refused_rather_than_defaulted(field: str) -> None:
    summary = dp.profile({"e": ["a@x.it", "b@x.it"]}).to_dict()
    del summary["columns"][0]["patterns"][0][field]
    with pytest.raises(ValueError, match=rf"patterns\[0\]\.{field}"):
        dp.ProfileReport.from_dict(summary)


@pytest.mark.parametrize("links", [1, 2])
def test_an_unknown_field_loads_whatever_it_holds(
    rich_report: dp.ProfileReport, links: int
) -> None:
    """The contract ignores unknown fields, so neither depth nor a cycle refuses one."""
    base = rich_report.to_dict()
    deep: Any = 0
    for _ in range(300):
        deep = {"a": deep}
    document = copy.deepcopy(base)
    document["added_later"] = deep
    assert dp.ProfileReport.from_dict(document).to_dict() == base

    cyclic = copy.deepcopy(base)
    for link in range(links):
        cyclic[f"self_{link}"] = cyclic
    assert dp.ProfileReport.from_dict(cyclic).to_dict() == base

    # A field the reader uses is still refused, with its path.
    document = copy.deepcopy(base)
    document["columns"][0]["name"] = deep
    with pytest.raises(ValueError, match=r"columns\[0\]\.name"):
        dp.ProfileReport.from_dict(document)


def _numeric_column(document: dict[str, Any]) -> dict[str, Any]:
    return next(c for c in document["columns"] if "quartiles" in c.get("stats", {}))


@pytest.mark.parametrize("quartile", ["q1", "q2", "q3"])
@pytest.mark.parametrize("absent", [True, False])
def test_describe_reads_a_summary_with_an_unrecorded_quartile(quartile: str, absent: bool) -> None:
    document = dp.profile({"a": list(range(50))}).to_dict()
    quartiles = _numeric_column(document)["stats"]["quartiles"]
    if absent:
        del quartiles[quartile]
    else:
        quartiles[quartile] = None
    report = dp.ProfileReport.from_dict(document)
    row = {"q1": "25%", "q2": "50%", "q3": "75%"}[quartile]
    described = report.describe()
    value = described["a"][row] if isinstance(described, dict) else described.loc[row, "a"]
    assert value is None or value != value
    dp.ProfileReport.from_dict(report.to_dict()).describe()


def test_statistics_recorded_without_a_minimum_survive_a_write_back() -> None:
    """compare() reads the decoded summary, so an export must hold what it read."""
    document = dp.profile({"a": list(range(50))}).to_dict()
    del _numeric_column(document)["stats"]["min"]
    report = dp.ProfileReport.from_dict(document)
    reloaded = dp.ProfileReport.from_dict(report.to_dict())
    other = dp.profile({"a": list(range(60))})
    assert report.to_dict() == document
    assert reloaded.compare(other) == report.compare(other)


def test_a_subclass_constructor_needs_only_the_report(rich_report: dp.ProfileReport) -> None:
    class Wrapped(dp.ProfileReport):
        def __init__(self, report: Any) -> None:
            super().__init__(report)

    base = rich_report.to_dict()
    loaded = Wrapped.from_dict(base)
    assert loaded.to_dict() == base
    assert loaded.findings().to_dict() == dp.ProfileReport.from_dict(base).findings().to_dict()


class _Unprintable:
    def __repr__(self) -> str:
        raise RuntimeError("no repr")


@pytest.mark.parametrize(
    "value",
    [_Unprintable(), chr(0xD800), {chr(0xD800): 1}, 10**5000],
    ids=["no_repr", "surrogate", "surrogate_key", "integer_past_the_digit_limit"],
)
def test_a_value_rust_cannot_hold_is_refused_only_where_it_is_read(
    rich_report: dp.ProfileReport, value: Any
) -> None:
    base = rich_report.to_dict()
    document = copy.deepcopy(base)
    document["added_later"] = value
    assert dp.ProfileReport.from_dict(document).to_dict() == base

    document = copy.deepcopy(base)
    document["columns"][0]["name"] = value
    with pytest.raises(ValueError, match=r"columns\[0\]\.name"):
        dp.ProfileReport.from_dict(document)


def test_open_dimensions_survive_an_export(rich_report: dp.ProfileReport) -> None:
    """A dimension the sample left open keeps the overall score open (#1304)."""
    bounds = {
        "confidence_level": 0.95,
        "overall_score": None,
        "dimension_scores": {},
        "open_dimensions": ["validity"],
    }
    flat = rich_report.to_dict()
    flat["quality"]["score_bounds"] = bounds
    native = json.loads(rich_report.to_json())
    native["quality"]["score_bounds"] = bounds
    for document in (flat, native):
        loaded = dp.ProfileReport.from_dict(document)
        exported = loaded.to_dict()
        assert exported["quality"]["score_bounds"] == bounds
        again = dp.ProfileReport.from_dict(exported)
        before, after = (r.compare(rich_report)["quality_score"] for r in (loaded, again))
        assert after == before


@pytest.mark.parametrize("text", ["bad-decimal", "", "nan", "inf", "1_0", "1.5.2"])
def test_an_exact_statistic_that_is_not_a_decimal_is_refused(text: str) -> None:
    document = dp.profile({"a": list(range(50))}).to_dict()
    stats = _numeric_column(document)["stats"]
    for accepted in ("2.5", "-3", "1e5"):
        stats["exact"] = {"max": accepted}
        dp.ProfileReport.from_dict(document).to_dict()
    stats["exact"] = {"max": text}
    with pytest.raises(ValueError, match=r"columns\[0\]\.stats\.exact\.max"):
        dp.ProfileReport.from_dict(document)
