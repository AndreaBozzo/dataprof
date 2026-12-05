"""Baseline null drift across the Arrow struct parent-mask change (#1498)."""

from __future__ import annotations

import json
from pathlib import Path

import dataprof as dp
import pytest
from dataprof import interop
from jsonschema import Draft202012Validator

pa = pytest.importorskip("pyarrow")

CORPUS = Path(__file__).parents[2] / "tests/fixtures/release_baselines"
DEFINITION = "struct_parent_nulls"
REASON = {"reason": "definition_not_comparable", "definition": DEFINITION}


def _equal(wrong, label, got, want):
    if got != want:
        wrong.append(f"{label}: got {got!r}, expected {want!r}")


def _drift(wrong, label, baseline, current, *, affected, scores_and_fingerprints=True):
    rules = {
        "max_null_count_increase": {"*": 0, "v": 0} if "v" in current else 0,
        "max_null_percentage_increase": 0,
    }
    if scores_and_fingerprints:
        rules.update(
            max_quality_score_drop=0,
            max_dimension_score_drops={"completeness": 0},
            max_distinct_drop={"v": 0},
            forbid_value_changes=["v"],
        )
    result = current.check(baseline=baseline, **rules)
    _equal(wrong, f"{label}/verdict", result.verdict, "inconclusive" if affected else "pass")
    delta = baseline.compare(current)
    common = delta["schema"]["common"]
    _equal(
        wrong,
        f"{label}/check count",
        len(result.checks),
        2 * len(common) + (4 if scores_and_fingerprints else 0),
    )
    for check in result.checks:
        subject = f"{label}/{check.code} {check.column or check.dimension}"
        suppressed = affected and check.column in (None, "v")
        _equal(wrong, subject, check.status, "not_evaluated" if suppressed else "passed")
        _equal(wrong, f"{subject}/reason", check.reason, REASON if suppressed else None)
        if suppressed:
            _equal(wrong, f"{subject}/change", (check.baseline or {}).get("change"), None)

    for name in common:
        column = delta["columns"][name]
        want = None if affected and name == "v" else 0
        _equal(
            wrong, f"{label}/{name} count delta", column["statistics"]["null_count"]["delta"], want
        )
        _equal(wrong, f"{label}/{name} percentage delta", column["null_pct_delta"], want)
    if scores_and_fingerprints:
        want = None if affected else 0
        _equal(wrong, f"{label}/overall delta", delta["quality_score"]["abs"], want)
        _equal(
            wrong, f"{label}/completeness delta", delta["dimensions"]["completeness"]["abs"], want
        )
        _equal(
            wrong,
            f"{label}/fingerprint delta",
            delta["columns"]["v"]["fingerprint_changed"],
            None if affected else False,
        )
    if affected:
        _equal(
            wrong, f"{label}/baseline diagnostics", (result.baseline or {}).get("diagnostics"), []
        )
        reverse = current.compare(baseline)["columns"]["v"]
        _equal(
            wrong,
            f"{label}/reverse count delta",
            reverse["statistics"]["null_count"]["delta"],
            None,
        )
    if scores_and_fingerprints:
        _equal(
            wrong,
            f"{label}/distinct count delta",
            delta["columns"]["v"]["statistics"]["unique_count"]["delta"],
            None if affected else 0,
        )


def test_struct_null_drift_respects_baseline_definitions(tmp_path):
    wrong = []
    schema_path = CORPUS.parents[2] / "docs/schema/profile-report.v1.schema.json"
    validator = Draft202012Validator(json.loads(schema_path.read_text(encoding="utf-8")))
    data = pa.array([{"v": 10}, None], type=pa.struct([pa.field("v", pa.int64())]))
    baselines = [
        (dialect, dp.ProfileReport.load(CORPUS / f"struct-0.14.1.{dialect}.report.json"))
        for dialect in ("canonical", "flat")
    ]
    for route, source in [("array", data), ("stream", pa.chunked_array([data]))]:
        current = dp.profile(source)
        _equal(wrong, f"{route}/current null count", current["v"].null_count, 1)
        for dialect, baseline in baselines:
            _equal(wrong, f"{dialect}/released null count", baseline["v"].null_count, 0)
            _drift(wrong, f"{route}/{dialect}", baseline, current, affected=True)
    for label, raw in [
        ("interop/profile_arrow", interop.profile_arrow(data)),
        ("interop/profile_dataframe", interop.profile_dataframe(data)),
    ]:
        _equal(wrong, label, raw.struct_parent_null_columns, ["v"])

    # These producers already flattened the struct mask before export.
    batch = pa.RecordBatch.from_struct_array(data)
    table = pa.Table.from_batches([batch])
    for route, source in [("batch", batch), ("table", table), ("reader", table.to_reader())]:
        current = dp.profile(source)
        document = current.to_dict()
        _equal(
            wrong,
            f"{route}/columns that gained nulls",
            document.get("struct_parent_null_columns"),
            None,
        )
        document["metric_semantics"].pop(DEFINITION, None)
        _drift(wrong, route, dp.ProfileReport.from_dict(document), current, affected=False)

    children = [pa.array([None, 0])]
    old = dp.profile(pa.StructArray.from_arrays(children, names=["v"])).to_dict()
    old["metric_semantics"].pop(DEFINITION, None)
    all_null = pa.StructArray.from_arrays(children, names=["v"], mask=pa.array([False, True]))
    _drift(
        wrong,
        "became all null under the new definition",
        dp.ProfileReport.from_dict(old),
        dp.profile(all_null),
        affected=True,
    )

    names = ["v", "already_null", "marker", "nan"]
    children = [
        pa.array([10, 0]),
        pa.array([20, None]),
        pa.array(["value", "null"]),
        pa.array([20.0, float("nan")]),
    ]
    new_baseline = dp.profile(pa.StructArray.from_arrays(children, names=names))
    old = new_baseline.to_dict()
    old["metric_semantics"].pop(DEFINITION, None)
    legacy = dp.ProfileReport.from_dict(old)
    data = pa.StructArray.from_arrays(children, names=names, mask=pa.array([False, True]))
    for route, source in [("array", data), ("stream", pa.chunked_array([data]))]:
        current = dp.profile(source)
        _equal(
            wrong,
            f"{route}/columns that gained nulls",
            current.to_dict().get("struct_parent_null_columns"),
            ["v"],
        )
        _drift(wrong, f"{route}/legacy with unaffected siblings", legacy, current, affected=True)
        for scope in ("observed", "full_source"):
            result = current.check(
                baseline=new_baseline,
                scope=scope,
                max_null_count_increase={"v": 0},
                max_null_percentage_increase={"v": 0},
            )
            _equal(wrong, f"{route}/{scope}/new baseline with real drift", result.verdict, "fail")

        # A rebuilt flat report and a canonical report loaded from disk must
        # carry the evidence when used as either side.
        path = tmp_path / f"{route}.json"
        current.save(path)
        for dialect, stored in [
            ("canonical", dp.ProfileReport.load(path)),
            ("flat", dp.ProfileReport.from_dict(current.to_dict())),
        ]:
            _equal(
                wrong,
                f"{route}/{dialect}/stored columns",
                stored.to_dict().get("struct_parent_null_columns"),
                ["v"],
            )
            _drift(wrong, f"{route}/{dialect}/new baseline", stored, current, affected=False)
            if dialect == "canonical":
                _drift(wrong, f"{route}/stored current", legacy, stored, affected=True)
            delta = legacy.compare(stored)["columns"]["v"]
            _equal(wrong, f"{route}/{dialect}/stored current delta", delta["null_pct_delta"], None)

        for dialect, document in [
            ("canonical", json.loads(path.read_text(encoding="utf-8"))),
            ("flat", current.to_dict()),
        ]:
            for error in validator.iter_errors(document):
                wrong.append(f"{route}/{dialect}/schema: {error.message}")

        for label, limited in [
            ("projection", dp.profile(source, columns=["already_null"])),
            ("cap", dp.profile(source, max_rows=1)),
        ]:
            _equal(
                wrong,
                f"{route}/{label}/columns",
                limited.to_dict().get("struct_parent_null_columns"),
                None,
            )

    baseline = dp.ProfileReport.load(CORPUS / "wide_integers.csv.report.json")
    current = dp.profile(CORPUS / "wide_integers.csv")
    _drift(wrong, "released CSV", baseline, current, affected=False, scores_and_fingerprints=False)

    assert not wrong, "\n".join(wrong)
