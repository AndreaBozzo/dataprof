"""Grouped profiles (group_by, group_limit) across routes, slicing parity,
keys, caps, partial scans, report forms, and leak checks (#1154)."""

from __future__ import annotations

import asyncio
import datetime as dt
import decimal
import json
from pathlib import Path
from typing import Any

import dataprof as dp
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest


def _write(path: Path, text: str) -> Path:
    path.write_text(text, encoding="utf-8")
    return path


def _strip_native_type(col: dict[str, Any]) -> dict[str, Any]:
    out = dict(col)
    out.pop("native_type", None)
    out.pop("has_native_dates", None)
    return out


def _normalize_groups(groups: dict[str, Any] | None) -> dict[str, Any] | None:
    if groups is None:
        return None
    out = dict(groups)
    if "items" in out:
        out["items"] = [
            {
                "key": list(item["key"]),
                "rows": item["rows"],
                "column_profiles": [_strip_native_type(c) for c in item["column_profiles"]],
            }
            for item in out["items"]
        ]
    return out


def _collect_group_mismatches(
    route_name: str,
    got: dict[str, Any] | None,
    want: dict[str, Any] | None,
    wrong: list[str],
) -> None:
    if got is None or want is None:
        if got != want:
            wrong.append(f"({route_name}, <groups>, <all>): got {got!r}, want {want!r}")
        return
    for field in ("state", "columns", "limit", "slash_date_order", "reason"):
        if got.get(field) != want.get(field):
            wrong.append(
                f"({route_name}, <{field}>, <all>): "
                f"got {got.get(field)!r}, want {want.get(field)!r}"
            )
            return
    if "items" not in want:
        if "items" in got:
            wrong.append(f"({route_name}, <items>, <all>): unexpected items")
        return
    got_items = got.get("items") or []
    want_items = want["items"]
    if len(got_items) != len(want_items):
        wrong.append(
            f"({route_name}, <count>, <all>): got {len(got_items)}, want {len(want_items)}"
        )
        return
    for g_item, w_item in zip(got_items, want_items, strict=True):
        key_label = repr(w_item["key"])
        if g_item["key"] != w_item["key"] or g_item["rows"] != w_item["rows"]:
            wrong.append(
                f"({route_name}, {key_label}, <meta>): got {g_item['key']}/{g_item['rows']}, "
                f"want {w_item['key']}/{w_item['rows']}"
            )
            continue
        g_cols = g_item["column_profiles"]
        w_cols = w_item["column_profiles"]
        if len(g_cols) != len(w_cols):
            wrong.append(
                f"({route_name}, {key_label}, <cols>): got {len(g_cols)}, want {len(w_cols)}"
            )
            continue
        for g_col, w_col in zip(g_cols, w_cols, strict=True):
            if g_col != w_col:
                wrong.append(
                    f"({route_name}, {key_label}, {w_col['name']}):\n"
                    f"  got:  {g_col!r}\n  want: {w_col!r}"
                )


def test_default_report_omits_groups(tmp_path: Path) -> None:
    csv_path = _write(tmp_path / "data.csv", "region,amount\nEMEA,10\nAPAC,20\n")
    report = dp.profile(csv_path)
    assert report.groups is None
    raw_doc = json.loads(report.to_json())
    assert "groups" not in raw_doc
    assert "group_by" not in (raw_doc.get("analysis_settings") or {})
    flat = report.to_dict()
    assert "groups" not in flat
    assert "group_by" not in (flat.get("analysis_settings") or {})


def test_issue_1154_segment_swap_and_stale_entity(tmp_path: Path) -> None:
    ref = dt.date(2026, 6, 20)
    before = dp.profile(
        b"segment,amount\nA,100\nA,200\nA,200\nB,1000\nB,2000\nB,2000\n",
        format="csv",
        reference_date=ref,
        group_by="segment",
    )
    after = dp.profile(
        b"segment,amount\nA,1000\nA,2000\nA,2000\nB,100\nB,200\nB,200\n",
        format="csv",
        reference_date=ref,
        group_by="segment",
    )
    # Whole-table columns and compare() stay unchanged
    assert before.to_dict()["columns"] == after.to_dict()["columns"]
    assert before.quality_score == after.quality_score
    delta = before.compare(after)
    assert delta["quality_score"]["abs"] == 0.0
    assert all(col["fingerprint_changed"] is False for col in delta["columns"].values())

    def _seg_sum(rep: dp.ProfileReport, key: str) -> float:
        assert rep.groups is not None
        item = next(g for g in rep.groups["items"] if g["key"] == [key])
        amt = next(c for c in item["column_profiles"] if c["name"] == "amount")
        return amt["stats"]["mean"] * item["rows"]

    assert _seg_sum(before, "A") == pytest.approx(500.0)
    assert _seg_sum(before, "B") == pytest.approx(5000.0)
    assert _seg_sum(after, "A") == pytest.approx(5000.0)
    assert _seg_sum(after, "B") == pytest.approx(500.0)

    # Stale entity: IT stopped updating 15 days ago while DE is fresh
    stale_path = _write(
        tmp_path / "daily.csv",
        "country,date,cases\nDE,2026-06-19,10\nDE,2026-06-20,12\n"
        "IT,2026-06-04,20\nIT,2026-06-05,22\n",
    )
    rep = dp.profile(stale_path, reference_date=ref, group_by="country")
    assert rep.check(max_date_age={"date": 3}).passed
    assert rep.groups is not None
    it = next(g for g in rep.groups["items"] if g["key"] == ["IT"])
    it_date = next(c for c in it["column_profiles"] if c["name"] == "date")
    assert it_date["stats"]["max_datetime"] == "2026-06-05"
    assert (ref - dt.date.fromisoformat(it_date["stats"]["max_datetime"])).days == 15


def test_route_parity_and_same_as_slicing(tmp_path: Path) -> None:
    ref = dt.date(2026, 6, 1)
    csv_text = (
        "region,amount,note,when\n"
        "EMEA,10,alpha,2026-05-01\n"
        "EMEA,20,beta,2026-05-02\n"
        "APAC,100,gamma,2026-05-10\n"
        "APAC,200,delta,2026-05-12\n"
        "APAC,,epsilon,\n"
        ",5,missing_key,2026-05-03\n"
        "NULL,15,null_token,2026-05-04\n"
    )
    rows = [
        {"region": "EMEA", "amount": 10, "note": "alpha", "when": "2026-05-01"},
        {"region": "EMEA", "amount": 20, "note": "beta", "when": "2026-05-02"},
        {"region": "APAC", "amount": 100, "note": "gamma", "when": "2026-05-10"},
        {"region": "APAC", "amount": 200, "note": "delta", "when": "2026-05-12"},
        {"region": "APAC", "amount": None, "note": "epsilon", "when": None},
        {"region": None, "amount": 5, "note": "missing_key", "when": "2026-05-03"},
        {"region": None, "amount": 15, "note": "null_token", "when": "2026-05-04"},
    ]

    csv_path = _write(tmp_path / "data.csv", csv_text)
    json_path = _write(tmp_path / "data.json", json.dumps(rows))
    jsonl_path = _write(tmp_path / "data.jsonl", "\n".join(json.dumps(r) for r in rows) + "\n")

    table = pa.table(
        {
            "region": pa.array(
                ["EMEA", "EMEA", "APAC", "APAC", "APAC", None, None],
                type=pa.dictionary(pa.int32(), pa.string()),
            ),
            "amount": pa.array([10, 20, 100, 200, None, 5, 15], type=pa.int64()),
            "note": pa.array(
                ["alpha", "beta", "gamma", "delta", "epsilon", "missing_key", "null_token"],
                type=pa.string(),
            ),
            "when": pa.array(
                [
                    dt.date(2026, 5, 1),
                    dt.date(2026, 5, 2),
                    dt.date(2026, 5, 10),
                    dt.date(2026, 5, 12),
                    None,
                    dt.date(2026, 5, 3),
                    dt.date(2026, 5, 4),
                ],
                type=pa.date32(),
            ),
        }
    )
    pq_path = tmp_path / "data.parquet"
    pq.write_table(table, pq_path)

    pdf = pd.DataFrame(
        {
            "region": pd.Categorical(["EMEA", "EMEA", "APAC", "APAC", "APAC", None, None]),
            "amount": pd.Series([10, 20, 100, 200, None, 5, 15], dtype="Int64"),
            "note": pd.Series(
                ["alpha", "beta", "gamma", "delta", "epsilon", "missing_key", "null_token"],
                dtype="object",
            ),
            "when": pd.Series(
                [
                    dt.date(2026, 5, 1),
                    dt.date(2026, 5, 2),
                    dt.date(2026, 5, 10),
                    dt.date(2026, 5, 12),
                    None,
                    dt.date(2026, 5, 3),
                    dt.date(2026, 5, 4),
                ],
                dtype="object",
            ),
        }
    )
    pldf = pl.from_arrow(table)
    col_dict = {key: [row[key] for row in rows] for key in rows[0]}

    class _StreamOnly:
        def __init__(self, tbl: pa.Table) -> None:
            self._tbl = tbl

        def __arrow_c_stream__(self, requested_schema=None):
            return self._tbl.to_reader().__arrow_c_stream__(requested_schema)

    async_report = asyncio.run(
        asyncio.to_thread(dp.profile, csv_path, reference_date=ref, group_by="region")
    )

    routes: list[tuple[str, dp.ProfileReport]] = [
        ("CSV path", dp.profile(csv_path, reference_date=ref, group_by="region")),
        ("CSV profile_file", dp.profile_file(csv_path, reference_date=ref, group_by="region")),
        (
            "CSV Profiler builder",
            dp.Profiler().reference_date(ref).group_by("region").profile(csv_path),
        ),
        (
            "CSV bytes",
            dp.profile(csv_text.encode(), format="csv", reference_date=ref, group_by="region"),
        ),
        ("JSON path", dp.profile(json_path, reference_date=ref, group_by="region")),
        (
            "JSON bytes",
            dp.profile(
                json.dumps(rows).encode(), format="json", reference_date=ref, group_by="region"
            ),
        ),
        ("JSONL path", dp.profile(jsonl_path, reference_date=ref, group_by="region")),
        ("Parquet path", dp.profile(pq_path, reference_date=ref, group_by="region")),
        (
            "Parquet bytes",
            dp.profile(
                pq_path.read_bytes(), format="parquet", reference_date=ref, group_by="region"
            ),
        ),
        ("Arrow Table", dp.profile(table, reference_date=ref, group_by="region")),
        ("Arrow C Stream", dp.profile(_StreamOnly(table), reference_date=ref, group_by="region")),
        (
            "Arrow batch iterable",
            dp.profile(table.to_batches(max_chunksize=2), reference_date=ref, group_by="region"),
        ),
        ("pandas DataFrame", dp.profile(pdf, reference_date=ref, group_by="region")),
        ("polars DataFrame", dp.profile(pldf, reference_date=ref, group_by="region")),
        ("Python rows", dp.profile(rows, reference_date=ref, group_by="region")),
        ("Python dict", dp.profile(col_dict, reference_date=ref, group_by="region")),
        ("asyncio.to_thread", async_report),
    ]

    # Build expected groups by slicing rows per group with matching 10,000 exact distinct limit.
    exact_limits = {c: 10_000 for c in ("region", "amount", "note", "when")}

    def _slice_cols(subset: list[dict[str, Any]]) -> list[dict[str, Any]]:
        rep = dp.profile(subset, reference_date=ref, unique_count_exact_limits=exact_limits)
        return [_strip_native_type(c) for c in rep.to_dict()["columns"]]

    expected = {
        "state": "complete",
        "columns": ["region"],
        "limit": 64,
        "items": [
            {
                "key": ["APAC"],
                "rows": 3,
                "column_profiles": _slice_cols([r for r in rows if r["region"] == "APAC"]),
            },
            {
                "key": ["EMEA"],
                "rows": 2,
                "column_profiles": _slice_cols([r for r in rows if r["region"] == "EMEA"]),
            },
            {
                "key": [None],
                "rows": 2,
                "column_profiles": _slice_cols([r for r in rows if r["region"] is None]),
            },
        ],
    }

    wrong: list[str] = []
    for route_name, report in routes:
        _collect_group_mismatches(route_name, _normalize_groups(report.groups), expected, wrong)
    assert not wrong, "Route / slicing mismatches:\n" + "\n".join(wrong)


def test_per_group_typing_and_typed_arrow_keys() -> None:
    # A column typed integer in group A and string in group B
    rows = [
        {"g": "A", "v": "10"},
        {"g": "A", "v": "20"},
        {"g": "B", "v": "hello"},
        {"g": "B", "v": "world"},
    ]
    rep = dp.profile(rows, group_by="g")
    assert rep["v"].data_type == "string"
    assert rep.groups is not None
    by_key = {item["key"][0]: item for item in rep.groups["items"]}
    v_a = next(c for c in by_key["A"]["column_profiles"] if c["name"] == "v")
    v_b = next(c for c in by_key["B"]["column_profiles"] if c["name"] == "v")
    assert v_a["data_type"] == "integer"
    assert v_b["data_type"] == "string"

    # Typed Arrow keys: decimal, date, dictionary, boolean
    tbl = pa.table(
        {
            "dec": pa.array(
                [decimal.Decimal("1.00"), decimal.Decimal("1.00"), decimal.Decimal("2.50"), None],
                type=pa.decimal128(6, 2),
            ),
            "day": pa.array(
                [dt.date(2026, 1, 2), dt.date(2026, 1, 2), dt.date(2026, 1, 3), None],
                type=pa.date32(),
            ),
            "flag": pa.array([True, True, False, None], type=pa.bool_()),
            "v": pa.array([1, 2, 3, 4], type=pa.int64()),
        }
    )
    for col, expected in (
        ("dec", [["1"], ["2.5"], [None]]),
        ("day", [["2026-01-02"], ["2026-01-03"], [None]]),
        ("flag", [["false"], ["true"], [None]]),
    ):
        g = dp.profile(tbl, group_by=col).groups
        assert g is not None
        assert [item["key"] for item in g["items"]] == expected


def test_caps_validation_slash_dates_and_partial_scans(tmp_path: Path) -> None:
    csv_path = _write(tmp_path / "c.csv", "g,v\na,1\nb,2\nc,3\nd,4\n")

    ok = dp.profile(csv_path, group_by="g", group_limit=4)
    assert ok.groups is not None and ok.groups["state"] == "complete"
    assert len(ok.groups["items"]) == 4

    ex = dp.profile(csv_path, group_by="g", group_limit=3)
    assert ex.groups == {"state": "exceeded", "columns": ["g"], "limit": 3}
    assert "items" not in ex.groups
    assert ex.to_dict()["columns"] == dp.profile(csv_path).to_dict()["columns"]

    # Validation errors
    with pytest.raises(ValueError, match="1024"):
        dp.profile(csv_path, group_by="g", group_limit=0)
    with pytest.raises(ValueError, match="1024"):
        dp.profile(csv_path, group_by="g", group_limit=1025)
    with pytest.raises(TypeError, match="group_limit"):
        dp.profile(csv_path, group_by="g", group_limit=True)
    bad_limit: Any = 2.5
    bad_group_by: Any = ["g"]
    with pytest.raises(TypeError, match="group_limit"):
        dp.profile(csv_path, group_by="g", group_limit=bad_limit)
    with pytest.raises(TypeError, match="group_by"):
        dp.profile(csv_path, group_by=bad_group_by)
    with pytest.raises(ValueError, match="absent"):
        dp.profile(csv_path, group_by="missing")
    with pytest.raises(ValueError, match="excluded"):
        dp.profile(csv_path, columns=["v"], group_by="g")

    # Unsupported nested key in pandas object column and Python rows
    with pytest.raises(ValueError, match="unsupported"):
        dp.profile([{"g": {"a": 1}, "v": 1}, {"g": {"a": 2}, "v": 2}], group_by="g")
    with pytest.raises(ValueError, match="unsupported"):
        dp.profile(pd.DataFrame({"g": [{"a": 1}, "ok"], "v": [1, 2]}), group_by="g")

    # Slash-date keys: month-first merges 03/04/2026 and 2026-03-04 into one group
    slash_csv = "d,v\n03/04/2026,10\n2026-03-04,30\n12/31/2026,50\n"
    slash_rep = dp.profile(slash_csv.encode(), format="csv", group_by="d", group_limit=2)
    assert slash_rep.groups is not None
    assert slash_rep.groups["state"] == "complete"
    assert slash_rep.groups["slash_date_order"] == "month_first"
    assert [(g["key"], g["rows"]) for g in slash_rep.groups["items"]] == [
        (["2026-03-04"], 2),
        (["2026-12-31"], 1),
    ]

    # Partial scan: max_rows -> group row counts sum to report.rows
    big_rows = [{"g": f"G{i % 4}", "v": i} for i in range(50)]
    partial = dp.profile(big_rows, group_by="g", max_rows=17)
    assert partial.rows == 17
    assert not partial.source_exhausted
    assert partial.groups is not None
    assert sum(g["rows"] for g in partial.groups["items"]) == 17


def test_leaks_withholding_and_roundtrip_both_forms(tmp_path: Path) -> None:
    marker = "SECRET_GROUP_KEY_9917"
    vc_marker = "SECRET_VC_MARKER_4421"
    csv_text = (
        f"tag,note,email\n"
        f"{marker},{vc_marker},alice@example.com\n"
        f"{marker},{vc_marker},bob@example.org\n"
        f"other,plain,carol@test.net\n"
    )
    csv_path = _write(tmp_path / "leaks.csv", csv_text)
    phone_path = _write(
        tmp_path / "phones.csv",
        "phone,v\n+393331234567,1\n+393331234568,2\n+393331234569,3\n",
    )

    for metrics in (None, ["schema"]):
        rep = dp.profile(
            csv_path,
            group_by="tag",
            value_counts=["note", "email"],
            metrics=metrics,
        )
        assert rep.groups is not None and rep.groups["state"] == "complete"
        assert marker in rep.to_json()
        assert marker in json.dumps(rep.to_dict())

        # Group keys and inner value_counts must NEVER leak into LLM, HTML, markdown, repr, findings
        outputs = {
            "llm_plain": rep.to_llm_context(include_samples=False),
            "llm_samples": rep.to_llm_context(include_samples=True),
            "html": rep.to_html(),
            "markdown": rep.to_markdown(),
            "repr": repr(rep),
            "findings": json.dumps(rep.findings().to_dict()),
        }
        for name, text in outputs.items():
            assert marker not in text, f"group key leaked into {name}: {text}"
            assert vc_marker not in text, f"inner value_counts leaked into {name}: {text}"
        # Summaries report state and group count
        for name in ("llm_plain", "llm_samples", "html", "markdown", "repr"):
            assert "complete (2 groups)" in outputs[name], f"{name}: {outputs[name]}"

        # Inner column profiles still withhold sensitive value_counts
        for item in rep.groups["items"]:
            email_col = next(c for c in item["column_profiles"] if c["name"] == "email")
            assert email_col["value_counts"]["state"] == "withheld"

        # Sensitive grouping column (email and + phone) withheld with and without patterns pack
        email_rep = dp.profile(csv_path, group_by="email", metrics=metrics)
        assert email_rep.groups == {
            "state": "withheld",
            "columns": ["email"],
            "limit": 64,
            "reason": "Email",
        }
        assert "alice@example.com" not in email_rep.to_json()
        assert "alice@example.com" not in json.dumps(email_rep.to_dict())
        assert "withheld (Email)" in email_rep.to_llm_context()

        phone_rep = dp.profile(phone_path, group_by="phone", metrics=metrics)
        assert phone_rep.groups == {
            "state": "withheld",
            "columns": ["phone"],
            "limit": 64,
            "reason": "Phone (IT)",
        }

    # Round-trip both canonical JSON (save/load) and flat dict (from_dict/to_dict) for all 3 states
    for rep in (
        dp.profile(csv_path, group_by="tag"),
        dp.profile(csv_path, group_by="tag", group_limit=1),
        dp.profile(csv_path, group_by="email"),
    ):
        assert rep.groups is not None
        saved = tmp_path / f"rep_{rep.groups['state']}.json"
        rep.save(saved)
        loaded_json = dp.ProfileReport.load(saved)
        assert loaded_json.groups == rep.groups
        assert loaded_json.to_json() == rep.to_json()
        assert loaded_json.to_dict() == rep.to_dict()

        flat = rep.to_dict()
        loaded_flat = dp.ProfileReport.from_dict(flat)
        assert loaded_flat.groups == rep.groups
        assert loaded_flat.to_dict() == flat

    # Older report without groups loads with groups=None
    plain = dp.profile(csv_path)
    old_flat = plain.to_dict()
    old_flat.pop("groups", None)
    assert dp.ProfileReport.from_dict(old_flat).groups is None
    assert dp.ProfileReport.from_json(plain.to_json()).groups is None
