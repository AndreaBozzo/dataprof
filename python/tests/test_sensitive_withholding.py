"""Whole-table sensitivity withholding past value_counts limits (#1711).

``tests/it/sensitive_withholding.rs`` is the Rust twin. This module covers all
Python routes (CSV, JSON, JSONL, Parquet, Parquet directory, Arrow table and
stream, dict, records, pandas, polars), both report dialects, saved reports
read back, and gate messages / ``unexpected_values`` samples.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import dataprof as dp
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dataprof._arguments import _PolicyBounds

try:
    import polars as pl
except ImportError:  # pragma: no cover - optional dependency
    pl = None


def _valid_card(seq: int) -> int:
    """Build a valid 16-digit Visa Luhn card number ``411111111111XXXC``."""
    base = (4_111_111_111_110_000 + seq * 10) // 10
    total = 0
    n = base
    double = True
    while n > 0:
        d = n % 10
        if double:
            d *= 2
            if d > 9:
                d -= 9
        total += d
        double = not double
        n //= 10
    check = (10 - (total % 10)) % 10
    return base * 10 + check


def _email_rows() -> list[dict[str, str]]:
    rows = [{"region": "BIG", "email": f"user{i}@corp.com", "tag": f"t{i % 4}"} for i in range(70)]
    rows += [
        {"region": "RARE", "email": val, "tag": f"t{idx}"}
        for idx, val in enumerate(("ceo@example.com", "a", "b", "c"))
    ]
    return rows


def _card_rows() -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = [
        {"region": "BIG", "cc": _valid_card(i), "amount": i + 1} for i in range(70)
    ]
    rows += [
        {"region": "RARE", "cc": _valid_card(99), "amount": 71},
        {"region": "RARE", "cc": 1, "amount": 72},
        {"region": "RARE", "cc": 2, "amount": 73},
        {"region": "RARE", "cc": 3, "amount": 74},
    ]
    return rows


def _group_col(report: dp.ProfileReport, key: str, col: str) -> dict[str, Any]:
    assert report.groups is not None and report.groups["state"] == "complete"
    item = next(g for g in report.groups["items"] if g["key"] == [key])
    return next(c for c in item["column_profiles"] if c["name"] == col)


def _write_sources(tmp_path: Path, rows: list[dict[str, Any]], stem: str) -> dict[str, Any]:
    cols = list(rows[0].keys())
    col_dict = {k: [r[k] for r in rows] for k in cols}
    df = pd.DataFrame(col_dict)
    table = pa.Table.from_pydict(col_dict)

    csv_path = tmp_path / f"{stem}.csv"
    df.to_csv(csv_path, index=False)

    jsonl_path = tmp_path / f"{stem}.jsonl"
    jsonl_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    json_path = tmp_path / f"{stem}.json"
    json_path.write_text(json.dumps(rows), encoding="utf-8")

    pq_path = tmp_path / f"{stem}.parquet"
    pq.write_table(table, pq_path)

    pq_dir = tmp_path / f"{stem}_dir"
    pq_dir.mkdir(exist_ok=True)
    pq.write_table(table.slice(0, 70), pq_dir / "part0.parquet")
    pq.write_table(table.slice(70), pq_dir / "part1.parquet")

    routes: dict[str, Any] = {
        "csv": str(csv_path),
        "jsonl": str(jsonl_path),
        "json": str(json_path),
        "parquet": str(pq_path),
        "parquet_dir": str(pq_dir),
        "arrow_table": table,
        "arrow_stream": lambda t=table: pa.RecordBatchReader.from_batches(
            t.schema, t.to_batches(max_chunksize=35)
        ),
        "dict": col_dict,
        "records": rows,
        "pandas": df,
    }
    if pl is not None:
        routes["polars"] = pl.DataFrame(col_dict)
    return routes


def test_issue_1711_example_all_routes_limits_packs_and_threads(tmp_path: Path) -> None:
    rows = _email_rows()
    routes = _write_sources(tmp_path, rows, "emails")

    baseline = dp.profile(
        [{"region": "RARE", "email": v, "tag": f"t{i}"} for i, v in enumerate(("a", "b", "c"))],
        group_by="region",
        value_counts=["email", "tag"],
    )

    wrong: list[str] = []
    for limit in (10, 64, 70, 74, 100):
        for metrics in (None, ["schema"], ["schema", "statistics"]):
            for threads in (1, 3):
                for route_name, source in routes.items():
                    src = source() if callable(source) else source
                    ctx = f"{route_name} limit={limit} metrics={metrics} threads={threads}"
                    report = dp.profile(
                        src,
                        group_by="region",
                        value_counts={"email": limit, "tag": limit},
                        metrics=metrics,
                        threads=threads,
                    )

                    # Whole table: exceeded stays exceeded when limit < 74; withheld when >= 74.
                    table_vc = report["email"].value_counts
                    want_table = (
                        {"state": "exceeded", "limit": limit}
                        if limit < 74
                        else {"state": "withheld", "limit": limit, "reason": "Email"}
                    )
                    if table_vc != want_table:
                        wrong.append(f"{ctx}: table email vc={table_vc!r}, want {want_table!r}")

                    # Group RARE: always withheld.
                    rare_vc = _group_col(report, "RARE", "email")["value_counts"]
                    want_rare = {"state": "withheld", "limit": limit, "reason": "Email"}
                    if rare_vc != want_rare:
                        wrong.append(f"{ctx}: RARE email vc={rare_vc!r}")

                    # Group BIG: exceeded when < 70, withheld when >= 70.
                    big_vc = _group_col(report, "BIG", "email")["value_counts"]
                    want_big = (
                        {"state": "exceeded", "limit": limit}
                        if limit < 70
                        else {"state": "withheld", "limit": limit, "reason": "Email"}
                    )
                    if big_vc != want_big:
                        wrong.append(f"{ctx}: BIG email vc={big_vc!r}, want {want_big!r}")

                    # Non-sensitive column stays complete everywhere.
                    tag_vc = report["tag"].value_counts
                    if tag_vc is None or tag_vc["state"] != "complete":
                        wrong.append(f"{ctx}: table tag not complete: {tag_vc!r}")
                    rare_tag_vc = _group_col(report, "RARE", "tag")["value_counts"]
                    if rare_tag_vc is None or rare_tag_vc["state"] != "complete":
                        wrong.append(f"{ctx}: RARE tag not complete: {rare_tag_vc!r}")

                    # Patterns stay None when patterns pack not requested.
                    if metrics is not None and report["email"].patterns is not None:
                        wrong.append(f"{ctx}: patterns unexpectedly present")

                    # Check both dialects, round-trips, and gate outputs on limit=64 & 100.
                    if limit in (64, 100) and threads == 1:
                        canonical = report.to_json()
                        flat_dict = report.to_dict()
                        flat_json = json.dumps(flat_dict)
                        from_json = dp.ProfileReport.from_json(canonical)
                        from_dict = dp.ProfileReport.from_dict(flat_dict)

                        if _group_col(from_json, "RARE", "email")["value_counts"] != want_rare:
                            wrong.append(f"{ctx}: from_json lost RARE withheld")
                        if _group_col(from_dict, "RARE", "email")["value_counts"] != want_rare:
                            wrong.append(f"{ctx}: from_dict lost RARE withheld")

                        res_allowed = report.check(
                            groups={"allowed_values": {"email": ["a", "b", "c"]}}
                        )
                        res_new = report.check(
                            baseline=baseline, groups={"forbid_new_values": ["email"]}
                        )
                        rare_allowed = next(
                            c for c in res_allowed.checks if list(c.group or ()) == ["RARE"]
                        )
                        if rare_allowed.status != "not_evaluated":
                            wrong.append(f"{ctx}: RARE allowed_values status={rare_allowed.status}")
                        if limit >= 70 and res_allowed.verdict != "inconclusive":
                            wrong.append(f"{ctx}: allowed_values verdict={res_allowed.verdict}")
                        if res_new.verdict != "inconclusive":
                            wrong.append(f"{ctx}: forbid_new_values verdict={res_new.verdict}")

                        surfaces = {
                            "canonical": canonical,
                            "flat": flat_json,
                            "llm": report.to_llm_context(include_samples=True),
                            "html": report.to_html(),
                            "gate_allowed": res_allowed.to_json() + str(res_allowed),
                            "gate_new": res_new.to_json() + str(res_new),
                        }
                        for surf_name, text in surfaces.items():
                            for needle in ("ceo@example.com", "user0@corp.com"):
                                if needle in text:
                                    wrong.append(f"{ctx}: {needle} leaked into {surf_name}")

    assert not wrong, f"{len(wrong)} failures:\n" + "\n".join(wrong[:30])


def test_value_bounds_independent_of_value_counts_on_declared_numeric(tmp_path: Path) -> None:
    rows = _card_rows()
    routes = _write_sources(tmp_path, rows, "cards")
    bounds = {"cc": (123456.75, None), "amount": (50, None)}

    modes: list[tuple[str, dict[str, Any]]] = [
        ("bounds_only", {"value_bounds": bounds}),
        ("bounds_groupby", {"group_by": "region", "value_bounds": bounds}),
        (
            "bounds_vc_64",
            {"group_by": "region", "value_bounds": bounds, "value_counts": {"cc": 64}},
        ),
        (
            "bounds_vc_74",
            {"group_by": "region", "value_bounds": bounds, "value_counts": {"cc": 74}},
        ),
        (
            "bounds_vc_100",
            {"group_by": "region", "value_bounds": bounds, "value_counts": {"cc": 100}},
        ),
    ]

    wrong: list[str] = []
    for mode_label, kwargs in modes:
        for metrics in (None, ["schema", "statistics"]):
            for route_name, source in routes.items():
                src = source() if callable(source) else source
                ctx = f"{route_name} {mode_label} metrics={metrics}"
                report = dp.profile(src, metrics=metrics, **kwargs)
                if report["cc"].value_bounds is not None:
                    wrong.append(f"{ctx}: table cc value_bounds={report['cc'].value_bounds!r}")
                if report["amount"].value_bounds is None:
                    wrong.append(f"{ctx}: non-sensitive amount lost value_bounds")
                if "group_by" in kwargs:
                    for grp in ("BIG", "RARE"):
                        if _group_col(report, grp, "cc").get("value_bounds") is not None:
                            wrong.append(f"{ctx}: group {grp} cc value_bounds leaked")
                        if _group_col(report, grp, "amount").get("value_bounds") is None:
                            wrong.append(f"{ctx}: group {grp} amount lost value_bounds")
                if "123456.75" in report.to_json() or "123456.75" in json.dumps(report.to_dict()):
                    wrong.append(f"{ctx}: bound 123456.75 leaked")

    assert not wrong, f"{len(wrong)} failures:\n" + "\n".join(wrong[:30])


def test_unique_keys_null_values_and_confidence_boundaries() -> None:
    # 1. unique_keys with plain repeated key on sensitive column past value_counts limit.
    rows = [{"region": "BIG", "email": f"u{i}@corp.com", "tag": f"k{i}"} for i in range(70)]
    rows += [
        {"region": "RARE", "email": "plain", "tag": "dup"},
        {"region": "RARE", "email": "plain", "tag": "dup"},
    ]
    for metrics in (None, ["schema"]):
        for vc in (None, {"email": 64}, {"email": 100}):
            kwargs: dict[str, Any] = {
                "unique_keys": [["region", "email"], ["region", "tag"]],
                "metrics": metrics,
            }
            if vc is not None:
                kwargs["value_counts"] = vc
            report = dp.profile(rows, **kwargs)
            assert report.composite_keys is not None
            assert report.composite_keys[0]["sample_repeated_keys"] == []
            assert report.composite_keys[0]["samples_withheld"] == {
                "column": "email",
                "reason": "Email",
            }
            assert report.composite_keys[1].get("samples_withheld") is None
            assert report.composite_keys[1]["sample_repeated_keys"] == [["RARE", "dup"]]

    # 2. null_values pushing email share past threshold with value_counts exceeded.
    null_rows = [{"region": "BIG", "email": f"user{i}@corp.com"} for i in range(70)]
    null_rows += [{"region": "BIG", "email": "missing_token"}] * 1000
    null_rows += [{"region": "RARE", "email": v} for v in ("ceo@example.com", "a", "b", "c")]
    without_null = dp.profile(null_rows, group_by="region", value_counts={"email": 64})
    assert _group_col(without_null, "RARE", "email")["value_counts"]["state"] == "complete"

    with_null = dp.profile(
        null_rows,
        group_by="region",
        value_counts={"email": 64},
        null_values=["missing_token"],
        metrics=["schema"],
    )
    assert _group_col(with_null, "RARE", "email")["value_counts"] == {
        "state": "withheld",
        "limit": 64,
        "reason": "Email",
    }
    assert "ceo@example.com" not in with_null.to_json() + json.dumps(with_null.to_dict())

    # 3. Table below confidence, group whose values are all sensitive vs non-sensitive group.
    mixed = [{"region": "PLAIN", "email": f"note_{i % 20}"} for i in range(100)]
    mixed += [{"region": "SECRET", "email": f"s{i}@corp.com"} for i in range(5)]
    rep = dp.profile(mixed, group_by="region", value_counts={"email": 64}, metrics=["schema"])
    assert _group_col(rep, "PLAIN", "email")["value_counts"]["state"] == "complete"
    assert _group_col(rep, "SECRET", "email")["value_counts"] == {
        "state": "withheld",
        "limit": 64,
        "reason": "Email",
    }
    assert "s0@corp.com" not in json.dumps(rep.groups)

    # 4. Table and all groups below confidence keep values published.
    low = [
        {"region": grp, "email": f"stray_{grp}@example.com" if i == 0 else f"code_{i}"}
        for grp in ("A", "B")
        for i in range(20)
    ]
    low_rep = dp.profile(low, group_by="region", value_counts={"email": 64})
    for grp in ("A", "B"):
        assert _group_col(low_rep, grp, "email")["value_counts"]["state"] == "complete"


@pytest.mark.skipif(pl is None, reason="polars not installed")
def test_polars_route_explicitly_covered() -> None:
    assert pl is not None
    rows = _email_rows()
    df = pl.DataFrame({k: [r[k] for r in rows] for k in rows[0]})
    report = dp.profile(df, group_by="region", value_counts={"email": 64}, metrics=["schema"])
    assert _group_col(report, "RARE", "email")["value_counts"] == {
        "state": "withheld",
        "limit": 64,
        "reason": "Email",
    }
    assert "ceo@example.com" not in report.to_json()


def test_card_numbers_held_as_floats_are_withheld(tmp_path: Path) -> None:
    """A null turns a pandas column of whole numbers into floats."""
    cards = [_valid_card(seq) for seq in range(70)]
    values = [float(card) for card in cards] + [float(cards[0]), 1.0, 2.0, 3.0, None]
    regions = ["BIG"] * 70 + ["RARE"] * 5
    frame = pd.DataFrame({"region": regions, "card": values})
    path = tmp_path / "cards.csv"
    frame.to_csv(path, index=False, float_format="%.1f")
    routes: dict[str, Any] = {
        "pandas": frame,
        "arrow": pa.table({"region": regions, "card": pa.array(values, pa.float64())}),
        "columns": {"region": regions, "card": values},
        "csv": path,
    }
    wrong = []
    for route, source in routes.items():
        for limit in (None, 64, 100):
            options: dict[str, Any] = {} if limit is None else {"value_counts": {"card": limit}}
            report = dp.profile(
                source, group_by="region", value_bounds={"card": (0, 1e15)}, **options
            )
            document = json.loads(report.to_json())
            tables = [document["column_profiles"]]
            tables += [item["column_profiles"] for item in document["groups"]["items"]]
            for columns in tables:
                card = next(column for column in columns if column["name"] == "card")
                if card.get("value_bounds") is not None:
                    wrong.append(f"{route} {limit}: bounds")
                if (card.get("value_counts") or {}).get("state") == "complete":
                    wrong.append(f"{route} {limit}: values")
    # A column of whole floats that are no card numbers keeps both.
    plain = dp.profile(
        {"n": [float(value) for value in range(50)]},
        value_counts={"n": 64},
        value_bounds={"n": (0, 10)},
    )
    assert (plain["n"].value_counts or {})["state"] == "complete"
    assert plain["n"].value_bounds is not None
    # Nor is a card number with a fraction that a float cannot hold.
    near = dp.profile(
        {"n": [f"{card}.1" for card in cards]}, value_counts={"n": 100}, value_bounds={"n": (0, 10)}
    )
    assert (near["n"].value_counts or {})["state"] == "complete"
    assert near["n"].value_bounds is not None
    assert not wrong


def test_cards_held_in_both_number_forms_are_counted_together(tmp_path: Path) -> None:
    """Integers and whole floats in one column are one set of card numbers."""
    cards: list[Any] = [_valid_card(i) for i in range(25)]
    cards += [float(_valid_card(i)) for i in range(25, 50)]
    cards += [f"note {i}" for i in range(20)]
    rows = [{"region": "BIG", "cc": card} for card in cards]
    rows += [{"region": "RARE", "cc": value} for value in (_valid_card(99), "a", "b", "c")]
    path = tmp_path / "mixed.jsonl"
    path.write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")
    wrong = []
    for route, source in {"jsonl": path, "records": rows}.items():
        for limit in (50, 64, 100):
            report = dp.profile(
                source, group_by="region", value_counts={"cc": limit}, metrics=["schema"]
            )
            if _group_col(report, "RARE", "cc")["value_counts"]["state"] != "withheld":
                wrong.append((route, limit))
            if str(_valid_card(99)) in report.to_json():
                wrong.append((route, limit, "listed"))
    assert not wrong


def test_bounds_asked_for_groups_alone_are_withheld_on_every_route(tmp_path: Path) -> None:
    """A check with a group `min_value` rule counts bounds in groups only."""
    cards = [float(_valid_card(i)) for i in range(70)] + [float(_valid_card(99)), 1.0, 2.0, 3.0]
    rows: list[dict[str, Any]] = [
        {"region": "BIG" if i < 70 else "RARE", "card": card, "n": float(i)}
        for i, card in enumerate(cards)
    ]
    bounds = _PolicyBounds({}, {"card": (0, 1e15), "n": (0, 10)})
    sources = _write_sources(tmp_path, rows, "floats")
    wrong = []
    for route in ("csv", "jsonl", "json", "parquet", "parquet_dir"):
        report = dp.profile_file(sources[route], group_by="region", value_bounds=bounds)
        for key in ("BIG", "RARE"):
            if _group_col(report, key, "card").get("value_bounds") is not None:
                wrong.append((route, key, "card"))
            if _group_col(report, key, "n").get("value_bounds") is None:
                wrong.append((route, key, "n"))
    assert not wrong
