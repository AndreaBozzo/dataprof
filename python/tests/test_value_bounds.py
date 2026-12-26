"""Per-column numeric value bounds (`min_value`, `max_value`) in the quality gate (#908).

`tests/it/value_bounds.rs` is the Rust twin. Here we cover Python routes
(dicts, list-of-dicts, CSV/JSON/JSONL files and bytes, Parquet
file and bytes, Arrow Table and C stream, pandas, polars, save/load and
to_json/from_json), `check()` keywords, validation errors, CLI flags and
policy-file keys.
"""

from __future__ import annotations

import asyncio
import io
import json
from collections.abc import Callable
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from _provenance import as_sampled
from dataprof.check import __main__ as entrypoint

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pd = pytest.importorskip("pandas")


def _check(result: dp.QualityGateResult, code: str, column: str) -> dp.QualityCheck:
    for check in result.checks:
        if check.code == code and check.column == column:
            return check
    raise AssertionError(f"no {code} check for {column!r} in {result.to_dict()}")


def test_pass_fail_equal_to_bound_and_sentinel_case():
    # Real case: a feed publishing -999.99 missing-value sentinels alongside valid readings.
    report = dp.profile(
        {
            "date": ["2025-01-17", "2025-01-18", "2025-01-19"],
            "value": [425.12, -999.99, 426.05],
            "amount": [10, 20, 30],
        }
    )

    result = report.check(
        min_value={"value": 0, "amount": 10},
        max_value={"value": 1000, "amount": 30},
    )
    assert result.verdict == "fail"
    assert not result.passed

    min_val = _check(result, "min_value", "value")
    assert min_val.status == "failed"
    assert min_val.observed == -999.99
    assert min_val.expected == {"comparison": "at_least", "value": 0.0}

    max_val = _check(result, "max_value", "value")
    assert max_val.status == "passed"
    assert max_val.observed == 426.05
    assert max_val.expected == {"comparison": "at_most", "value": 1000.0}

    # Inclusive bounds: equal to min and max both pass.
    assert _check(result, "min_value", "amount").status == "passed"
    assert _check(result, "max_value", "amount").status == "passed"

    # Max violation fails.
    max_fail = report.check(max_value={"amount": 29})
    assert max_fail.verdict == "fail"
    assert _check(max_fail, "max_value", "amount").observed == 30.0

    # Equal min and max on a constant column passes.
    constant = dp.profile({"k": [42, 42]})
    assert constant.check(min_value={"k": 42}, max_value={"k": 42}).verdict == "pass"

    # Decimal and Fraction bounds are accepted (as _real_number allows).
    numeric_bounds: dict[str, Any] = {
        "min_value": {"amount": Decimal("10")},
        "max_value": {"amount": Fraction(60, 2)},
    }
    assert report.check(**numeric_bounds).verdict == "pass"


def test_not_evaluated_reasons():
    report = dp.profile(
        {
            "text": ["alpha", "beta"],
            "dt": ["2025-01-01", "2025-01-02"],
            "flag": [True, False],
            "empty": [None, None],
            "nested": [{"a": 1}, {"a": 2}],
            "inf_only": [float("inf"), float("-inf")],
        }
    )
    result = report.check(
        min_value={
            "missing": 0,
            "text": 0,
            "dt": 0,
            "flag": 0,
            "empty": 0,
            "nested": 0,
            "inf_only": 0,
        }
    )
    assert result.verdict == "inconclusive"

    missing = _check(result, "min_value", "missing")
    assert missing.status == "not_evaluated"
    assert missing.reason == {"reason": "column_not_profiled"}
    assert missing.observed is None

    wrong = []
    for col in ("text", "dt", "flag", "empty", "nested", "inf_only"):
        chk = _check(result, "min_value", col)
        if (
            chk.status != "not_evaluated"
            or chk.reason != {"reason": "not_assessed"}
            or chk.observed is not None
            or not chk.message
        ):
            wrong.append(
                f"{col}: status={chk.status} reason={chk.reason} "
                f"obs={chk.observed} msg={chk.message!r}"
            )
    assert not wrong, "\n".join(wrong)

    # Statistics skipped -> not_assessed.
    no_stats = dp.profile({"x": [1, 2, 3]}, metrics=["schema"])
    res = no_stats.check(min_value={"x": 0})
    assert res.verdict == "inconclusive"
    assert _check(res, "min_value", "x").reason == {"reason": "not_assessed"}


def test_partial_scan_both_scopes(tmp_path: Path):
    lines = ["bad,clean\n", "-999.99,10\n"] + [f"{i},{i}\n" for i in range(1, 200)]
    path = tmp_path / "partial.csv"
    path.write_text("".join(lines), encoding="utf-8")

    truncated = dp.profile_file(path, max_rows=20, value_bounds={"bad": (0, None)})
    sampled = as_sampled(dp.profile_file(path, value_bounds={"bad": (0, None)}))

    for label, report, expected_gap in (
        ("truncated", truncated, "truncated"),
        ("sampled", sampled, "sampled"),
    ):
        for scope in ("full_source", "observed"):
            res = report.check(min_value={"bad": 0}, scope=scope)
            assert res.verdict == "fail", f"{label} {scope}"
            assert _check(res, "min_value", "bad").status == "failed"
            assert res.violations[0].violation_count == 1
            assert "partial scan" in res.violations[0].message

        full = report.check(min_value={"clean": 0}, max_value={"clean": 1000}, scope="full_source")
        assert full.verdict == "inconclusive", label
        assert _check(full, "min_value", "clean").reason == {
            "reason": "evidence_incomplete",
            "gap": expected_gap,
        }
        assert _check(full, "max_value", "clean").reason == {
            "reason": "evidence_incomplete",
            "gap": expected_gap,
        }

        obs = report.check(min_value={"clean": 0}, max_value={"clean": 1000}, scope="observed")
        assert obs.verdict == "pass", label


def test_float_rounding_and_exact_integer_and_decimal_round_trip(tmp_path: Path):
    # Float near bound: -0.00001 shows as 0.0 (round_4) and passes min_value=0;
    # -0.00006 shows as -0.0001 and fails min_value=0.
    float_report = dp.profile({"tiny_neg": [-0.00001, 1.5], "small_neg": [-0.00006, 1.5]})
    saved = tmp_path / "float_report.json"
    float_report.save(saved)
    loaded_float = dp.ProfileReport.load(saved)
    from_json_float = dp.ProfileReport.from_json(float_report.to_json())

    for candidate in (float_report, loaded_float, from_json_float):
        res = candidate.check(min_value={"tiny_neg": 0, "small_neg": 0})
        assert _check(res, "min_value", "tiny_neg").status == "passed"
        assert _check(res, "min_value", "tiny_neg").observed == 0.0
        assert _check(res, "min_value", "small_neg").status == "failed"
        assert _check(res, "min_value", "small_neg").observed == -0.0001
    assert float_report.check(min_value={"tiny_neg": 0, "small_neg": 0}).to_dict() == (
        loaded_float.check(min_value={"tiny_neg": 0, "small_neg": 0}).to_dict()
    )

    # Integer past 2^53: 9007199254740993 vs bound 9007199254740992 must fail.
    int_report = dp.profile({"big": [9007199254740992, 9007199254740993]})
    loaded_int = dp.ProfileReport.from_json(int_report.to_json())
    live_int_res = int_report.check(max_value={"big": 9007199254740992})
    loaded_int_res = loaded_int.check(max_value={"big": 9007199254740992})
    assert live_int_res.verdict == "fail"
    assert live_int_res.to_dict() == loaded_int_res.to_dict()

    # Wide decimal: 1000000000000000.01 vs 1000000000000000.0 must fail;
    # 0.10 and 99.99 equal bounds must pass.
    table = pa.table(
        {
            "wide": pa.array(
                [Decimal("1000000000000000.00"), Decimal("1000000000000000.01")],
                type=pa.decimal128(20, 2),
            ),
            "price": pa.array(
                [Decimal("0.10"), Decimal("99.99")],
                type=pa.decimal128(12, 2),
            ),
        }
    )
    dec_report = dp.profile(table)
    loaded_dec = dp.ProfileReport.from_json(dec_report.to_json())
    live_dec_res = dec_report.check(
        max_value={"wide": 1000000000000000.0, "price": 99.99},
        min_value={"price": 0.1},
    )
    loaded_dec_res = loaded_dec.check(
        max_value={"wide": 1000000000000000.0, "price": 99.99},
        min_value={"price": 0.1},
    )
    assert live_dec_res.to_dict() == loaded_dec_res.to_dict()
    assert _check(live_dec_res, "max_value", "wide").status == "failed"
    assert _check(live_dec_res, "min_value", "price").status == "passed"
    assert _check(live_dec_res, "max_value", "price").status == "passed"


def test_every_python_route_delivers_value_bounds(tmp_path: Path):
    int_vals = [100, 200, 9007199254740993]
    float_vals = [10.5, -999.99, 42.25]
    rows = [{"int_col": i, "float_col": f} for i, f in zip(int_vals, float_vals, strict=True)]

    csv_bytes = (
        "int_col,float_col\n" + "".join(f"{r['int_col']},{r['float_col']}\n" for r in rows)
    ).encode()
    json_bytes = json.dumps(rows).encode()
    jsonl_bytes = ("\n".join(json.dumps(r) for r in rows) + "\n").encode()

    csv_path = tmp_path / "data.csv"
    csv_path.write_bytes(csv_bytes)
    json_path = tmp_path / "data.json"
    json_path.write_bytes(json_bytes)
    jsonl_path = tmp_path / "data.jsonl"
    jsonl_path.write_bytes(jsonl_bytes)

    arrow_table = pa.table(
        {
            "int_col": pa.array(int_vals, type=pa.int64()),
            "float_col": pa.array(float_vals, type=pa.float64()),
        }
    )
    pq_path = tmp_path / "data.parquet"
    pq.write_table(arrow_table, pq_path)
    pq_buf = io.BytesIO()
    pq.write_table(arrow_table, pq_buf)
    pq_bytes = pq_buf.getvalue()

    routes: dict[str, Callable[[], dp.ProfileReport]] = {
        "csv file (columnar)": lambda: dp.profile_file(csv_path),
        "csv bytes": lambda: dp.profile(csv_bytes, format="csv"),
        "json file": lambda: dp.profile_file(json_path),
        "json bytes": lambda: dp.profile(json_bytes, format="json"),
        "jsonl file": lambda: dp.profile_file(jsonl_path),
        "jsonl bytes": lambda: dp.profile(jsonl_bytes, format="jsonl"),
        "parquet file": lambda: dp.profile_file(pq_path),
        "parquet bytes": lambda: dp.profile(pq_bytes, format="parquet"),
        "arrow table": lambda: dp.profile(arrow_table),
        "arrow c stream": lambda: dp.profile(arrow_table.to_reader()),
        "pandas": lambda: dp.profile(pd.DataFrame({"int_col": int_vals, "float_col": float_vals})),
        "dict": lambda: dp.profile({"int_col": int_vals, "float_col": float_vals}),
        "list of dicts": lambda: dp.profile(rows),
    }

    try:
        import polars as pl
    except ImportError:
        pl = None
    if pl is not None:
        routes["polars"] = lambda: dp.profile(
            pl.DataFrame({"int_col": int_vals, "float_col": float_vals})
        )

    wrong = []
    for route, build in routes.items():
        report = build()
        live = report.check(
            max_value={"int_col": 9007199254740992},
            min_value={"float_col": 0},
        )
        reloaded = dp.ProfileReport.from_json(report.to_json()).check(
            max_value={"int_col": 9007199254740992},
            min_value={"float_col": 0},
        )
        if live.to_dict() != reloaded.to_dict():
            wrong.append(f"{route}: live != reloaded")
        for code, col in (("max_value", "int_col"), ("min_value", "float_col")):
            chk = _check(live, code, col)
            if chk.status != "failed":
                wrong.append(f"{route} [{col} {code}]: got {chk.status}")
    assert not wrong, "\n".join(wrong)


def test_cli_flags_and_policy_file(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    csv = tmp_path / "feed.csv"
    csv.write_text(
        "date,value,amount\n2025-01-17,425.12,10\n2025-01-18,-999.99,50\n",
        encoding="utf-8",
    )

    # CLI flags: fail on sentinel value.
    code = entrypoint.main(
        [
            str(csv),
            "--min-value",
            "value=0",
            "--max-value",
            "value=1000",
            "--min-value",
            "amount=10",
            "--max-value",
            "amount=50",
            "--json",
        ]
    )
    assert code == 1
    doc = json.loads(capsys.readouterr().out)
    assert doc["verdict"] == "fail"
    by_key = {(c["code"], c["column"]): c for c in doc["checks"]}
    assert by_key[("min_value", "value")]["status"] == "failed"
    assert by_key[("min_value", "value")]["observed"] == -999.99
    assert by_key[("max_value", "value")]["status"] == "passed"
    assert by_key[("min_value", "amount")]["status"] == "passed"
    assert by_key[("max_value", "amount")]["status"] == "passed"

    # Negative bound via CLI flag passes.
    code = entrypoint.main([str(csv), "--min-value", "value=-999.99", "--json"])
    assert code == 0
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"

    # Policy file keys.
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(
        json.dumps({"min_value": {"value": 0}, "max_value": {"amount": 50}}),
        encoding="utf-8",
    )
    code = entrypoint.main([str(csv), "--policy", str(policy_path), "--json"])
    assert code == 1
    assert json.loads(capsys.readouterr().out)["verdict"] == "fail"

    # CLI flag overrides policy file key.
    code = entrypoint.main(
        [str(csv), "--policy", str(policy_path), "--min-value", "value=-1000", "--json"]
    )
    assert code == 0
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"

    # Inverted bounds via CLI flags -> exit 3 (policy error).
    code = entrypoint.main(
        [str(csv), "--min-value", "amount=100", "--max-value", "amount=50", "--json"]
    )
    assert code == 3
    err = json.loads(capsys.readouterr().out)
    assert err["error"]["kind"] == "policy"

    # Non-finite bound via CLI -> exit 3.
    code = entrypoint.main([str(csv), "--min-value", "amount=nan", "--json"])
    assert code == 3
    err = json.loads(capsys.readouterr().out)
    assert err["error"]["kind"] == "policy"

    # Malformed flag syntax -> exit 3 (argument error).
    with pytest.raises(SystemExit) as excinfo:
        entrypoint.main([str(csv), "--min-value", "amount", "--json"])
    assert excinfo.value.code == 3
    err = json.loads(capsys.readouterr().out)
    assert err["error"]["kind"] == "argument"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"min_value": 0},
        {"max_value": 10},
        {"min_value": {"*": 0}},
        {"max_value": {"*": 10}},
        {"min_value": {"amount": "0"}},
        {"max_value": {"amount": False}},
        {"min_value": {"amount": float("nan")}},
        {"min_value": {"amount": float("inf")}},
        {"min_value": {"amount": float("-inf")}},
        {"max_value": {"amount": float("nan")}},
        {"max_value": {"amount": float("inf")}},
        {"max_value": {"amount": float("-inf")}},
        {"min_value": {"amount": 10}, "max_value": {"amount": 9.9}},
    ],
)
def test_invalid_value_bounds_raise_value_error(kwargs: dict[str, Any]):
    report = dp.profile({"amount": [1, 2, 3]})
    with pytest.raises(ValueError):
        report.check(**kwargs)


@pytest.mark.parametrize(
    "bound",
    [
        2**53 + 1,
        -(2**53) - 1,
        2**60,
        2.0**60,
        Decimal("0.12345678901234567891"),
        Fraction(1, 3),
    ],
    ids=[
        "int_past_2_53",
        "negative_int_past_2_53",
        "int_2_60_prints_as_another_integer",
        "float_2_60_prints_as_another_integer",
        "decimal_past_float_digits",
        "fraction",
    ],
)
def test_a_bound_a_float_cannot_hold_is_refused(bound: Any, tmp_path: Path, capsys: Any):
    # The gate receives an f64. A bound that converts to another number would
    # be compared as that number: max_value=2**53 + 1 failed a column whose
    # maximum is exactly 2**53 + 1.
    report = dp.profile({"id": [1, 2]})
    with pytest.raises(ValueError, match="shortest decimal form"):
        report.check(min_value={"id": bound})
    with pytest.raises(ValueError, match="shortest decimal form"):
        report.check(max_value={"id": bound})

    csv = tmp_path / "ids.csv"
    csv.write_text("id\n1\n2\n", encoding="utf-8")
    with pytest.raises(SystemExit) as excinfo:
        entrypoint.main([str(csv), "--max-value", f"id={bound}", "--json"])
    assert excinfo.value.code == 3
    assert json.loads(capsys.readouterr().out)["error"]["kind"] == "argument"


@pytest.mark.parametrize(
    "bound",
    [2**53, Decimal("0.10"), Fraction(1, 10), 0.1, 99.99],
    ids=["int_2_53", "decimal_0_10", "fraction_1_10", "float_0_1", "float_99_99"],
)
def test_a_bound_a_float_holds_is_accepted(bound: Any):
    report = dp.profile({"x": [0.1, 2.0]})
    assert report.check(max_value={"x": bound}).verdict in {"pass", "fail"}


def test_policy_file_decimal_bounds_keep_their_digits(tmp_path: Path, capsys: Any):
    # json.loads would read 9007199254740993.0 as 9007199254740992.0 and the
    # gate would compare that bound (PR #1453 review); the file is refused as
    # the flag is. Other keys still read floats.
    csv = tmp_path / "ids.csv"
    csv.write_text("id\n1\n2\n", encoding="utf-8")
    policy = tmp_path / "policy.json"

    policy.write_text('{"max_value": {"id": 9007199254740993.0}}', encoding="utf-8")
    assert entrypoint.main([str(csv), "--policy", str(policy), "--json"]) == 3
    error = json.loads(capsys.readouterr().out)["error"]
    assert error["kind"] == "policy" and "shortest decimal form" in error["message"]

    policy.write_text(
        '{"max_value": {"id": 2.50}, "max_null_percentage": {"id": 12.5}}', encoding="utf-8"
    )
    assert entrypoint.main([str(csv), "--policy", str(policy), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"


def test_counts_on_every_route(tmp_path: Path):
    import polars as pl

    data = {
        "amount": [5, -3, -9, 7],
        "wide": [9007199254740993, 9007199254740992, 1, 2],
        "small": [-0.00001, 0.0, 1.0, 1.5],
    }
    bounds: dict[str, tuple[float | None, float | None]] = {
        "amount": (0, 5),
        "wide": (None, 9007199254740992),
        "small": (0, 1),
    }
    rows = [dict(zip(data, row, strict=True)) for row in zip(*data.values(), strict=True)]
    table = pa.table(data)
    csv = tmp_path / "input.csv"
    csv.write_text(
        ",".join(data) + "\n" + "".join(",".join(map(str, row.values())) + "\n" for row in rows)
    )
    parquet = tmp_path / "input.parquet"
    pq.write_table(table, parquet, row_group_size=2)
    js = tmp_path / "input.json"
    js.write_text(json.dumps(rows))
    lines = tmp_path / "input.jsonl"
    lines.write_text("".join(json.dumps(row) + "\n" for row in rows))
    routes: dict[str, Any] = {
        "csv": csv,
        "json": js,
        "jsonl": lines,
        "parquet": parquet,
        "table": table,
        "stream": table.to_reader(max_chunksize=2),
        "pandas": pd.DataFrame(data),
        "polars": pl.DataFrame(data),
        "rows": rows,
        "dict": data,
    }
    reports = {name: dp.profile(src, value_bounds=bounds) for name, src in routes.items()}
    for path in (csv, js, lines, parquet):
        reports[path.suffix + " bytes"] = dp.profile(
            path.read_bytes(), format=path.suffix[1:], value_bounds=bounds
        )
    reports["async"] = asyncio.run(asyncio.to_thread(dp.profile_file, csv, value_bounds=bounds))
    reports["builder"] = dp.Profiler().value_bounds(bounds).profile(csv)
    wrong = []
    for route, r in reports.items():
        for name, (below, above) in {"amount": (2, 1), "wide": (0, 1), "small": (0, 1)}.items():
            low, high = bounds[name]
            expected = {"min": low, "max": high, "below_min": below, "above_max": above}
            for form, doc in [
                ("document", json.loads(r.to_json())["column_profiles"]),
                ("flat", r.to_dict()["columns"]),
            ]:
                got = next(c for c in doc if c["name"] == name).get("value_bounds")
                if got != expected:
                    wrong.append((route, name, form, got))
            for rule, bound, count in [("min_value", low, below), ("max_value", high, above)]:
                if bound is None:
                    continue
                chk = (
                    r.check(min_value={name: bound})
                    if rule == "min_value"
                    else r.check(max_value={name: bound})
                ).checks[0]
                if chk.is_violation != bool(count) or chk.violation_count != (count or None):
                    wrong.append((route, name, rule, chk))
    assert not wrong, wrong


def test_special_values_match_the_extreme():
    wide = 10**15
    cases: list[tuple[str, Any, float, int, int]] = [
        ("spellings", ["1", "1.0", "1e0"], 1, 0, 0),
        ("signed zero", [-0.0, 0.0, -1.0, 1.0], 0, 1, 1),
        ("infinite", [float("inf"), float("-inf"), float("nan"), None, -2.0, 0.0], 0, 1, 0),
        (
            "decimal",
            pa.array(
                [
                    Decimal("999999999999999.99"),
                    Decimal("1000000000000000.00"),
                    Decimal("1000000000000000.01"),
                ]
            ),
            wide,
            1,
            1,
        ),
        ("integer", [-9007199254740993, -9007199254740992], -9007199254740992, 1, 0),
        ("late", ["-3"] * 12000 + ["0.5"], 0, 12000, 1),
    ]
    wrong = []
    for label, values, bound, below, above in cases:
        r = dp.profile(pa.table({"x": values}), value_bounds={"x": (bound, bound)})
        for report in [r, dp.ProfileReport.from_json(r.to_json())]:
            counts = report["x"].value_bounds
            result = report.check(min_value={"x": bound}, max_value={"x": bound})
            for code, key, n in [
                ("min_value", "below_min", below),
                ("max_value", "above_max", above),
            ]:
                c = _check(result, code, "x")
                if (
                    not counts
                    or counts[key] != n
                    or c.is_violation != bool(n)
                    or c.violation_count != (n or None)
                ):
                    wrong.append((label, code, counts, c))
    assert not wrong, wrong


def test_no_numeric_extreme_or_no_bound():
    for values in [
        ["01", "02"],
        ["1,2", "3,4"],
        ["abc"],
        [True, False],
        ["2020-01-01"],
        [None, None],
        [[1], [2]],
        [],
    ]:
        r = dp.profile(pa.table({"x": values}), value_bounds={"x": (0, None), "missing": (0, None)})
        assert all("value_bounds" not in c for c in r.to_dict()["columns"])
        assert all(
            c.violation_count is None for c in r.check(min_value={"x": 0, "missing": 0}).checks
        )
    plain = dp.profile({"x": [-2, 1]})
    assert "value_bounds" not in plain.to_json()
    assert dp.ProfileReport.from_json(plain.to_json())["x"].value_bounds is None
    assert "violation_count" not in plain.check(min_value={"x": 0}).to_json()


def test_command_counts_flags_and_group_policy(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    path = tmp_path / "file.csv"
    path.write_text("region,amount\na,5\na,-3\nb,-9\nb,7\n")
    assert entrypoint.main([str(path), "--min-value", "amount=0"]) == 1
    assert "2 values below" in capsys.readouterr().err
    policy = tmp_path / "policy.json"
    policy.write_text(
        json.dumps({"min_value": {"amount": -5}, "groups": {"min_value": {"amount": 0}}})
    )
    assert (
        entrypoint.main([str(path), "--policy", str(policy), "--group-by", "region", "--json"]) == 1
    )
    checks = json.loads(capsys.readouterr().out)["checks"]
    assert [c.get("violation_count") for c in checks if c["code"] == "min_value"] == [1, 1, 1]


def test_database_record_batches():
    sqlite = pytest.importorskip("adbc_driver_sqlite.dbapi")
    with sqlite.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT 5 AS amount UNION ALL SELECT -3 UNION ALL SELECT -9 UNION ALL SELECT 7")
        r = dp.profile(cur.fetch_record_batch(), value_bounds={"amount": (0, None)})
    assert r.check(min_value={"amount": 0}).violations[0].violation_count == 2


@pytest.mark.parametrize(
    "pair", [(None, None), (1, 0), (float("nan"), None), (True, None), (None, 2**53 + 1)]
)
def test_bad_profiling_bounds(pair: Any):
    with pytest.raises(ValueError):
        dp.profile({"x": [1, 2]}, value_bounds={"x": pair})


def test_invalid_and_null_values_do_not_contribute():
    data = b"x,y\n-2,a\n-3,b\nbad,c\n,d\n" + b"1,e\n" * 100
    report = dp.profile(data, format="csv", value_bounds={"x": (0, 1)})
    assert report["x"].invalid_count == 1
    assert report["x"].value_bounds == {"min": 0, "max": 1, "below_min": 2, "above_max": 0}
    assert (
        dp.ProfileReport.from_dict(report.to_dict())["x"].value_bounds == report["x"].value_bounds
    )
    plain = dp.profile(data, format="csv")
    assert dp.ProfileReport.from_dict(plain.to_dict())["x"].value_bounds is None
    assert report.check(min_value={"x": -2}).checks == plain.check(min_value={"x": -2}).checks


def test_withheld_bounds_stay_out_of_reports():
    data = {"card": [4111111111111111] * 95 + [1, 2, 3, 4], "group": ["a"] * 95 + ["b"] * 4}
    report = dp.profile(
        pa.table(data),
        value_counts=["card"],
        value_bounds={"card": (123456.75, None)},
        group_by="group",
    )
    counts = report["card"].value_counts
    assert counts is not None and counts["state"] == "withheld"
    assert "123456.75" not in report.to_json()
    assert "123456.75" not in json.dumps(report.to_dict())


def test_counts_compare_only_for_the_same_threshold():
    base = dp.profile({"x": [-1, 2]}, value_bounds={"x": (0, 1)})
    current = dp.profile({"x": [-2, -1]}, value_bounds={"x": (0, 2)})
    for baseline in (base, dp.ProfileReport.from_dict(base.to_dict())):
        stats = baseline.compare(current)["columns"]["x"]["statistics"]
        assert stats["below_min"]["delta"] == 1
        assert "above_max" not in stats


def test_partial_count_excludes_unread_violations():
    data = b"amount\n-1\n2\n-3\n-4\n"
    report = dp.profile(data, format="csv", max_rows=2, value_bounds={"amount": (0, None)})
    c = report.check(min_value={"amount": 0}).violations[0]
    assert c.observed == -1 and c.violation_count == 1
    assert "partial scan" in c.message
    assert c.evidence["coverage"] == "incomplete"
