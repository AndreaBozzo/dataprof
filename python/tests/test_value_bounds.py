"""Per-column numeric value bounds (`min_value`, `max_value`) in the quality gate (#908).

`tests/it/value_bounds.rs` is the Rust twin. Here we cover Python routes
(dicts, list-of-dicts, CSV/JSON/JSONL files and bytes, async bytes, Parquet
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
from dataprof.asyncio import profile_bytes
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

    truncated = dp.profile_file(path, max_rows=20)
    sampled = dp.profile_file(path, sampling=dp.SamplingStrategy.systematic(5))

    for label, report, expected_gap in (
        ("truncated", truncated, "truncated"),
        ("sampled", sampled, "sampled"),
    ):
        for scope in ("full_source", "observed"):
            res = report.check(min_value={"bad": 0}, scope=scope)
            assert res.verdict == "fail", f"{label} {scope}"
            assert _check(res, "min_value", "bad").status == "failed"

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
        "csv file (incremental)": lambda: dp.profile_file(csv_path, engine="incremental"),
        "csv file (columnar)": lambda: dp.profile_file(csv_path, engine="columnar"),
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


def test_async_bytes_value_bounds():
    csv_bytes = b"int_col,float_col\n100,10.5\n9007199254740993,-999.99\n"
    report = asyncio.run(profile_bytes(csv_bytes, format="csv"))
    result = report.check(
        max_value={"int_col": 9007199254740992},
        min_value={"float_col": 0},
    )
    assert result.verdict == "fail"
    assert _check(result, "max_value", "int_col").status == "failed"
    assert _check(result, "min_value", "float_col").status == "failed"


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
