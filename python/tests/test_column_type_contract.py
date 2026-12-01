"""Declared per-column type contracts (``column_types``) in the quality gate (#1025).

``tests/it/column_type_contract.rs`` is the Rust twin. This suite also exercises
the Python in-memory routes (pandas, polars, Arrow table and C stream, dict,
list of dicts), saved-and-loaded round trips, ``check(column_types=...)``, CLI
``--column-type``, and policy-file ``column_types``.
"""

from __future__ import annotations

import datetime as dt
import io
import json
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

try:
    import dataprof as dp
    from dataprof._gate import QualityCheck, QualityGateResult
    from dataprof.check import __main__ as entrypoint
except ImportError:
    pytest.skip(
        "dataprof native extension not built. Run: maturin develop",
        allow_module_level=True,
    )


def _check(result: QualityGateResult, column: str) -> QualityCheck:
    matches = [c for c in result.checks if c.code == "column_type" and c.column == column]
    assert len(matches) == 1, f"expected one column_type check for {column}, got {result.checks}"
    return matches[0]


def test_pass_fail_all_null_not_profiled_across_every_python_route(tmp_path: Path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    pd = pytest.importorskip("pandas")
    rows = [
        {
            "id": 1,
            "amount": 12.5,
            "created_at": "2025-01-17",
            "active": True,
            "note": "alpha",
            "empty_col": None,
        },
        {
            "id": 2,
            "amount": 25.75,
            "created_at": "2025-01-18",
            "active": False,
            "note": "beta",
            "empty_col": None,
        },
        {
            "id": 3,
            "amount": 30.0,
            "created_at": "2025-01-19",
            "active": True,
            "note": "gamma",
            "empty_col": None,
        },
    ]

    csv_bytes = (
        b"id,amount,created_at,active,note,empty_col\n"
        b"1,12.5,2025-01-17,true,alpha,\n"
        b"2,25.75,2025-01-18,false,beta,\n"
        b"3,30.0,2025-01-19,true,gamma,\n"
    )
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
            "id": pa.array([1, 2, 3], type=pa.int64()),
            "amount": pa.array(
                [Decimal("12.50"), Decimal("25.75"), Decimal("30.00")],
                type=pa.decimal128(12, 2),
            ),
            "created_at": pa.array(
                [dt.date(2025, 1, 17), dt.date(2025, 1, 18), dt.date(2025, 1, 19)],
                type=pa.date32(),
            ),
            "active": pa.array([True, False, True], type=pa.bool_()),
            "note": pa.array(["alpha", "beta", "gamma"], type=pa.string()),
            "empty_col": pa.array([None, None, None], type=pa.int64()),
        }
    )
    pq_path = tmp_path / "data.parquet"
    pq.write_table(arrow_table, pq_path)
    pq_buf = io.BytesIO()
    pq.write_table(arrow_table, pq_buf)
    pq_bytes = pq_buf.getvalue()

    df = pd.DataFrame(
        {
            "id": pd.Series([1, 2, 3], dtype="int64"),
            "amount": pd.Series([12.5, 25.75, 30.0], dtype="float64"),
            "created_at": pd.to_datetime(["2025-01-17", "2025-01-18", "2025-01-19"]),
            "active": pd.Series([True, False, True], dtype="bool"),
            "note": pd.Series(["alpha", "beta", "gamma"], dtype="object"),
            "empty_col": pd.Series([pd.NA, pd.NA, pd.NA], dtype="Int64"),
        }
    )

    col_dict: dict[str, list[Any]] = {
        "id": [1, 2, 3],
        "amount": [12.5, 25.75, 30.0],
        "created_at": ["2025-01-17", "2025-01-18", "2025-01-19"],
        "active": [True, False, True],
        "note": ["alpha", "beta", "gamma"],
        "empty_col": [None, None, None],
    }

    routes: dict[str, tuple[Callable[[], dp.ProfileReport], tuple[str, str] | None]] = {
        "csv file (incremental)": (
            lambda: dp.profile_file(csv_path, engine="incremental"),
            None,
        ),
        "csv file (columnar)": (
            lambda: dp.profile_file(csv_path, engine="columnar"),
            None,
        ),
        "csv bytes": (lambda: dp.profile(csv_bytes, format="csv"), None),
        "json file": (lambda: dp.profile_file(json_path), None),
        "json bytes": (lambda: dp.profile(json_bytes, format="json"), None),
        "jsonl file": (lambda: dp.profile_file(jsonl_path), None),
        "jsonl bytes": (lambda: dp.profile(jsonl_bytes, format="jsonl"), None),
        "parquet file": (
            lambda: dp.profile_file(pq_path),
            ("amount", "inferred as float from arrow decimal128(12, 2)"),
        ),
        "parquet bytes": (
            lambda: dp.profile(pq_bytes, format="parquet"),
            ("amount", "inferred as float from arrow decimal128(12, 2)"),
        ),
        "arrow table": (
            lambda: dp.profile(arrow_table),
            ("amount", "inferred as float from arrow decimal128(12, 2)"),
        ),
        "arrow c stream": (
            lambda: dp.profile(arrow_table.to_reader()),
            ("amount", "inferred as float from arrow decimal128(12, 2)"),
        ),
        "pandas": (
            lambda: dp.profile(df),
            ("amount", "inferred as float from pandas float64"),
        ),
        "dict": (lambda: dp.profile(col_dict), None),
        "list of dicts": (lambda: dp.profile(rows), None),
    }

    try:
        import polars as pl
    except ImportError:
        pl = None
    if pl is not None:
        routes["polars"] = (
            lambda: dp.profile(pl.from_arrow(arrow_table)),
            ("amount", "inferred as float from arrow decimal128(12, 2)"),
        )

    pass_types = {
        "id": "integer",
        "amount": "float",
        "created_at": "date",
        "active": "boolean",
        "note": "string",
    }
    mixed_types = {
        "id": "integer",
        "amount": "integer",
        "empty_col": "integer",
        "absent": "string",
    }

    wrong: list[str] = []
    for route, (build, expected_native) in routes.items():
        report = build()
        saved_path = tmp_path / f"{route.replace(' ', '_').replace('(', '').replace(')', '')}.json"
        report.save(saved_path)

        candidates = [
            ("live", report),
            ("load", dp.ProfileReport.load(saved_path)),
            ("from_json", dp.ProfileReport.from_json(report.to_json())),
            ("from_dict(canonical)", dp.ProfileReport.from_dict(json.loads(report.to_json()))),
        ]

        live_pass = report.check(column_types=pass_types)
        if live_pass.verdict != "pass":
            wrong.append(f"{route}: pass verdict={live_pass.verdict}")
        if expected_native is not None:
            col, phrase = expected_native
            msg = _check(live_pass, col).message
            if phrase not in msg:
                wrong.append(f"{route} [{col}]: message {msg!r} missing {phrase!r}")

        live_mixed = report.check(column_types=mixed_types)
        if live_mixed.verdict != "fail":
            wrong.append(f"{route}: mixed verdict={live_mixed.verdict}")

        for label, candidate in candidates[1:]:
            if candidate.check(column_types=pass_types).to_dict() != live_pass.to_dict():
                wrong.append(f"{route} ({label}): pass reloaded != live")
            if candidate.check(column_types=mixed_types).to_dict() != live_mixed.to_dict():
                wrong.append(f"{route} ({label}): mixed reloaded != live")

        expected_outcomes = [
            ("id", "passed", "integer", None),
            ("amount", "failed", "float", None),
            ("empty_col", "not_evaluated", None, {"reason": "not_assessed"}),
            ("absent", "not_evaluated", None, {"reason": "column_not_profiled"}),
        ]
        for col, want_status, want_obs, want_reason in expected_outcomes:
            chk = _check(live_mixed, col)
            if chk.status != want_status:
                wrong.append(f"{route} [{col}]: status {chk.status!r} != {want_status!r}")
            if chk.observed != want_obs:
                wrong.append(f"{route} [{col}]: observed {chk.observed!r} != {want_obs!r}")
            if chk.reason != want_reason:
                wrong.append(f"{route} [{col}]: reason {chk.reason!r} != {want_reason!r}")

        if _check(live_mixed, "id").expected != {"comparison": "is_type", "value": "integer"}:
            wrong.append(f"{route} [id]: expected={_check(live_mixed, 'id').expected!r}")
        if "all-null" not in _check(live_mixed, "empty_col").message:
            wrong.append(
                f"{route} [empty_col]: message={_check(live_mixed, 'empty_col').message!r}"
            )

    assert not wrong, "\n".join(wrong)

    # Flat to_dict() summary is refused by check() by design, as for every other gate rule.
    flat = dp.ProfileReport.from_dict(dp.profile(col_dict).to_dict())
    with pytest.raises(ValueError, match=r"flat to_dict\(\) summary"):
        flat.check(column_types={"id": "integer"})


def test_identifier_satisfies_string_and_identifier_requires_identifier(tmp_path: Path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    pd = pytest.importorskip("pandas")
    csv_path = tmp_path / "ids.csv"
    csv_path.write_text("code,label\nA-1,alpha\nA-2,beta\nA-3,gamma\n", encoding="utf-8")
    jsonl_path = tmp_path / "ids.jsonl"
    jsonl_path.write_text(
        '{"code": "A-1", "label": "alpha"}\n{"code": "A-2", "label": "beta"}\n',
        encoding="utf-8",
    )
    table = pa.table(
        {
            "code": pa.array(["A-1", "A-2", "A-3"], type=pa.string()),
            "label": pa.array(["alpha", "beta", "gamma"], type=pa.string()),
        }
    )
    pq_path = tmp_path / "ids.parquet"
    pq.write_table(table, pq_path)
    df = pd.DataFrame({"code": ["A-1", "A-2", "A-3"], "label": ["alpha", "beta", "gamma"]})

    routes: dict[str, Callable[[], dp.ProfileReport]] = {
        "csv incremental": lambda: dp.profile_file(
            csv_path, engine="incremental", identifier_columns=["code"]
        ),
        "csv columnar": lambda: dp.profile_file(
            csv_path, engine="columnar", identifier_columns=["code"]
        ),
        "jsonl": lambda: dp.profile_file(jsonl_path, identifier_columns=["code"]),
        "parquet": lambda: dp.profile_file(pq_path, identifier_columns=["code"]),
        "arrow": lambda: dp.profile(table, identifier_columns=["code"]),
        "pandas": lambda: dp.profile(df, identifier_columns=["code"]),
        "dict": lambda: dp.profile(
            {"code": ["A-1", "A-2", "A-3"], "label": ["alpha", "beta", "gamma"]},
            identifier_columns=["code"],
        ),
    }

    wrong: list[str] = []
    for route, build in routes.items():
        report = build()
        as_string = report.check(column_types={"code": "string"})
        chk = _check(as_string, "code")
        if chk.status != "passed" or chk.observed != "identifier":
            wrong.append(f"{route} [code as string]: status={chk.status}, observed={chk.observed}")

        as_ident = report.check(column_types={"code": "identifier", "label": "identifier"})
        if _check(as_ident, "code").status != "passed":
            wrong.append(f"{route} [code as identifier]: {_check(as_ident, 'code').status}")
        if _check(as_ident, "label").status != "failed":
            wrong.append(f"{route} [label as identifier]: {_check(as_ident, 'label').status}")

        as_int = report.check(column_types={"code": "integer"})
        if _check(as_int, "code").status != "failed":
            wrong.append(f"{route} [code as integer]: {_check(as_int, 'code').status}")

    assert not wrong, "\n".join(wrong)


def test_partial_scan_on_text_inferred_vs_declared_schema_columns(tmp_path: Path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    pd = pytest.importorskip("pandas")
    # Text-inferred CSV: truncated and sampled are both evidence_incomplete under full_source
    # (for both match and mismatch) and decided under observed.
    csv_path = tmp_path / "rows.csv"
    csv_path.write_text(
        "id,note\n" + "".join(f"{i},row-{i}\n" for i in range(1, 101)),
        encoding="utf-8",
    )
    truncated = dp.profile_file(csv_path, max_rows=20)
    sampled = dp.profile_file(csv_path, sampling=dp.SamplingStrategy.systematic(5))

    wrong: list[str] = []
    for label, report, gap in (
        ("truncated", truncated, "truncated"),
        ("sampled", sampled, "sampled"),
    ):
        full = report.check(column_types={"id": "integer", "note": "integer"}, scope="full_source")
        if full.verdict != "inconclusive":
            wrong.append(f"{label} csv full_source: verdict={full.verdict}")
        for col in ("id", "note"):
            chk = _check(full, col)
            if chk.reason != {"reason": "evidence_incomplete", "gap": gap}:
                wrong.append(f"{label} csv full_source [{col}]: reason={chk.reason}")

        obs = report.check(column_types={"id": "integer", "note": "integer"}, scope="observed")
        if obs.verdict != "fail":
            wrong.append(f"{label} csv observed: verdict={obs.verdict}")
        if _check(obs, "id").status != "passed" or _check(obs, "note").status != "failed":
            wrong.append(f"{label} csv observed: statuses wrong")

    # Parquet / Arrow / pandas partial scans: declared non-text columns settle under full_source,
    # whereas Arrow string and pandas object/string/category do not.
    n = 40
    table = pa.table(
        {
            "id": pa.array(list(range(1, n + 1)), type=pa.int64()),
            "amount": pa.array(
                [Decimal(f"{i}.50") for i in range(1, n + 1)], type=pa.decimal128(12, 2)
            ),
            "text_digits": pa.array([str(i) for i in range(1, n + 1)], type=pa.string()),
        }
    )
    pq_path = tmp_path / "typed.parquet"
    pq.write_table(table, pq_path)

    df = pd.DataFrame(
        {
            "id": pd.Series(list(range(1, n + 1)), dtype="int64"),
            "amount": pd.Series([i + 0.5 for i in range(1, n + 1)], dtype="float64"),
            "text_digits": pd.Series([str(i) for i in range(1, n + 1)], dtype="object"),
            "cat_digits": pd.Categorical([str(i % 3) for i in range(n)]),
        }
    )

    typed_partial_routes = [
        ("parquet", dp.profile_file(pq_path, max_rows=10), ["text_digits"]),
        ("arrow", dp.profile(table, max_rows=10), ["text_digits"]),
        ("pandas", dp.profile(df, max_rows=10), ["text_digits", "cat_digits"]),
    ]

    for label, report, re_inferred_cols in typed_partial_routes:
        settled_pass = report.check(
            column_types={"id": "integer", "amount": "float"}, scope="full_source"
        )
        if settled_pass.verdict != "pass":
            wrong.append(f"{label} settled pass: verdict={settled_pass.verdict}")

        settled_fail = report.check(column_types={"id": "string"}, scope="full_source")
        if settled_fail.verdict != "fail" or _check(settled_fail, "id").status != "failed":
            wrong.append(f"{label} settled fail: verdict={settled_fail.verdict}")

        for col in re_inferred_cols:
            res_full = report.check(column_types={col: "integer"}, scope="full_source")
            chk_full = _check(res_full, col)
            if chk_full.reason != {"reason": "evidence_incomplete", "gap": "truncated"}:
                wrong.append(f"{label} full_source [{col}]: reason={chk_full.reason}")

            res_obs = report.check(column_types={col: "integer"}, scope="observed")
            if _check(res_obs, col).status != "passed":
                wrong.append(f"{label} observed [{col}]: status={_check(res_obs, col).status}")

    assert not wrong, "\n".join(wrong)


def test_unknown_type_and_bad_policy_shapes(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    report = dp.profile({"id": [1, 2], "name": ["a", "b"]})

    for bad in (
        "integer",
        {"*": "integer"},
        {"id": "decimal"},
        {"id": "Integer"},
        {"id": ""},
        {"id": 42},
        {1: "integer"},
    ):
        with pytest.raises(ValueError, match="column_types"):
            report.check(column_types=bad)  # ty: ignore[invalid-argument-type]

    # Also test Rust layer rejects an unknown type directly.
    with pytest.raises(ValueError, match="column_types"):
        report._native_report.quality_gate_json(column_types=[("id", "decimal")])

    csv_path = tmp_path / "feed.csv"
    csv_path.write_text("id,name\n1,a\n2,b\n", encoding="utf-8")

    # CLI unknown type -> exit 3, kind=policy, no file path.
    code = entrypoint.main([str(csv_path), "--column-type", "id=decimal", "--json"])
    assert code == 3
    err = json.loads(capsys.readouterr().out)["error"]
    assert err["kind"] == "policy"
    assert "path" not in err

    # An unknown name is refused even when a later flag names the same column.
    code = entrypoint.main(
        [str(csv_path), "--column-type", "id=decimal", "--column-type", "id=integer", "--json"]
    )
    assert code == 3
    err = json.loads(capsys.readouterr().out)["error"]
    assert err["kind"] == "policy"
    assert "decimal" in err["message"]

    # CLI malformed syntax (no '=') -> exit 3, kind=argument.
    with pytest.raises(SystemExit) as excinfo:
        entrypoint.main([str(csv_path), "--column-type", "id", "--json"])
    assert excinfo.value.code == 3
    err = json.loads(capsys.readouterr().out)["error"]
    assert err["kind"] == "argument"

    # Policy file with unknown type -> exit 3, kind=policy, names policy file.
    bad_policy = tmp_path / "bad_policy.json"
    bad_policy.write_text(json.dumps({"column_types": {"id": "decimal"}}), encoding="utf-8")
    code = entrypoint.main([str(csv_path), "--policy", str(bad_policy), "--json"])
    assert code == 3
    err = json.loads(capsys.readouterr().out)["error"]
    assert err["kind"] == "policy"
    assert err["path"] == str(bad_policy)


def test_cli_flag_and_policy_file_round_trip(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    csv_path = tmp_path / "feed.csv"
    csv_path.write_text(
        "id,amount,note\n1,12.5,alpha\n2,25.0,beta\n",
        encoding="utf-8",
    )

    # Repeatable --column-type passing.
    code = entrypoint.main(
        [
            str(csv_path),
            "--column-type",
            "id=integer",
            "--column-type",
            "amount=float",
            "--column-type",
            "note=string",
            "--json",
        ]
    )
    assert code == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc["verdict"] == "pass"
    by_col = {c["column"]: c for c in doc["checks"]}
    assert by_col["id"]["code"] == "column_type"
    assert by_col["id"]["expected"] == {"comparison": "is_type", "value": "integer"}
    assert by_col["id"]["observed"] == "integer"

    # CLI failure.
    code = entrypoint.main([str(csv_path), "--column-type", "amount=integer", "--json"])
    assert code == 1
    doc = json.loads(capsys.readouterr().out)
    assert doc["verdict"] == "fail"
    assert doc["checks"][0]["status"] == "failed"
    assert doc["checks"][0]["observed"] == "float"

    # Policy file round trip.
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(
        json.dumps({"column_types": {"id": "integer", "amount": "integer"}}),
        encoding="utf-8",
    )
    code = entrypoint.main([str(csv_path), "--policy", str(policy_path), "--json"])
    assert code == 1
    doc = json.loads(capsys.readouterr().out)
    assert doc["verdict"] == "fail"

    # CLI --column-type replaces policy file's column_types entry in full.
    code = entrypoint.main(
        [str(csv_path), "--policy", str(policy_path), "--column-type", "id=integer", "--json"]
    )
    assert code == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc["verdict"] == "pass"
    assert [c["column"] for c in doc["checks"]] == ["id"]


def test_accepted_type_names_are_the_schema_data_types():
    """`column_types` validates names against `_DATA_TYPES`, a copy of the
    Rust `DataType::name()` spellings. The committed report schema is
    generated from Rust and guarded against drift there, so a variant added in
    Rust and missing here fails this test instead of being refused as unknown."""
    from dataprof._report_schema import _DATA_TYPES

    schema_path = (
        Path(__file__).resolve().parents[2] / "docs" / "schema" / "profile-report.v1.schema.json"
    )
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    assert list(_DATA_TYPES) == schema["$defs"]["PythonDataType"]["enum"]
