"""Composite keys count two spellings of one binary float as one key (#1497)."""

from __future__ import annotations

import asyncio
import importlib.util
import json
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import dataprof as dp
import dataprof.asyncio as dpa
import pytest
from dataprof.check import __main__ as entrypoint

GROUPS = [["v", "k"], ["v"]]


def _csv_text(rows: list[tuple[str, str]]) -> str:
    return "v,k\n" + "".join(f"{v},{k}\n" for v, k in rows)


def _json_texts(rows: list[tuple[str, str]], *, numeric_v: bool) -> tuple[str, str]:
    objects = [
        f'{{"v":{v},"k":"{k}"}}' if numeric_v else f'{{"v":"{v}","k":"{k}"}}' for v, k in rows
    ]
    return "[" + ",".join(objects) + "]", "\n".join(objects) + "\n"


def _check_report(
    route: str,
    case: str,
    report: dp.ProfileReport,
    *,
    distinct: int,
    repeated: int,
    sample: list[str] | None,
    verdict: str,
    wrong: list[str],
) -> None:
    keys = report.composite_keys
    if not keys or len(keys) != 2:
        wrong.append(f"{route} [{case}]: expected 2 composite key groups, got {keys!r}")
        return
    for summary in keys:
        group_sample = (
            sample if summary["columns"] == ["v", "k"] else (None if sample is None else sample[:1])
        )
        got = (summary["distinct_keys"], summary["repeated_rows"])
        if got != (distinct, repeated):
            wrong.append(
                f"{route} [{case}] {summary['columns']}: "
                f"expected ({distinct}, {repeated}), got {got}"
            )
        if group_sample is not None and summary["sample_repeated_keys"] != [group_sample]:
            wrong.append(
                f"{route} [{case}] {summary['columns']} samples: "
                f"expected {[group_sample]!r}, got {summary['sample_repeated_keys']!r}"
            )
    for form, candidate in (
        ("live", report),
        ("json", dp.ProfileReport.from_json(report.to_json())),
    ):
        got_verdict = candidate.check(unique_columns=GROUPS).verdict
        if got_verdict != verdict:
            wrong.append(f"{route} [{case}] {form}: expected {verdict}, got {got_verdict}")


CASES: list[dict[str, Any]] = [
    {
        "label": "0.1 vs 0.10000000000000001",
        "rows": [("0.1", "x"), ("0.10000000000000001", "x")],
        "json_numeric": True,
        "floats": [0.1, 0.1],
        "distinct": 1,
        "repeated": 1,
        "sample": ["0.1", "x"],
        "verdict": "fail",
    },
    {
        "label": "0.10000000000000001 before 0.1",
        "rows": [("0.10000000000000001", "x"), ("0.1", "x")],
        "json_numeric": True,
        "floats": [0.1, 0.1],
        "distinct": 1,
        "repeated": 1,
        "sample": ["0.1", "x"],
        "verdict": "fail",
    },
    {
        "label": "integer before float spellings",
        "rows": [("1", "a"), ("0.1", "x"), ("0.10000000000000001", "x")],
        "json_numeric": True,
        "floats": [1.0, 0.1, 0.1],
        "distinct": 2,
        "repeated": 1,
        "sample": ["0.1", "x"],
        "verdict": "fail",
    },
    {
        "label": "-0.0 vs 0.0",
        "rows": [("-0.0", "x"), ("0.0", "x")],
        "json_numeric": True,
        "floats": [-0.0, 0.0],
        "distinct": 1,
        "repeated": 1,
        "sample": ["0", "x"],
        "verdict": "fail",
    },
    {
        "label": "1e1 vs 10.0",
        "rows": [("1e1", "x"), ("10.0", "x")],
        "json_numeric": True,
        "floats": [10.0, 10.0],
        "distinct": 1,
        "repeated": 1,
        "sample": ["10", "x"],
        "verdict": "fail",
    },
    {
        "label": "subnormal 5e-324 padded",
        "rows": [("5e-324", "x"), ("4.9406564584124654e-324", "x")],
        "json_numeric": True,
        "floats": [5e-324, 5e-324],
        "distinct": 1,
        "repeated": 1,
        "sample": None,
        "verdict": "fail",
    },
    {
        "label": "1 vs 01 text digit code",
        "rows": [("1", "x"), ("01", "x")],
        "json_numeric": False,
        "floats": None,
        "distinct": 2,
        "repeated": 0,
        "sample": None,
        "verdict": "pass",
    },
]


def test_float_spellings_match_across_sync_routes_and_cli(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    has_pyarrow = importlib.util.find_spec("pyarrow") is not None
    has_pandas = importlib.util.find_spec("pandas") is not None
    has_polars = importlib.util.find_spec("polars") is not None

    wrong: list[str] = []
    for index, case in enumerate(CASES):
        label = case["label"]
        rows: list[tuple[str, str]] = case["rows"]
        csv_text = _csv_text(rows)
        json_text, jsonl_text = _json_texts(rows, numeric_v=case["json_numeric"])
        csv_path = tmp_path / f"case_{index}.csv"
        json_path = tmp_path / f"case_{index}.json"
        jsonl_path = tmp_path / f"case_{index}.jsonl"
        csv_path.write_text(csv_text, encoding="utf-8")
        json_path.write_text(json_text, encoding="utf-8")
        jsonl_path.write_text(jsonl_text, encoding="utf-8")

        routes: dict[str, Callable[[], dp.ProfileReport]] = {
            "CSV auto": lambda p=csv_path: dp.profile_file(p, unique_keys=GROUPS),
            "CSV incremental": lambda p=csv_path: dp.profile_file(
                p, engine="incremental", unique_keys=GROUPS
            ),
            "CSV columnar": lambda p=csv_path: dp.profile_file(
                p, engine="columnar", unique_keys=GROUPS
            ),
            "CSV bytes": lambda b=csv_text.encode(): dp.profile(
                b, format="csv", unique_keys=GROUPS
            ),
            "JSON file": lambda p=json_path: dp.profile(p, unique_keys=GROUPS),
            "JSON bytes": lambda b=json_text.encode(): dp.profile(
                b, format="json", unique_keys=GROUPS
            ),
            "JSONL file": lambda p=jsonl_path: dp.profile(p, unique_keys=GROUPS),
            "JSONL bytes": lambda b=jsonl_text.encode(): dp.profile(
                b, format="jsonl", unique_keys=GROUPS
            ),
            "dict of strings": lambda r=rows: dp.profile(
                {"v": [v for v, _ in r], "k": [k for _, k in r]}, unique_keys=GROUPS
            ),
            "records of strings": lambda r=rows: dp.profile(
                [{"v": v, "k": k} for v, k in r], unique_keys=GROUPS
            ),
        }

        if has_pyarrow:
            import pyarrow as pa
            import pyarrow.parquet as pq

            v_vals = [v for v, _ in rows]
            k_vals = [k for _, k in rows]
            for kind in ("string", "large_string", "string_view"):
                arr_type = getattr(pa, kind)()
                str_table = pa.table(
                    {"v": pa.array(v_vals, arr_type), "k": pa.array(k_vals, arr_type)}
                )
                routes[f"Arrow {kind}"] = lambda t=str_table: dp.profile(t, unique_keys=GROUPS)
            dict_table = pa.table(
                {
                    "v": pa.array(v_vals).dictionary_encode(),
                    "k": pa.array(k_vals).dictionary_encode(),
                }
            )
            routes["Arrow dictionary<string>"] = lambda t=dict_table: dp.profile(
                t, unique_keys=GROUPS
            )
            base_str_table = pa.table({"v": v_vals, "k": k_vals})
            routes["Arrow string stream"] = lambda t=base_str_table: dp.profile(
                t.to_reader(max_chunksize=1), unique_keys=GROUPS
            )
            str_parquet = tmp_path / f"case_{index}_str.parquet"
            pq.write_table(base_str_table, str_parquet, row_group_size=1)
            routes["Parquet string file"] = lambda p=str_parquet: dp.profile(p, unique_keys=GROUPS)
            routes["Parquet string bytes"] = lambda p=str_parquet: dp.profile(
                p.read_bytes(), format="parquet", unique_keys=GROUPS
            )

            if case["floats"] is not None:
                f64_table = pa.table(
                    {"v": pa.array(case["floats"], pa.float64()), "k": pa.array(k_vals)}
                )
                routes["Arrow float64"] = lambda t=f64_table: dp.profile(t, unique_keys=GROUPS)
                routes["Arrow float64 stream"] = lambda t=f64_table: dp.profile(
                    t.to_reader(max_chunksize=1), unique_keys=GROUPS
                )
                f64_parquet = tmp_path / f"case_{index}_f64.parquet"
                pq.write_table(f64_table, f64_parquet, row_group_size=1)
                routes["Parquet float64 file"] = lambda p=f64_parquet: dp.profile(
                    p, unique_keys=GROUPS
                )
                routes["Parquet float64 bytes"] = lambda p=f64_parquet: dp.profile(
                    p.read_bytes(), format="parquet", unique_keys=GROUPS
                )

        if has_pandas:
            import pandas as pd

            str_df = pd.DataFrame({"v": [v for v, _ in rows], "k": [k for _, k in rows]})
            routes["pandas string"] = lambda df=str_df: dp.profile(df, unique_keys=GROUPS)
            if case["floats"] is not None:
                f64_df = pd.DataFrame({"v": case["floats"], "k": [k for _, k in rows]})
                routes["pandas float64"] = lambda df=f64_df: dp.profile(df, unique_keys=GROUPS)

        if has_polars:
            import polars as pl

            str_pl = pl.DataFrame({"v": [v for v, _ in rows], "k": [k for _, k in rows]})
            routes["polars string"] = lambda df=str_pl: dp.profile(df, unique_keys=GROUPS)
            if case["floats"] is not None:
                f64_pl = pl.DataFrame({"v": case["floats"], "k": [k for _, k in rows]})
                routes["polars float64"] = lambda df=f64_pl: dp.profile(df, unique_keys=GROUPS)

        for route_name, run in routes.items():
            try:
                report = run()
            except Exception as exc:
                wrong.append(f"{route_name} [{label}]: raised {exc!r}")
                continue
            _check_report(
                route_name,
                label,
                report,
                distinct=case["distinct"],
                repeated=case["repeated"],
                sample=case["sample"],
                verdict=case["verdict"],
                wrong=wrong,
            )

        # CLI --unique-key over CSV and JSONL files.
        expected_code = 1 if case["verdict"] == "fail" else 0
        for cli_label, source_path in (("CLI CSV", csv_path), ("CLI JSONL", jsonl_path)):
            capsys.readouterr()
            code = entrypoint.main([str(source_path), "--unique-key", "v,k", "--json"])
            captured = capsys.readouterr()
            if code != expected_code:
                wrong.append(
                    f"{cli_label} [{label}]: expected exit {expected_code}, "
                    f"got {code} ({captured.err.strip()})"
                )
            else:
                payload = json.loads(captured.out)
                if payload["verdict"] != case["verdict"]:
                    wrong.append(
                        f"{cli_label} [{label}]: expected verdict {case['verdict']}, "
                        f"got {payload['verdict']}"
                    )

    assert not wrong, "\n".join(wrong)


def test_async_routes_normalize_float_spellings(tmp_path: Path) -> None:
    wrong: list[str] = []

    async def verify() -> None:
        for index, case in enumerate(CASES):
            label = case["label"]
            rows: list[tuple[str, str]] = case["rows"]
            csv_text = _csv_text(rows)
            json_text, jsonl_text = _json_texts(rows, numeric_v=case["json_numeric"])
            csv_path = tmp_path / f"async_{index}.csv"
            csv_path.write_text(csv_text, encoding="utf-8")
            routes = {
                "async CSV file": lambda p=csv_path: dpa.profile_file(p, unique_keys=GROUPS),
                "async CSV bytes": lambda b=csv_text.encode(): dpa.profile_bytes(
                    b, format="csv", unique_keys=GROUPS
                ),
                "async JSON bytes": lambda b=json_text.encode(): dpa.profile_bytes(
                    b, format="json", unique_keys=GROUPS
                ),
                "async JSONL bytes": lambda b=jsonl_text.encode(): dpa.profile_bytes(
                    b, format="jsonl", unique_keys=GROUPS
                ),
            }
            for route_name, run in routes.items():
                try:
                    report = await run()
                except Exception as exc:
                    wrong.append(f"{route_name} [{label}]: raised {exc!r}")
                    continue
                _check_report(
                    route_name,
                    label,
                    report,
                    distinct=case["distinct"],
                    repeated=case["repeated"],
                    sample=case["sample"],
                    verdict=case["verdict"],
                    wrong=wrong,
                )

    asyncio.run(verify())
    assert not wrong, "\n".join(wrong)


def test_integer_column_with_rare_zero_padded_code_stays_distinct() -> None:
    rows = [("1", "x"), ("01", "x")] + [(str(i), "x") for i in range(2, 150)]
    report = dp.profile(_csv_text(rows).encode(), format="csv", unique_keys=GROUPS)
    v_col = report["v"]
    assert v_col.data_type == "integer"
    assert report.composite_keys is not None
    assert (
        report.composite_keys[0]["distinct_keys"],
        report.composite_keys[0]["repeated_rows"],
    ) == (150, 0)
    assert report.check(unique_columns=GROUPS).verdict == "pass"


def test_declared_decimal_keys_keep_distinct_digits(tmp_path: Path) -> None:
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    has_pandas = importlib.util.find_spec("pandas") is not None
    has_polars = importlib.util.find_spec("polars") is not None

    cases = [
        (
            "distinct 0.1 vs 0.10000000000000001",
            pa.array([Decimal("0.1"), Decimal("0.10000000000000001")], pa.decimal128(18, 17)),
            2,
            0,
            None,
            "pass",
        ),
        (
            "equal 0.10 vs 0.1",
            pa.array([Decimal("0.10"), Decimal("0.1")], pa.decimal128(5, 2)),
            1,
            1,
            ["0.1", "x"],
            "fail",
        ),
    ]

    wrong: list[str] = []
    for index, (label, values, distinct, repeated, sample, verdict) in enumerate(cases):
        table = pa.table({"v": values, "k": pa.array(["x", "x"])})
        parquet_path = tmp_path / f"dec_{index}.parquet"
        pq.write_table(table, parquet_path)
        routes: dict[str, Callable[[], dp.ProfileReport]] = {
            "Arrow decimal": lambda t=table: dp.profile(t, unique_keys=GROUPS),
            "Arrow decimal stream": lambda t=table: dp.profile(
                t.to_reader(max_chunksize=1), unique_keys=GROUPS
            ),
            "Parquet decimal file": lambda p=parquet_path: dp.profile(p, unique_keys=GROUPS),
            "Parquet decimal bytes": lambda p=parquet_path: dp.profile(
                p.read_bytes(), format="parquet", unique_keys=GROUPS
            ),
        }
        if has_pandas:
            import pandas as pd

            pdf = table.to_pandas(types_mapper=pd.ArrowDtype)
            routes["pandas ArrowDtype decimal"] = lambda df=pdf: dp.profile(df, unique_keys=GROUPS)
        if has_polars:
            import polars as pl

            pldf = pl.from_arrow(table)
            routes["polars Decimal"] = lambda df=pldf: dp.profile(df, unique_keys=GROUPS)

        for route_name, run in routes.items():
            try:
                report = run()
            except Exception as exc:
                wrong.append(f"{route_name} [{label}]: raised {exc!r}")
                continue
            _check_report(
                route_name,
                label,
                report,
                distinct=distinct,
                repeated=repeated,
                sample=sample,
                verdict=verdict,
                wrong=wrong,
            )

    assert not wrong, "\n".join(wrong)
