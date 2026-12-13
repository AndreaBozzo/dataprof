"""Per-source null vocabularies across the Python profiling surface (#846)."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
from collections import UserDict
from collections.abc import Sequence
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import dataprof as dp
import pytest
from _provenance import without_native_type
from dataprof import interop
from dataprof.agent import AgentGuard, SandboxPolicy
from dataprof.check import __main__ as command

MARKERS = ["-", "?", "n.d.", "-200"]
TEXT = ["-", "?", "n.d.", "NA", "ND", ""] + ["ok"] * 16
NUMBERS = [*range(1, 21), -200, -200]
DATA = {"event": TEXT, "region": TEXT, "n": NUMBERS}
ROWS = [dict(zip(DATA, row, strict=True)) for row in zip(*DATA.values(), strict=True)]


def _metrics(report: Any) -> tuple:
    """Compare serialized measurements, excluding source and native schema metadata."""
    doc = json.loads(report.to_json())
    columns = {col["name"]: col for col in without_native_type(doc["column_profiles"])}
    return doc["metric_semantics"], columns, doc["quality"]["metrics"]["completeness"]


@pytest.fixture(params=["list", "add", "replace", "columns"])
def case(request):
    by_column: dict[str, Sequence[str] | dp.NullValues] = {
        "*": MARKERS,
        "region": dp.NullValues.replace(["", "ND"]),
    }
    options, counts = {
        "list": (MARKERS, [5, 5, 2]),
        "add": (dp.NullValues.add(tuple(MARKERS)), [5, 5, 2]),
        "replace": (dp.NullValues.replace([*MARKERS, ""]), [4, 4, 2]),
        "columns": (by_column, [5, 2, 2]),
    }[request.param]
    expected = _metrics(dp.profile(DATA, null_values=options))
    _, columns, _ = expected
    assert [columns[name]["null_count"] for name in DATA] == counts
    if request.param == "replace":
        # Including NA would erase one more distinct value on every route.
        assert columns["event"]["unique_count"] == 3  # NA, ND, ok
    assert columns["n"]["invalid_count"] == 0
    stats = columns["n"]["stats"]["Numeric"]
    assert (stats["min"], stats["max"], stats["mean"], stats["median"]) == (1, 20, 10.5, 10.5)
    assert (stats["quartiles"]["q1"], stats["quartiles"]["q3"]) == (5.75, 15.25)
    assert stats["outlier_count"] == 0
    return options, expected


@pytest.fixture
def csv_path(tmp_path):
    path = tmp_path / "data.csv"
    # Both decimal spellings must leave the numeric statistics.
    lines = [f"{s},{s},{n}" for s, n in zip(TEXT, NUMBERS, strict=True)]
    lines[-1] += ".0"
    path.write_text("event,region,n\n" + "\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_files_rows_and_builder(case, csv_path):
    options, expected = case
    for engine in ("auto", "incremental", "columnar"):
        report = dp.profile(csv_path, engine=engine, null_values=options)
        assert _metrics(report) == expected, engine
    assert _metrics(dp.profile(ROWS, null_values=options)) == expected
    assert _metrics(dp.Profiler().null_values(options).profile(csv_path)) == expected
    guard = AgentGuard(SandboxPolicy(roots=csv_path.parent))
    assert _metrics(guard.profile(csv_path, null_values=options)) == expected
    config = dp.ProfilerConfig(null_values=options)
    assert _metrics(interop.analyze_file(csv_path, config)) == expected
    assert _metrics(interop.analyze_file(csv_path, null_values=options)) == expected


@pytest.mark.parametrize("fmt", ["csv", "json", "jsonl", "parquet"])
def test_files_and_bytes(case, csv_path, fmt):
    options, expected = case
    path = csv_path.with_suffix("." + fmt)
    if fmt == "json":
        path.write_text(json.dumps(ROWS), encoding="utf-8")
    elif fmt == "jsonl":
        path.write_text("".join(json.dumps(row) + "\n" for row in ROWS), encoding="utf-8")
    elif fmt == "parquet":
        pa = pytest.importorskip("pyarrow")
        pq = pytest.importorskip("pyarrow.parquet")
        pq.write_table(pa.table(DATA), path)
    assert _metrics(dp.profile_file(path, null_values=options)) == expected
    raw = path.read_bytes()
    assert _metrics(dp.profile(raw, format=fmt, null_values=options)) == expected
    if dp.capabilities().async_streaming:
        assert _metrics(asyncio.run(dp.asyncio.profile_file(path, null_values=options))) == expected
        report = asyncio.run(dp.asyncio.profile_bytes(raw, format=fmt, null_values=options))
        assert _metrics(report) == expected
    if fmt in ("csv", "parquet"):
        pa = pytest.importorskip("pyarrow")
        export = interop.analyze_csv_to_arrow if fmt == "csv" else interop.analyze_parquet_to_arrow
        batch = pa.record_batch(export(path, null_values=options)).to_pydict()
        assert batch["null_count"] == [
            expected[1][name]["null_count"] for name in batch["column_name"]
        ]
        assert batch["mean"][batch["column_name"].index("n")] == 10.5


@pytest.mark.skipif(not dp.capabilities().url_profiling, reason="URL profiling unavailable")
def test_async_url(case, csv_path):
    options, expected = case
    handler = partial(SimpleHTTPRequestHandler, directory=str(csv_path.parent))
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        worker = threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True)
        worker.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}/{csv_path.name}"
            assert (
                _metrics(asyncio.run(dp.asyncio.profile_url(url, null_values=options))) == expected
            )
        finally:
            server.shutdown()
            worker.join()


@pytest.mark.parametrize("route", ["pandas", "polars", "narwhals", "arrow", "stream", "duckdb"])
def test_frames_and_streams(case, route):
    options, expected = case
    if route == "pandas":
        pytest.importorskip("pyarrow")
        source = pytest.importorskip("pandas").DataFrame(DATA)
        assert _metrics(interop.profile_dataframe(source, null_values=options)) == expected
    elif route in ("polars", "narwhals"):
        source = pytest.importorskip("polars").DataFrame(DATA)
        if route == "narwhals":
            source = pytest.importorskip("narwhals").from_native(source)
    else:
        source = pytest.importorskip("pyarrow").table(DATA)
        if route == "duckdb":
            source = pytest.importorskip("duckdb").from_arrow(source)
        elif route == "stream":
            config = dp.ProfilerConfig(null_values=options)
            assert _metrics(interop.profile_arrow(source.to_reader(), config=config)) == expected
            source = source.to_reader()
        else:
            assert _metrics(interop.profile_arrow(source, null_values=options)) == expected
    assert _metrics(dp.profile(source, null_values=options)) == expected


@pytest.mark.parametrize("route", ["dict", "rows", "json bytes", "arrow", "pandas"])
def test_a_python_bool_keeps_its_kind(route):
    """A text marker spelled "true" leaves a bool present on every route (#1559 review)."""
    flags = [True, False, True]
    if route == "dict":
        source: Any = {"flag": flags, "text": ["true", "false", "x"]}
    elif route == "rows":
        source = [
            {"flag": f, "text": t} for f, t in zip(flags, ["true", "false", "x"], strict=True)
        ]
    elif route == "json bytes":
        source = json.dumps({"flag": flags, "text": ["true", "false", "x"]}).encode()
    else:
        pa = pytest.importorskip("pyarrow")
        source = pa.table({"flag": flags, "text": ["true", "false", "x"]})
        if route == "pandas":
            source = pytest.importorskip("pandas").DataFrame(source.to_pydict())
    if route == "json bytes":
        report = dp.profile(source, format="json", null_values=["true"])
    else:
        report = dp.profile(source, null_values=["true"])
    nulls = {col["name"]: col["null_count"] for col in report.to_dict()["columns"]}
    assert nulls == {"flag": 0, "text": 1}


def _typed_scalar_case(case: str) -> tuple[list[Any], Any, int]:
    """Cells, vocabulary and the null count the typed Arrow paths report."""
    import datetime
    import decimal

    if case == "date":
        return [datetime.date(1900, 1, 1), datetime.date(2024, 5, 1)], ["1900-01-01"], 0
    if case == "datetime":
        cells = [datetime.datetime(1900, 1, 1), datetime.datetime(2024, 5, 1, 8)]
        return cells, ["1900-01-01 00:00:00"], 0
    if case == "decimal nan":
        return [decimal.Decimal("NaN"), decimal.Decimal("1.5")], dp.NullValues.replace([]), 1
    if case == "infinity":
        return [float("inf"), float("-inf"), decimal.Decimal("Infinity"), 1.5], ["inf", "-inf"], 0
    np = pytest.importorskip("numpy")
    if case == "numpy bool":
        return [np.True_, np.False_], ["True"], 0
    if case == "numpy datetime64":
        return [np.datetime64("1900-01-01"), np.datetime64("2024-05-01")], ["1900-01-01"], 0
    return [np.float32("nan"), np.float32(1.5)], dp.NullValues.replace([]), 1


@pytest.mark.parametrize("route", ["dict", "rows"])
@pytest.mark.parametrize(
    "case",
    [
        "date",
        "datetime",
        "decimal nan",
        "infinity",
        "numpy bool",
        "numpy datetime64",
        "numpy float nan",
    ],
)
def test_typed_python_scalars_follow_the_arrow_paths(route, case):
    """A text marker leaves typed scalars present, and a typed NaN is missing (#1559)."""
    cells, vocabulary, expected = _typed_scalar_case(case)
    source: Any = {"a": cells} if route == "dict" else [{"a": cell} for cell in cells]
    report = dp.profile(source, null_values=vocabulary)
    assert report.to_dict()["columns"][0]["null_count"] == expected


@pytest.mark.parametrize("route", ["dict", "rows", "pandas"])
def test_a_mixed_column_keeps_typed_scalars_and_matches_their_spellings(route):
    """Typed cells stay present beside strings that spell them (#1559 review).

    The pandas frame takes the text fallback, since Arrow cannot type the column.
    """
    import datetime

    cells = [True, "true", datetime.date(1900, 1, 1), "1900-01-01", float("inf"), "inf", "x"]
    if route == "pandas":
        pd = pytest.importorskip("pandas")
        pytest.importorskip("pyarrow")
        source: Any = pd.DataFrame({"a": pd.Series(cells, dtype=object)})
    else:
        source = {"a": cells} if route == "dict" else [{"a": cell} for cell in cells]
    report = dp.profile(source, null_values=["true", "1900-01-01", "inf"])
    assert report.to_dict()["columns"][0]["null_count"] == 3


@pytest.mark.parametrize("route", ["dict", "rows"])
def test_missing_time_spelled_as_text_still_matches(route):
    """NaT is not a typed scalar here, so a marker naming it still applies."""
    np = pytest.importorskip("numpy")
    cells = [np.datetime64("NaT", "D"), np.datetime64("2024-05-01")]
    source: Any = {"a": cells} if route == "dict" else [{"a": cell} for cell in cells]
    report = dp.profile(source, null_values=["NaT"])
    assert report.to_dict()["columns"][0]["null_count"] == 1


@pytest.mark.parametrize("projection", [["a"], []])
@pytest.mark.parametrize("route", ["arrow", "pandas", "polars", "stream", "parquet", "csv", "dict"])
def test_projection_keeps_a_rule_for_a_dropped_column(route, projection, tmp_path):
    """A rule may name a source column the projection leaves out (#1559 review)."""
    data = {"a": ["x", "ND"], "b": ["ND", "y"]}
    if route == "dict":
        source: Any = data
    elif route == "csv":
        source = tmp_path / "t.csv"
        source.write_text("a,b\nx,ND\nND,y\n", encoding="utf-8")
    elif route == "polars":
        source = pytest.importorskip("polars").DataFrame(data)
    else:
        pa = pytest.importorskip("pyarrow")
        source = pa.table(data)
        if route == "pandas":
            source = pytest.importorskip("pandas").DataFrame(data)
        elif route == "stream":
            source = source.to_reader()
        elif route == "parquet":
            pq = pytest.importorskip("pyarrow.parquet")
            pq.write_table(source, tmp_path / "t.parquet")
            source = tmp_path / "t.parquet"
    report = dp.profile(source, columns=projection, null_values={"b": ["ND"]})
    assert [col["name"] for col in report.to_dict()["columns"]] == projection
    with pytest.raises(ValueError, match="absent from the source"):
        dp.profile(data, columns=projection, null_values={"zz": ["ND"]})


@pytest.mark.parametrize("driver", ["builtin", "adbc"])
def test_sqlite(case, driver, tmp_path):
    options, expected = case
    path = tmp_path / "data.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE t(event TEXT, region TEXT, n INTEGER)")
        db.executemany("INSERT INTO t VALUES (:event,:region,:n)", ROWS)
    db.close()
    query = "SELECT * FROM t ORDER BY rowid"
    if driver == "builtin":
        if "sqlite" not in dp.capabilities().database_connectors:
            pytest.skip("SQLite connector not compiled")
        report = asyncio.run(dp.analyze_database_async(str(path), query, null_values=options))
        assert _metrics(report) == expected
        config = dp.ProfilerConfig(null_values=options)
        report = asyncio.run(dp.analyze_database_async(str(path), query, config=config))
    else:
        pytest.importorskip("pyarrow")
        adbc = pytest.importorskip("adbc_driver_sqlite.dbapi")
        with adbc.connect(str(path)) as conn, conn.cursor() as cursor:
            cursor.execute(query)
            report = dp.profile(cursor.fetch_record_batch(), null_values=options)
    assert _metrics(report) == expected


def test_rule_snapshot_and_equality():
    tokens = ["ND"]
    rule = dp.NullValues.add(tokens)
    columns: dict[str, Sequence[str] | dp.NullValues] = {"event": tokens}
    builder = dp.Profiler().null_values(columns)
    config = dp.ProfilerConfig(null_values=columns)
    tokens.clear()
    columns.clear()
    assert "add" in repr(rule) and "ND" in repr(rule)
    assert rule == dp.NullValues.add([" ND ", "ND"])
    assert rule != dp.NullValues.replace(["ND"])
    assert dp.NullValues.typed_only() == dp.NullValues.replace([])
    with pytest.raises(AttributeError):
        setattr(rule, "tokens", [])
    data = {"event": ["ND", "ok"]}
    assert builder.profile(data)["event"].null_count == 1
    assert dp.profile(data, null_values=config.null_values)["event"].null_count == 1
    assert dp.profile(data, null_values=[])["event"].null_count == 0


def test_typed_only_and_columnar_refusal(csv_path):
    rule = dp.NullValues.typed_only()
    values = [None, float("nan"), "", " ", "NA", "None", "nan", "ok"]
    assert dp.profile({"s": values}, null_values=rule)["s"].null_count == 2
    for v in (rule, dp.NullValues.replace([])):
        assert dp.profile(csv_path, null_values=v)["event"].null_count == 0
        with pytest.raises(ValueError, match="Columnar CSV"):
            dp.profile_file(csv_path, engine="columnar", null_values=v)
        with pytest.raises(ValueError, match="Columnar CSV"):
            interop.analyze_csv_to_arrow(csv_path, null_values=v)


def test_named_lists_replace_the_fallback_and_keep_common_markers():
    values = ["NA", "ND", "-", "ok"]
    report = dp.profile({"a": values, "b": values}, null_values={"*": ["-"], "a": ["ND"]})
    assert report["a"].null_count == report["b"].null_count == 2
    assert report["a"].fingerprint != report["b"].fingerprint


def test_typed_float_sentinel():
    pa = pytest.importorskip("pyarrow")
    raw = pa.table({"n": pa.array(NUMBERS, type=pa.float64())})
    control = pa.table({"n": pa.array([*range(1, 21), None, None], type=pa.float64())})
    assert _metrics(dp.profile(raw))[1]["n"]["stats"]["Numeric"]["mean"] == -8.6364
    actual = dp.profile(raw, null_values=["-200"])
    assert _metrics(actual)[1:] == _metrics(dp.profile(control))[1:]


def test_supplier_gate_and_comparison():
    data = {"forn": ["acme", "ND", "ND"]}
    base = dp.profile(data)
    report = dp.profile(data, null_values=["ND"])
    assert base.check(max_null_count={"forn": 0}).verdict == "pass"
    assert report.check(max_null_count={"forn": 0}).verdict == "fail"
    for loaded in (
        report,
        dp.ProfileReport.from_json(report.to_json()),
        dp.ProfileReport.from_dict(report.to_dict()),
    ):
        assert loaded.metric_semantics == report.metric_semantics
        assert base.compare(loaded)["metric_semantics"]["comparable"] is False
    gate = report.check(baseline=base, max_null_count_increase={"forn": 0})
    assert gate.verdict == "inconclusive"
    assert gate.checks[0].reason == {
        "reason": "definition_not_comparable",
        "definition": "null_tokens",
    }


@pytest.mark.parametrize(
    "bad",
    [
        "ND",
        "",
        b"",
        bytearray(),
        memoryview(b""),
        UserDict({"event": ["ND"]}),
        ["1e" + "9" * 100],
        True,
        1,
        2.5,
        {"ND"},
        [None],
        ["ND", 0],
        [False],
        {"x": None},
        {"x": "ND"},
        {"x": [None]},
        {"x": {"y": []}},
        {1: []},
        {"": []},
    ],
)
def test_invalid_before_io(tmp_path, bad):
    missing = tmp_path / "missing.csv"
    guard = AgentGuard(SandboxPolicy(roots=tmp_path))
    for fn in (
        dp.profile,
        dp.profile_file,
        guard.profile,
        interop.analyze_file,
        interop.analyze_csv_to_arrow,
        interop.analyze_parquet_to_arrow,
    ):
        with pytest.raises((TypeError, ValueError), match="null_values"):
            fn(missing, null_values=bad)
    if dp.capabilities().async_streaming:
        with pytest.raises((TypeError, ValueError), match="null_values"):
            asyncio.run(dp.asyncio.profile_file(missing, null_values=bad))
    with pytest.raises((TypeError, ValueError), match="null_values"):
        dp.Profiler().null_values(bad)


def test_conflicts_before_io(tmp_path):
    config = dp.ProfilerConfig(null_values=[])
    for fn in (interop.analyze_file, interop.profile_arrow, interop.profile_dataframe):
        with pytest.raises(ValueError, match="null_values.*config"):
            fn(tmp_path / "missing.csv", config=config, null_values=[])
    if dp.capabilities().database:
        with pytest.raises(ValueError, match="null_values.*config"):
            asyncio.run(
                dp.analyze_database_async("missing", "SELECT 1", config=config, null_values=[])
            )
    for factory in (dp.NullValues.add, dp.NullValues.replace):
        with pytest.raises(TypeError, match="sequence"):
            factory("ND")


def test_command_markers(csv_path, tmp_path):
    result = tmp_path / "report.json"
    args = [str(csv_path), "--report", str(result), "--min-rows", "1"]
    assert command.main([*args, "--null-value=-200", "--null-value", "ND"]) == 0
    report = dp.ProfileReport.load(result)
    assert (report["n"].null_count, report["event"].null_count) == (2, 3)
    assert command.main([*args, "--null-values-mode", "replace", "--null-value="]) == 0
    assert dp.ProfileReport.load(result)["event"].null_count == 1
    assert command.main([*args, "--null-values-mode", "replace"]) == 0
    assert dp.ProfileReport.load(result)["event"].null_count == 0


@pytest.mark.parametrize("mode", ["add", "unknown"])
@pytest.mark.parametrize("count", [1, 2])
def test_command_validation_precedes_input(tmp_path, capsys, mode, count):
    paths = [str(tmp_path / f"missing{i}.csv") for i in range(count)]
    with pytest.raises(SystemExit) as exc:
        command.main([*paths, "--null-values-mode", mode])
    assert exc.value.code == 3
    assert "--null-values-mode" in capsys.readouterr().err


def test_command_invalid_token_before_io(tmp_path, capsys):
    with pytest.raises(SystemExit) as exc:
        command.main([str(tmp_path / "missing.csv"), "--null-value=1e" + "9" * 100])
    assert exc.value.code == 3
    assert "unsupported exponent" in capsys.readouterr().err


def test_command_undecodable_marker_is_an_argument_error(tmp_path, capsys):
    """A POSIX argv byte that is not UTF-8 arrives as a lone surrogate (#1559 review)."""
    with pytest.raises(SystemExit) as exc:
        command.main([str(tmp_path / "missing.csv"), "--null-value", "\udcff"])
    assert exc.value.code == 3
    assert "UTF-8" in capsys.readouterr().err


def test_command_multi_source_isolation(tmp_path, capsys):
    paths = []
    for value in ("ND", "ok", "ND"):
        path = tmp_path / f"{len(paths)}.csv"
        path.write_text(f"forn\n{value}\n", encoding="utf-8")
        paths.append(str(path))
    args = [*paths, "--max-null-count", "forn=0", "--json"]
    assert command.main([*args, "--null-values-mode", "add", "--null-value", "ND"]) == 1
    doc = json.loads(capsys.readouterr().out)
    assert [s["result"]["verdict"] for s in doc["sources"]] == ["fail", "pass", "fail"]
    assert command.main(args) == 0


def test_command_starter_and_closed_policy(csv_path, tmp_path, capsys):
    baseline = tmp_path / "baseline.json"
    policy = tmp_path / "starter.json"
    report = dp.profile_file(csv_path, null_values=["ND"])
    report.save(baseline)
    assert (
        command.main(
            [
                str(csv_path),
                "--baseline",
                str(baseline),
                "--write-policy",
                str(policy),
                "--null-value",
                "ND",
                "--null-values-mode",
                "add",
            ]
        )
        == 0
    )
    assert json.loads(policy.read_text(encoding="utf-8")) == report.starter_policy()
    policy.write_text('{"null_values": ["ND"]}', encoding="utf-8")
    assert command.main([str(csv_path), "--policy", str(policy)]) == 3
    assert "null_values" in capsys.readouterr().err
