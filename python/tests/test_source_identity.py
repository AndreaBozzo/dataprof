"""A report can record which data it describes (#866).

``tests/it/source_identity.rs`` is the Rust twin. Here the routes are the Python
entry points that take ``source_version=``, the flat ``to_dict()`` summary,
loading, and ``python -m dataprof.check --source-version``.
"""

import asyncio
import contextlib
import hashlib
import http.server
import io
import json
import os
import socketserver
import subprocess
import sys
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import dataprof as dp
import dataprof.asyncio as dpa
import pytest
from dataprof import interop

ROWS = {"id": [1, 2, 3]}
VERSION = "snapshot 7883168378056080943 "


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _expected_mtime_utc(path: Path) -> str:
    seconds = os.stat(path).st_mtime_ns // 1_000_000_000
    return datetime.fromtimestamp(seconds, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _routes(tmp_path: Path) -> dict[str, Any]:
    csv = tmp_path / "ids.csv"
    csv.write_text("id\n1\n2\n3\n")
    json_file = tmp_path / "ids.json"
    json_file.write_text('[{"id": 1}, {"id": 2}]')
    jsonl = tmp_path / "ids.jsonl"
    jsonl.write_text('{"id": 1}\n{"id": 2}\n')
    routes: dict[str, Any] = {
        "dict": ROWS,
        "rows": [{"id": 1}, {"id": 2}],
        "csv auto": (str(csv), "auto"),
        "csv incremental": (str(csv), "incremental"),
        "csv columnar": (str(csv), "columnar"),
        "json": str(json_file),
        "jsonl": str(jsonl),
        "csv bytes": (csv.read_bytes(), "csv"),
    }
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        pass
    else:
        routes["arrow table"] = pa.table(ROWS)
        routes["arrow stream"] = lambda: pa.table(ROWS).to_reader()
        parquet = tmp_path / "ids.parquet"
        pq.write_table(pa.table(ROWS), parquet)
        routes["parquet"] = str(parquet)
        routes["parquet bytes"] = (parquet.read_bytes(), "parquet")
    try:
        import pandas as pd
    except ImportError:
        pass
    else:
        routes["pandas"] = pd.DataFrame(ROWS)
    return routes


def _profile(source: Any, **kwargs: Any) -> dp.ProfileReport:
    if callable(source):
        source = source()
    if isinstance(source, tuple) and isinstance(source[0], bytes):
        data, fmt = source
        return dp.profile(data, format=fmt, **kwargs)
    if isinstance(source, tuple):
        path, engine = source
        return dp.profile(path, engine=engine, **kwargs)
    return dp.profile(source, **kwargs)


def _recorded(report: dp.ProfileReport) -> list[Any]:
    """The identity as the property, the canonical document and the summary hold it."""
    return [
        report.source_identity,
        json.loads(report.to_json()).get("source_identity"),
        report.to_dict().get("source_identity"),
    ]


def _expected_default_identity(tmp_path: Path, name: str) -> dict[str, Any] | None:
    text_files = {
        "csv auto": tmp_path / "ids.csv",
        "csv incremental": tmp_path / "ids.csv",
        "csv columnar": tmp_path / "ids.csv",
        "json": tmp_path / "ids.json",
        "jsonl": tmp_path / "ids.jsonl",
    }
    if name in text_files:
        return {"content_sha256": _sha256(text_files[name])}
    return None


def test_every_input_path_records_the_version(tmp_path: Path):
    wrong = []
    for name, source in _routes(tmp_path).items():
        report = _profile(source, source_version=VERSION)
        base = _expected_default_identity(tmp_path, name) or {}
        expected = {"version": VERSION, **base}
        if _recorded(report) != [expected] * 3:
            wrong.append((name, _recorded(report), expected))
    assert wrong == []


def test_without_a_version_nothing_is_recorded(tmp_path: Path):
    wrong = []
    for name, source in _routes(tmp_path).items():
        report = _profile(source)
        expected = _expected_default_identity(tmp_path, name)
        if _recorded(report) != [expected] * 3:
            wrong.append((name, _recorded(report), expected))
    assert wrong == []


def test_profile_file_and_the_builder_record_the_version(tmp_path: Path):
    csv = tmp_path / "ids.csv"
    csv.write_text("id\n1\n2\n")
    expected_csv = {"version": VERSION, "content_sha256": _sha256(csv)}
    assert dp.profile_file(csv, source_version=VERSION).source_identity == expected_csv
    builder = dp.Profiler().source_version(VERSION)
    assert builder.profile(str(csv)).source_identity == expected_csv
    assert builder.profile(ROWS).source_identity == {"version": VERSION}


@pytest.mark.skipif(not dpa._HAS_ASYNC, reason="async support not compiled")
def test_async_entry_points_record_the_version(tmp_path: Path):
    csv = tmp_path / "ids.csv"
    csv.write_text("id\n1\n2\n")
    from_bytes = asyncio.run(
        dpa.profile_bytes(csv.read_bytes(), format="csv", source_version=VERSION)
    )
    from_file = asyncio.run(dpa.profile_file(csv, source_version=VERSION, max_rows=1))
    assert from_bytes.source_identity == {"version": VERSION}
    assert from_file.source_identity == {"version": VERSION}
    assert asyncio.run(dpa.profile_file(csv)).source_identity == {"content_sha256": _sha256(csv)}


@pytest.mark.parametrize(
    ("value", "error"),
    [("", ValueError), ("  \t", ValueError), (42, TypeError), (b"v1", TypeError)],
)
def test_a_version_that_identifies_nothing_is_refused(
    tmp_path: Path, value: Any, error: type[Exception]
):
    csv = tmp_path / "ids.csv"
    csv.write_text("id\n1\n")
    for source in (str(csv), ROWS):
        with pytest.raises(error, match="source_version"):
            dp.profile(source, source_version=value)


def test_a_recorded_version_survives_saving_and_loading(tmp_path: Path):
    report = dp.profile(ROWS, source_version=VERSION)
    saved = tmp_path / "report.json"
    report.save(saved)
    reloaded = {
        "load": dp.ProfileReport.load(saved),
        "from_json": dp.ProfileReport.from_json(report.to_json()),
        "from_dict(to_dict())": dp.ProfileReport.from_dict(report.to_dict()),
    }
    wrong = {
        name: _recorded(loaded)
        for name, loaded in reloaded.items()
        if _recorded(loaded) != [{"version": VERSION}] * 3
    }
    assert wrong == {}


def test_a_stored_identity_is_read_as_the_rust_reader_reads_it():
    summary = dp.profile(ROWS).to_dict()
    canonical = json.loads(dp.profile(ROWS).to_json())
    valid_sha = "0123456789abcdef" * 4
    accepted = {"version": "v7", "content_sha256": valid_sha, "future_kind": "ab"}
    accepted_http = {
        "http": {
            "etag": '"v1"',
            "last_modified": "Wed, 21 Oct 2015 07:28:00 GMT",
            "pinned": True,
            "future_validator": "ignored",
        }
    }
    malformed_cases = [
        None,
        "v7",
        {"version": None},
        {"version": 7},
        {"http": None},
        {"http": "etag"},
        {"http": {}},
        {"http": {"pinned": None}},
        {"http": {"pinned": "true"}},
        {"http": {"pinned": 1}},
        {"http": {"pinned": True, "etag": None}},
        {"http": {"pinned": True, "etag": 123}},
        {"http": {"pinned": True, "last_modified": None}},
        {"http": {"pinned": True, "last_modified": 123}},
        {"content_sha256": None},
        {"content_sha256": 123},
        {"content_sha256": "ab"},
        {"content_sha256": "A" * 64},
        {"content_sha256": "0" * 63 + "g"},
    ]
    accepted_by: dict[str, Any] = {}
    refused_by: dict[str, list[Any]] = {}
    for name, document in (("summary", summary), ("canonical", canonical)):
        accepted_by[name] = [
            dp.ProfileReport.from_dict({**document, "source_identity": value}).source_identity
            for value in (accepted, accepted_http, {})
        ]
        refused_by[name] = []
        for malformed in malformed_cases:
            try:
                dp.ProfileReport.from_dict({**document, "source_identity": malformed})
            except ValueError:
                refused_by[name].append(malformed)
    expected_accepted = [
        {"version": "v7", "content_sha256": valid_sha},
        {
            "http": {
                "etag": '"v1"',
                "last_modified": "Wed, 21 Oct 2015 07:28:00 GMT",
                "pinned": True,
            }
        },
        {},
    ]
    assert accepted_by == {"summary": expected_accepted, "canonical": expected_accepted}
    assert refused_by == {"summary": malformed_cases, "canonical": malformed_cases}


def test_local_file_routes_record_modified_at_and_non_file_routes_omit_it(tmp_path: Path):
    routes = _routes(tmp_path)
    file_paths = {
        "csv auto": tmp_path / "ids.csv",
        "csv incremental": tmp_path / "ids.csv",
        "csv columnar": tmp_path / "ids.csv",
        "json": tmp_path / "ids.json",
        "jsonl": tmp_path / "ids.jsonl",
        "parquet": tmp_path / "ids.parquet",
    }
    wrong: list[tuple[str, Any]] = []
    for name, source in routes.items():
        report = _profile(source)
        doc = json.loads(report.to_json())
        got_mtime = doc["data_source"].get("modified_at")
        if name in file_paths:
            expected = _expected_mtime_utc(file_paths[name])
            if got_mtime != expected:
                wrong.append((f"{name} modified_at", (got_mtime, expected)))
            reloaded = dp.ProfileReport.from_json(report.to_json())
            reloaded_mtime = json.loads(reloaded.to_json())["data_source"].get("modified_at")
            if reloaded_mtime != expected:
                wrong.append((f"{name} reloaded modified_at", (reloaded_mtime, expected)))
        elif got_mtime is not None:
            wrong.append((f"{name} unexpected modified_at", got_mtime))
        expected_identity = _expected_default_identity(tmp_path, name)
        if report.source_identity != expected_identity:
            wrong.append((f"{name} source_identity", (report.source_identity, expected_identity)))

    # profile_file and Profiler().profile() on a local file
    csv = tmp_path / "ids.csv"
    expected_csv = _expected_mtime_utc(csv)
    for label, rep in (
        ("profile_file", dp.profile_file(csv)),
        ("Profiler.profile", dp.Profiler().profile(str(csv))),
    ):
        got = json.loads(rep.to_json())["data_source"].get("modified_at")
        if got != expected_csv:
            wrong.append((label, (got, expected_csv)))

    assert wrong == []


def test_changed_mtime_and_http_validators_do_not_move_compare_or_baseline_gate(tmp_path: Path):
    path_a = tmp_path / "a.csv"
    path_b = tmp_path / "b.csv"
    body = "id,amount\n1,10\n2,20\n3,30\n"
    path_a.write_text(body)
    path_b.write_text(body)

    doc_a = json.loads(dp.profile_file(path_a).to_json())
    doc_b = json.loads(dp.profile_file(path_b).to_json())
    doc_a["data_source"]["modified_at"] = "2025-01-01T00:00:00Z"
    doc_b["data_source"]["modified_at"] = "2026-12-01T12:34:56Z"
    doc_a["source_identity"] = {
        "http": {"etag": '"v1"', "last_modified": "Mon, 01 Jan 2025 00:00:00 GMT", "pinned": True},
        "content_sha256": "a" * 64,
    }
    doc_b["source_identity"] = {
        "http": {"etag": '"v2"', "last_modified": "Tue, 01 Dec 2026 12:34:56 GMT", "pinned": False},
        "content_sha256": "b" * 64,
    }

    report_a = dp.ProfileReport.from_dict(doc_a)
    report_b = dp.ProfileReport.from_dict(doc_b)

    delta = report_a.compare(report_b)
    assert delta["quality_score"]["abs"] == 0.0
    assert delta["schema"]["added"] == []
    assert delta["schema"]["removed"] == []
    assert delta["metric_semantics"]["comparable"] is True
    for change in delta["dimensions"].values():
        if change["a"] is not None:
            assert change["abs"] == 0.0
    assert delta["reports"]["a"]["source_identity"] == doc_a["source_identity"]
    assert delta["reports"]["b"]["source_identity"] == doc_b["source_identity"]

    gate = report_b.check(
        baseline=report_a,
        max_quality_score_drop=0.0,
        max_row_count_drop=0.0,
        forbid_removed_columns=True,
        forbid_added_columns=True,
    )
    assert gate.verdict == "pass"
    assert gate.source_identity == doc_b["source_identity"]


class _HttpServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True


@contextlib.contextmanager
def _validator_server(
    suffix: str,
    payload: bytes,
    *,
    etag: str | None = None,
    last_modified: str | None = None,
):
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _validators(self) -> None:
            if etag is not None:
                self.send_header("ETag", etag)
            if last_modified is not None:
                self.send_header("Last-Modified", last_modified)

        def do_HEAD(self) -> None:
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Accept-Ranges", "bytes")
            self._validators()
            self.end_headers()

        def do_GET(self) -> None:
            range_hdr = self.headers.get("Range")
            if range_hdr is not None:
                start_s, _, end_s = range_hdr.removeprefix("bytes=").partition("-")
                start, end = int(start_s), int(end_s)
                chunk = payload[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(payload)}")
                self.send_header("Content-Length", str(len(chunk)))
                self._validators()
                self.end_headers()
                self.wfile.write(chunk)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self._validators()
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = _HttpServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}{suffix}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


@pytest.mark.skipif(not dpa._HAS_ASYNC, reason="async support not compiled")
def test_async_file_parquet_records_modified_at(tmp_path: Path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    parquet = tmp_path / "async.parquet"
    pq.write_table(pa.table(ROWS), parquet)
    report = asyncio.run(dpa.profile_file(parquet))
    got = json.loads(report.to_json())["data_source"].get("modified_at")
    assert got == _expected_mtime_utc(parquet)
    assert report.source_identity is None


@pytest.mark.skipif(not dpa._HAS_URL, reason="URL profiling not compiled")
def test_async_profile_url_records_http_validators_and_round_trips(tmp_path: Path):
    lm = "Wed, 21 Oct 2015 07:28:00 GMT"
    cases: list[tuple[str, str, bytes, str | None, str | None, bool]] = [
        ("csv strong", "/data.csv", b"id\n1\n2\n", '"csv-v1"', lm, True),
        ("json weak", "/data.json", b'[{"id": 1}, {"id": 2}]', 'W/"json-weak"', lm, True),
        ("jsonl none", "/data.jsonl", b'{"id": 1}\n{"id": 2}\n', None, None, True),
    ]
    if dp.capabilities().remote_parquet:
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError:
            pass
        else:
            buf = io.BytesIO()
            pq.write_table(pa.table(ROWS), buf)
            pq_bytes = buf.getvalue()
            cases.extend(
                [
                    ("parquet strong", "/data.parquet", pq_bytes, '"pq-v1"', lm, True),
                    ("parquet weak", "/weak.parquet", pq_bytes, 'W/"pq-weak"', lm, False),
                    ("parquet no etag", "/noetag.parquet", pq_bytes, None, lm, False),
                ]
            )

    wrong: list[tuple[str, Any]] = []
    for name, suffix, payload, etag, last_modified, pinned in cases:
        expected_http: dict[str, Any] = {"pinned": pinned}
        if etag is not None:
            expected_http["etag"] = etag
        if last_modified is not None:
            expected_http["last_modified"] = last_modified
        expected = {"http": expected_http}

        with _validator_server(suffix, payload, etag=etag, last_modified=last_modified) as url:
            report = asyncio.run(dpa.profile_url(url))
            if _recorded(report) != [expected] * 3:
                wrong.append((f"{name} recorded", _recorded(report)))

            # Round-trip through save/load, from_json, and from_dict(summary)
            saved = tmp_path / f"{name.replace(' ', '_')}.json"
            report.save(saved)
            for label, loaded in (
                ("load", dp.ProfileReport.load(saved)),
                ("from_json", dp.ProfileReport.from_json(report.to_json())),
                ("from_dict(summary)", dp.ProfileReport.from_dict(report.to_dict())),
            ):
                if _recorded(loaded) != [expected] * 3:
                    wrong.append((f"{name} {label}", _recorded(loaded)))

            # source_version coexists with http validators
            with_ver = asyncio.run(dpa.profile_url(url, source_version=VERSION))
            expected_both = {"version": VERSION, "http": expected_http}
            if _recorded(with_ver) != [expected_both] * 3:
                wrong.append((f"{name} with source_version", _recorded(with_ver)))

            # Remote Parquet must not set data_source.modified_at
            if suffix.endswith(".parquet"):
                doc = json.loads(report.to_json())
                if "modified_at" in doc["data_source"]:
                    wrong.append((f"{name} unexpected modified_at", doc["data_source"]))

    assert wrong == []


def test_check_records_the_version_in_its_report(tmp_path: Path):
    csv = tmp_path / "ids.csv"
    csv.write_text("id\n1\n2\n")
    csv_sha = _sha256(csv)
    written = {}
    for name, extra in (("with", ["--source-version", VERSION]), ("without", [])):
        target = tmp_path / f"{name}.json"
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "dataprof.check",
                str(csv),
                "--min-rows",
                "1",
                "--report",
                str(target),
                *extra,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr
        written[name] = dp.ProfileReport.load(target).source_identity
    assert written == {
        "with": {"version": VERSION, "content_sha256": csv_sha},
        "without": {"content_sha256": csv_sha},
    }


def test_check_refuses_an_empty_version_as_an_input_error(tmp_path: Path):
    csv = tmp_path / "ids.csv"
    csv.write_text("id\n1\n")
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "dataprof.check",
            str(csv),
            "--min-rows",
            "1",
            "--source-version",
            "",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 3
    assert "source_version" in completed.stderr


def test_content_sha256_matches_hashlib_and_withholds_when_stopped_disabled_or_in_memory(
    tmp_path: Path,
):
    csv = tmp_path / "data.csv"
    csv.write_bytes(b"id,name,score\n1,Alice,10.5\n2,Bob,20.0\n3,Carol,30.25\n")
    json_file = tmp_path / "data.json"
    json_file.write_bytes(
        b'[{"id":1,"name":"Alice"},{"id":2,"name":"Bob"},{"id":3,"name":"Carol"}]'
    )
    jsonl = tmp_path / "data.jsonl"
    jsonl.write_bytes(b'{"id":1,"name":"Alice"}\n{"id":2,"name":"Bob"}\n{"id":3,"name":"Carol"}\n')
    fault_json = tmp_path / "fault.json"
    fault_json.write_bytes(b'[{"id":1}, bad, {"id":3}]')

    csv_sha = _sha256(csv)
    json_sha = _sha256(json_file)
    jsonl_sha = _sha256(jsonl)

    cases: list[tuple[str, dp.ProfileReport, str | None]] = [
        ("profile csv auto", dp.profile(csv), csv_sha),
        ("profile csv incremental", dp.profile(csv, engine="incremental"), csv_sha),
        ("profile csv columnar", dp.profile(csv, engine="columnar"), csv_sha),
        ("profile_file csv", dp.profile_file(csv), csv_sha),
        ("Profiler csv", dp.Profiler().profile(csv), csv_sha),
        ("profile json", dp.profile(json_file), json_sha),
        ("profile jsonl", dp.profile(jsonl), jsonl_sha),
        ("profile csv disabled", dp.profile(csv, content_digest=False), None),
        ("Profiler csv disabled", dp.Profiler().content_digest(False).profile(csv), None),
        ("profile csv max_rows", dp.profile(csv, max_rows=1), None),
        (
            "profile csv columnar max_rows",
            dp.profile(csv, engine="columnar", max_rows=1),
            None,
        ),
        (
            "profile csv max_bytes",
            dp.profile(csv, stop_condition=dp.StopCondition.max_bytes(16)),
            None,
        ),
        ("profile json max_rows", dp.profile(json_file, max_rows=1), None),
        ("profile jsonl max_rows", dp.profile(jsonl, max_rows=1), None),
        ("profile json fault unread", dp.profile(fault_json), None),
        ("profile csv bytes", dp.profile(csv.read_bytes(), format="csv"), None),
        ("profile json bytes", dp.profile(json_file.read_bytes(), format="json"), None),
        ("profile jsonl bytes", dp.profile(jsonl.read_bytes(), format="jsonl"), None),
        ("profile dict", dp.profile(ROWS), None),
        ("profile rows", dp.profile([{"id": 1}, {"id": 2}]), None),
    ]
    if dpa._HAS_ASYNC:
        cases.extend(
            [
                ("async profile_file csv", asyncio.run(dpa.profile_file(csv)), csv_sha),
                ("async profile_file json", asyncio.run(dpa.profile_file(json_file)), json_sha),
                ("async profile_file jsonl", asyncio.run(dpa.profile_file(jsonl)), jsonl_sha),
                (
                    "async profile_file csv disabled",
                    asyncio.run(dpa.profile_file(csv, content_digest=False)),
                    None,
                ),
                (
                    "async profile_file csv max_rows",
                    asyncio.run(dpa.profile_file(csv, max_rows=1)),
                    None,
                ),
                (
                    "async profile_bytes csv",
                    asyncio.run(
                        dpa.profile_bytes(csv.read_bytes(), format="csv", content_digest=True)
                    ),
                    None,
                ),
            ]
        )

    wrong: list[tuple[str, str, Any]] = []
    for route, report, expected in cases:
        got = (
            None if report.source_identity is None else report.source_identity.get("content_sha256")
        )
        if got != expected:
            wrong.append((route, "source_identity.content_sha256", (got, expected)))
        expected_id = None if expected is None else {"content_sha256": expected}
        if _recorded(report) != [expected_id] * 3:
            wrong.append((route, "recorded", (_recorded(report), expected_id)))
        reloaded_json = dp.ProfileReport.from_json(report.to_json())
        reloaded_dict = dp.ProfileReport.from_dict(report.to_dict())
        if reloaded_json.source_identity != expected_id:
            wrong.append((route, "from_json", (reloaded_json.source_identity, expected_id)))
        if reloaded_dict.source_identity != expected_id:
            wrong.append(
                (route, "from_dict(summary)", (reloaded_dict.source_identity, expected_id))
            )

    assert wrong == []


def test_parquet_content_digest_is_opt_in_including_gzip_compressed_and_check_cli(tmp_path: Path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    parquet = tmp_path / "gzip_data.parquet"
    table = pa.table({"id": [1, 2, 3, 4], "city": ["Rome", "Milan", None, "Turin"]})
    pq.write_table(table, parquet, compression="gzip")
    expected_sha = _sha256(parquet)

    cases: list[tuple[str, dp.ProfileReport, str | None]] = [
        ("parquet default", dp.profile(parquet), None),
        ("parquet profile_file default", dp.profile_file(parquet), None),
        ("parquet opt-in", dp.profile(parquet, content_digest=True), expected_sha),
        (
            "parquet Profiler opt-in",
            dp.Profiler().content_digest(True).profile(parquet),
            expected_sha,
        ),
        (
            "parquet opt-in projected + sampled",
            dp.profile(parquet, columns=["id"], max_rows=2, content_digest=True),
            expected_sha,
        ),
        (
            "parquet bytes",
            dp.profile(parquet.read_bytes(), format="parquet", content_digest=True),
            None,
        ),
    ]
    if dpa._HAS_ASYNC:
        cases.extend(
            [
                ("async parquet default", asyncio.run(dpa.profile_file(parquet)), None),
                (
                    "async parquet opt-in",
                    asyncio.run(dpa.profile_file(parquet, content_digest=True)),
                    expected_sha,
                ),
            ]
        )

    wrong: list[tuple[str, str, Any]] = []
    for route, report, expected in cases:
        got = (
            None if report.source_identity is None else report.source_identity.get("content_sha256")
        )
        if got != expected:
            wrong.append((route, "content_sha256", (got, expected)))

    # python -m dataprof.check on Parquet: absent by default, present with --content-digest.
    for label, extra, expected in (
        ("check parquet default", [], None),
        ("check parquet --content-digest", ["--content-digest"], {"content_sha256": expected_sha}),
    ):
        report_path = tmp_path / f"{label.replace(' ', '_')}.json"
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "dataprof.check",
                str(parquet),
                "--min-rows",
                "1",
                "--report",
                str(report_path),
                "--json",
                *extra,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if completed.returncode != 0:
            wrong.append((label, "returncode", (completed.returncode, completed.stderr)))
            continue
        saved = dp.ProfileReport.load(report_path)
        gate_json = json.loads(completed.stdout)
        if saved.source_identity != expected:
            wrong.append((label, "saved report source_identity", (saved.source_identity, expected)))
        if gate_json.get("source_identity") != expected:
            wrong.append(
                (label, "gate json source_identity", (gate_json.get("source_identity"), expected))
            )

    assert wrong == []


def test_interop_analyze_file_records_and_validates_source_version(tmp_path: Path):
    csv = tmp_path / "interop.csv"
    csv.write_bytes(b"id\n1\n2\n")
    csv_sha = _sha256(csv)

    raw_default = interop.analyze_file(csv)
    assert raw_default.source_identity == {"content_sha256": csv_sha}

    raw_ver = interop.analyze_file(csv, source_version=VERSION)
    assert raw_ver.source_identity == {"version": VERSION, "content_sha256": csv_sha}

    raw_disabled = interop.analyze_file(
        csv,
        interop.ProfilerConfig(content_digest=False),
        source_version=VERSION,
    )
    assert raw_disabled.source_identity == {"version": VERSION}

    missing = tmp_path / "missing_interop.csv"
    for bad_value, err_type in (("", ValueError), ("  \t", ValueError), (42, TypeError)):
        with pytest.raises(err_type, match="source_version"):
            interop.analyze_file(missing, source_version=bad_value)  # ty: ignore[invalid-argument-type]


def test_arrow_c_stream_label_says_all_and_loads_legacy_batch_zero():
    pa = pytest.importorskip("pyarrow")

    default_report = dp.profile(pa.table(ROWS).to_reader())
    named_report = dp.profile(pa.table(ROWS).to_reader(), name="orders")

    wrong: list[tuple[str, str, Any]] = []
    if default_report.source != "arrow_c_stream[arrow_stream]-batch:all":
        wrong.append(("default arrow_c_stream", "source", default_report.source))
    default_doc = json.loads(default_report.to_json())
    if default_doc["data_source"]["batch_id"] != "all":
        wrong.append(("default arrow_c_stream", "batch_id", default_doc["data_source"]["batch_id"]))
    if named_report.source != "arrow_c_stream[orders]-batch:all":
        wrong.append(("named arrow_c_stream", "source", named_report.source))

    # Old documents written with batch_id="0" still load without error.
    legacy_doc = dict(default_doc)
    legacy_doc["data_source"] = {**default_doc["data_source"], "batch_id": "0"}
    reloaded = dp.ProfileReport.from_json(json.dumps(legacy_doc))
    if reloaded.source != "arrow_c_stream[arrow_stream]-batch:0":
        wrong.append(("legacy batch:0", "source", reloaded.source))

    assert wrong == []


@pytest.mark.skipif(not dpa._HAS_ASYNC, reason="async support not compiled")
def test_sync_and_async_file_routes_agree_on_file_provenance(tmp_path: Path):
    csv = tmp_path / "parity.csv"
    csv_lines = ["id,name,city\n", *(f"{i},Person{i},City{i}\n" for i in range(1, 51))]
    csv.write_bytes("".join(csv_lines).encode("utf-8"))
    json_file = tmp_path / "parity.json"
    json_file.write_bytes(
        b'[{"id":1,"name":"Alice"},{"id":2,"name":"Bob"},{"id":3,"name":"Carol"},{"id":4,"name":"Dave"}]'
    )
    jsonl = tmp_path / "parity.jsonl"
    jsonl.write_bytes(
        b'{"id":1,"name":"Alice"}\n{"id":2,"name":"Bob"}\n{"id":3,"name":"Carol"}\n{"id":4,"name":"Dave"}\n'
    )

    cases: list[tuple[str, Path, str, int | None, str | None]] = [
        ("csv full", csv, "csv", None, _sha256(csv)),
        ("csv capped", csv, "csv", 1, None),
        ("json full", json_file, "json", None, _sha256(json_file)),
        ("json capped", json_file, "json", 1, None),
        ("jsonl full", jsonl, "jsonl", None, _sha256(jsonl)),
        ("jsonl capped", jsonl, "jsonl", 1, None),
    ]
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        pass
    else:
        parquet = tmp_path / "parity.parquet"
        pq.write_table(pa.table(ROWS), parquet)
        cases.append(("parquet full", parquet, "parquet", None, None))

    wrong: list[tuple[str, str, Any]] = []
    for label, path, expected_fmt, cap, expected_sha in cases:
        file_size = path.stat().st_size
        expected_mtime = _expected_mtime_utc(path)
        expected_path = str(path)

        kwargs: dict[str, Any] = {"max_rows": cap}
        if cap is not None:
            kwargs["chunk_size"] = 64
        sync_report = dp.profile(path, **kwargs)
        async_report = asyncio.run(dpa.profile_file(path, **kwargs))

        for side, report in (("sync", sync_report), ("async", async_report)):
            route = f"{label} ({side})"
            doc = json.loads(report.to_json())
            ds = doc["data_source"]
            if report.source_type != "file" or ds.get("type") != "file":
                wrong.append((route, "source_type", (report.source_type, ds.get("type"))))
            if report.source != expected_path or ds.get("path") != expected_path:
                wrong.append((route, "path", (report.source, ds.get("path"), expected_path)))
            if report.source_format != expected_fmt or ds.get("format") != expected_fmt:
                wrong.append(
                    (route, "format", (report.source_format, ds.get("format"), expected_fmt))
                )
            if ds.get("size_bytes") != file_size:
                wrong.append((route, "size_bytes", (ds.get("size_bytes"), file_size)))
            if cap is not None:
                consumed = doc["execution"].get("bytes_consumed")
                if consumed is not None and consumed >= file_size:
                    wrong.append((route, "bytes_consumed_vs_size_bytes", (consumed, file_size)))
            if report.modified_at != expected_mtime or ds.get("modified_at") != expected_mtime:
                wrong.append(
                    (
                        route,
                        "modified_at",
                        (report.modified_at, ds.get("modified_at"), expected_mtime),
                    )
                )
            got_sha = (
                None
                if report.source_identity is None
                else report.source_identity.get("content_sha256")
            )
            if got_sha != expected_sha:
                wrong.append((route, "content_sha256", (got_sha, expected_sha)))

        sync_ds = json.loads(sync_report.to_json())["data_source"]
        async_ds = json.loads(async_report.to_json())["data_source"]
        if sync_ds != async_ds:
            wrong.append((f"{label} (sync vs async)", "data_source", (sync_ds, async_ds)))

    assert wrong == []


def test_modified_at_accessor_on_live_reloaded_and_flat_summary_reports(tmp_path: Path):
    csv = tmp_path / "accessor.csv"
    csv.write_bytes(b"id,name\n1,Alice\n2,Bob\n")
    json_file = tmp_path / "accessor.json"
    json_file.write_bytes(b'[{"id":1,"name":"Alice"},{"id":2,"name":"Bob"}]')
    jsonl = tmp_path / "accessor.jsonl"
    jsonl.write_bytes(b'{"id":1,"name":"Alice"}\n{"id":2,"name":"Bob"}\n')

    file_cases: list[tuple[str, dp.ProfileReport, str]] = [
        ("sync csv", dp.profile(csv), _expected_mtime_utc(csv)),
        ("sync json", dp.profile(json_file), _expected_mtime_utc(json_file)),
        ("sync jsonl", dp.profile(jsonl), _expected_mtime_utc(jsonl)),
    ]
    if dpa._HAS_ASYNC:
        file_cases.extend(
            [
                ("async csv", asyncio.run(dpa.profile_file(csv)), _expected_mtime_utc(csv)),
                (
                    "async json",
                    asyncio.run(dpa.profile_file(json_file)),
                    _expected_mtime_utc(json_file),
                ),
                ("async jsonl", asyncio.run(dpa.profile_file(jsonl)), _expected_mtime_utc(jsonl)),
            ]
        )

    non_file_cases: list[tuple[str, dp.ProfileReport]] = [
        ("csv bytes", dp.profile(csv.read_bytes(), format="csv")),
        ("dict dataframe", dp.profile(ROWS)),
    ]
    if dpa._HAS_ASYNC:
        non_file_cases.append(
            ("async bytes", asyncio.run(dpa.profile_bytes(csv.read_bytes(), format="csv")))
        )

    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        pass
    else:
        parquet = tmp_path / "accessor.parquet"
        pq.write_table(pa.table(ROWS), parquet)
        pq_mtime = _expected_mtime_utc(parquet)
        file_cases.append(("sync parquet", dp.profile(parquet), pq_mtime))
        if dpa._HAS_ASYNC:
            file_cases.append(("async parquet", asyncio.run(dpa.profile_file(parquet)), pq_mtime))
        non_file_cases.append(("arrow c stream", dp.profile(pa.table(ROWS).to_reader())))

    wrong: list[tuple[str, str, Any]] = []
    for route, report, expected in file_cases:
        if report.modified_at != expected:
            wrong.append((route, "live", (report.modified_at, expected)))

        canonical_json = report.to_json()
        reloaded_json = dp.ProfileReport.from_json(canonical_json)
        if reloaded_json.modified_at != expected:
            wrong.append((route, "from_json", (reloaded_json.modified_at, expected)))

        reloaded_canonical_dict = dp.ProfileReport.from_dict(json.loads(canonical_json))
        if reloaded_canonical_dict.modified_at != expected:
            wrong.append(
                (route, "from_dict(canonical)", (reloaded_canonical_dict.modified_at, expected))
            )

        saved_path = tmp_path / f"{route.replace(' ', '_')}.report.json"
        report.save(saved_path)
        loaded = dp.ProfileReport.load(saved_path)
        if loaded.modified_at != expected:
            wrong.append((route, "save/load", (loaded.modified_at, expected)))

        # Flat to_dict() summary carries no data_source, so modified_at is None.
        flat_summary = report.to_dict()
        reloaded_flat = dp.ProfileReport.from_dict(flat_summary)
        if reloaded_flat.modified_at is not None:
            wrong.append((route, "from_dict(flat)", reloaded_flat.modified_at))

        # Additive unknown keys on a flat summary must not spoof modified_at.
        spoofed = dict(flat_summary)
        spoofed["modified_at"] = "2099-01-01T00:00:00Z"
        spoofed["execution"] = {
            **flat_summary["execution"],
            "modified_at": "2099-01-01T00:00:00Z",
        }
        spoofed_val = dp.ProfileReport.from_dict(spoofed).modified_at
        if spoofed_val is not None:
            wrong.append((route, "from_dict(spoofed flat)", spoofed_val))

        # Canonical document without modified_at (legacy / no-mtime fs) reads None.
        without_mtime = json.loads(canonical_json)
        without_mtime["data_source"].pop("modified_at", None)
        without_mtime_val = dp.ProfileReport.from_dict(without_mtime).modified_at
        if without_mtime_val is not None:
            wrong.append((route, "canonical without modified_at", without_mtime_val))

    for route, report in non_file_cases:
        if report.modified_at is not None:
            wrong.append((route, "live", report.modified_at))
        from_json_val = dp.ProfileReport.from_json(report.to_json()).modified_at
        if from_json_val is not None:
            wrong.append((route, "from_json", from_json_val))
        from_flat_val = dp.ProfileReport.from_dict(report.to_dict()).modified_at
        if from_flat_val is not None:
            wrong.append((route, "from_dict(flat)", from_flat_val))

    # Property is read-only.
    with pytest.raises(AttributeError):
        file_cases[0][1].modified_at = "2026-01-01T00:00:00Z"  # ty: ignore[invalid-assignment]

    assert wrong == []
