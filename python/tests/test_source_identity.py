"""A report can record which data it describes (#866).

``tests/it/source_identity.rs`` is the Rust twin. Here the routes are the Python
entry points that take ``source_version=``, the flat ``to_dict()`` summary,
loading, and ``python -m dataprof.check --source-version``.
"""

import asyncio
import contextlib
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

ROWS = {"id": [1, 2, 3]}
VERSION = "snapshot 7883168378056080943 "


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


def test_every_input_path_records_the_version(tmp_path: Path):
    wrong = []
    for name, source in _routes(tmp_path).items():
        report = _profile(source, source_version=VERSION)
        if _recorded(report) != [{"version": VERSION}] * 3:
            wrong.append((name, _recorded(report)))
    assert wrong == []


def test_without_a_version_nothing_is_recorded(tmp_path: Path):
    wrong = []
    for name, source in _routes(tmp_path).items():
        report = _profile(source)
        if _recorded(report) != [None] * 3:
            wrong.append((name, _recorded(report)))
    assert wrong == []


def test_profile_file_and_the_builder_record_the_version(tmp_path: Path):
    csv = tmp_path / "ids.csv"
    csv.write_text("id\n1\n2\n")
    assert dp.profile_file(csv, source_version=VERSION).source_identity == {"version": VERSION}
    builder = dp.Profiler().source_version(VERSION)
    assert builder.profile(str(csv)).source_identity == {"version": VERSION}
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
    assert asyncio.run(dpa.profile_file(csv)).source_identity is None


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
    accepted = {"version": "v7", "content_sha256": "ab"}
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
        {"version": "v7"},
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
        if report.source_identity is not None:
            wrong.append((f"{name} unexpected source_identity", report.source_identity))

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
        "http": {"etag": '"v1"', "last_modified": "Mon, 01 Jan 2025 00:00:00 GMT", "pinned": True}
    }
    doc_b["source_identity"] = {
        "http": {"etag": '"v2"', "last_modified": "Tue, 01 Dec 2026 12:34:56 GMT", "pinned": False}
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
    assert written == {"with": {"version": VERSION}, "without": None}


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
