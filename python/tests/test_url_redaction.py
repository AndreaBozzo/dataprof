"""No report or error carries the credentials or the query of a profiled URL."""

from __future__ import annotations

import asyncio
import http.server
import io
import logging
import socket
import threading
import traceback
from collections.abc import Iterator
from typing import Any

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
dp_async = pytest.importorskip("dataprof.asyncio")

if not dp_async._HAS_URL:
    pytest.skip("async URL profiling not compiled", allow_module_level=True)

USER, PASSWORD, QUERY, FRAGMENT = "MARKUSER", "MARKPASS", "MARKQUERY", "MARKFRAGMENT"
MARKS = (USER, PASSWORD, QUERY, FRAGMENT)


def _parquet() -> bytes:
    sink = io.BytesIO()
    pq.write_table(pa.table({"a": [1, 2], "b": [3, 4]}), sink)
    return sink.getvalue()


PAYLOADS = {
    "csv": b"a,b\n1,2\n3,4\n",
    "json": b'[{"a":1},{"a":2}]',
    "jsonl": b'{"a":1}\n{"a":2}\n',
    "parquet": _parquet(),
}


class _Handler(http.server.BaseHTTPRequestHandler):
    """``/ok`` answers, ``/denied`` refuses, ``/cut`` closes mid-body, ``/reset``
    closes without an answer to a GET and ``/changed`` answers ranged reads with
    another ETag each time."""

    reads = 0

    def _answer(self, body: bool) -> None:
        location = self.path.split("?")[0]
        payload = PAYLOADS[location.rsplit(".", 1)[-1]]
        kind = location.split("/")[1]
        if kind == "denied":
            self.send_response(403)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if body and kind == "reset":
            self.close_connection = True
            return
        ranged = self.headers.get("Range")
        chunk = payload
        self.send_response(206 if ranged else 200)
        if ranged:
            first, last = ranged.partition("=")[2].split("-")
            chunk = payload[int(first) : int(last) + 1]
            self.send_header("Content-Range", f"bytes {first}-{last}/{len(payload)}")
        if kind == "changed":
            type(self).reads += 1
            self.send_header("ETag", f'"v{type(self).reads}"')
        cut = body and kind == "cut"
        self.send_header("Content-Length", str(len(chunk) + (100 if cut else 0)))
        self.end_headers()
        if body:
            self.wfile.write(chunk)
        self.close_connection = True

    def do_HEAD(self) -> None:
        self._answer(body=False)

    def do_GET(self) -> None:
        self._answer(body=True)

    def log_message(self, format: str, *args: Any) -> None:
        pass


@pytest.fixture(scope="module")
def host() -> Iterator[str]:
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


def _url(host: str, path: str) -> str:
    return f"http://{USER}:{PASSWORD}@{host}{path}?X-Amz-Signature={QUERY}#{FRAGMENT}"


def _leaks(texts: dict[str, str]) -> list[str]:
    return [f"{name}: {mark}" for name, text in texts.items() for mark in MARKS if mark in text]


@pytest.mark.parametrize("fmt", list(PAYLOADS))
def test_reports_name_the_url_without_its_secrets(
    host: str, fmt: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    report = asyncio.run(dp_async.profile_url(_url(host, f"/ok/data.{fmt}")))
    texts = {
        "source": report.source,
        "repr": repr(report),
        "to_dict": repr(report.to_dict()),
        "to_json": report.to_json(),
        "to_markdown": report.to_markdown(),
        "to_llm_context": report.to_llm_context(),
        "html": report._repr_html_(),
        "log": caplog.text,
    }
    assert not _leaks(texts)
    assert f"http://***@{host}/ok/data.{fmt}?***" in report.source


@pytest.mark.parametrize("fmt", list(PAYLOADS))
@pytest.mark.parametrize("kind", ["denied", "cut", "reset", "refused"])
def test_errors_name_the_url_without_its_secrets(
    host: str, fmt: str, kind: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    if kind == "refused":
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            host = f"127.0.0.1:{probe.getsockname()[1]}"
    with pytest.raises((OSError, RuntimeError, ValueError)) as caught:
        asyncio.run(dp_async.profile_url(_url(host, f"/{kind}/data.{fmt}")))
    texts = {
        "message": str(caught.value),
        "repr": repr(caught.value),
        "traceback": "".join(traceback.format_exception(caught.value)),
        "log": caplog.text,
    }
    assert not _leaks(texts)


def test_a_changed_object_is_named_without_its_secrets(host: str) -> None:
    with pytest.raises(OSError) as caught:
        asyncio.run(dp_async.profile_url(_url(host, "/changed/data.parquet")))
    assert "/changed/data.parquet" in str(caught.value)
    assert not _leaks({"message": str(caught.value)})


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
@pytest.mark.parametrize("authority", ["{user}:{password}@[bad", "{user}:{password}/x@127.0.0.1"])
def test_a_malformed_url_is_refused_without_its_secrets(authority: str, fmt: str) -> None:
    location = authority.format(user=USER, password=PASSWORD)
    url = f"http://{location}/data.{fmt}?sig={QUERY}"
    with pytest.raises((OSError, RuntimeError, ValueError)) as caught:
        asyncio.run(dp_async.profile_url(url))
    assert not _leaks({"message": str(caught.value)})


def test_a_url_with_another_scheme_is_refused_without_its_secrets(host: str) -> None:
    with pytest.raises(RuntimeError, match="expected an http") as caught:
        asyncio.run(dp_async.profile_url(_url(host, "/a.csv").replace("http://", "ftp://")))
    assert not _leaks({"message": str(caught.value)})
