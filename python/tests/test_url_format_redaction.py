"""``profile_url`` infers the format from the URL's path only, and its error
names the redacted URL, never the user name, password or query (#1499).

A URL without an extension is read as CSV, so its request is sent to a closed
local port and refused; an unknown extension fails before any request.
"""

from __future__ import annotations

import asyncio

import pytest
from dataprof.asyncio import _HAS_URL, profile_url

if not _HAS_URL:
    pytest.skip("Async URL profiling not compiled.", allow_module_level=True)

SECRET = "sentinelpw"
QUERY = "sentinelquery"

CASES = {
    "no path": f"http://audit_user:fake.{SECRET}@localhost:9?token={QUERY}",
    "no path, several dots": f"http://user:a.b.c.{SECRET}@localhost:9#{QUERY}",
    "root path": f"http://user:pw.{SECRET}@localhost:9/?token={QUERY}",
    "path without extension": f"http://user:pw.{SECRET}@localhost:9/data?token={QUERY}",
    "unknown extension": f"http://user:pw.{SECRET}@localhost:9/data.xyz?token={QUERY}",
    # Not a valid URL, but a pasted one: the path then holds part of the
    # password, so only the redacted error keeps it out.
    "unencoded / in the password": f"http://user:pa/ss.{SECRET}@localhost:9",
    "percent-encoded @ in the password": f"http://user:p%40w.{SECRET}@localhost:9?token={QUERY}",
}

# Without an extension the URL is read as CSV, so the request is sent and
# refused; only an unknown extension stops before it.
# A format error names the URL as ``redact_url`` gives it.
_EXPECTED = {
    "unknown extension": "of http://***@localhost:9/data.xyz?*** from its path. Use .format()",
    "unencoded / in the password": "of http://*** from its path. Use .format()",
}


def _error(url: str) -> str:
    try:
        asyncio.run(profile_url(url))
    except Exception as error:  # noqa: BLE001 - any error type is checked for its text
        return str(error)
    return ""


def test_unknown_format_error_shows_no_credentials() -> None:
    wrong = []
    for case, url in CASES.items():
        text = _error(url)
        lower = text.lower()
        if not text:
            wrong.append(f"{case}: profiled, expected a format error")
        elif SECRET in lower or QUERY in lower:
            wrong.append(f"{case}: leaks a credential: {text}")
        elif (expected := _EXPECTED.get(case, "HTTP request failed")) not in text:
            wrong.append(f"{case}: expected {expected!r}: {text}")
    assert not wrong, "\n".join(wrong)


def test_a_csv_path_still_infers_csv() -> None:
    # Port 9 is closed, so the request fails after the format was inferred.
    text = _error(f"http://user:pw.{SECRET}@127.0.0.1:9/data.csv?token={QUERY}")
    assert "HTTP request failed" in text, text
    assert SECRET not in text.lower() and QUERY not in text.lower(), text


def test_a_password_with_an_unencoded_delimiter_reaches_no_error() -> None:
    # A password holding an unencoded '/', '?' or '#' right after a user name
    # and a ':' leaves an authority that reads as a host and port
    # (``user:1234``), so neither may reach the error on any route.
    user = "sentineluser"
    wrong = []
    for shape in ("1234/", "123456/", "/", "p]a/", "12?", "12#"):
        for suffix in ("", "/data.xyz", "/data.csv", "/data.parquet?token=x"):
            url = f"http://{user}:{shape}{SECRET}@localhost:9{suffix}"
            text = _error(url)
            if not text:
                wrong.append(f"{url}: profiled, expected an error")
            elif user in text.lower() or SECRET in text.lower():
                wrong.append(f"{url}: leaks a credential: {text}")
    assert not wrong, "\n".join(wrong)


def test_a_bracket_that_opens_no_address_reaches_no_error() -> None:
    # A user name that starts with a '[' opens no IPv6 literal, so the ':'
    # after it still starts a password, and neither may reach the error on
    # any route (#1508).
    user = "sentineluser"
    wrong = []
    for shape in ("pw/", "1234/", "12?", "12#", "p]a/", "]/"):
        for suffix in ("", "/data.xyz", "/data.csv", "/data.parquet?token=x"):
            url = f"http://[{user}:{shape}{SECRET}@localhost:9{suffix}"
            text = _error(url)
            if not text:
                wrong.append(f"{url}: profiled, expected an error")
            elif user in text.lower() or SECRET in text.lower():
                wrong.append(f"{url}: leaks a credential: {text}")
    assert not wrong, "\n".join(wrong)
