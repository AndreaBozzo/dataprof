"""Path normalization shared by profiling and report persistence."""

from __future__ import annotations as _annotations

import errno as _errno
import os as _os
import pathlib as _pathlib
import re as _re


def _normalize_pathlike(path: str | _os.PathLike[str], *, arg_name: str = "path") -> str:
    """Normalize Python path-like input to the string form expected by Rust."""
    if isinstance(path, str):
        return path
    if isinstance(path, _os.PathLike):
        normalized = _os.fspath(path)
        if isinstance(normalized, str):
            return normalized
    raise TypeError(
        f"argument '{arg_name}': expected str or path-like object, "
        f"got {type(path).__module__}.{type(path).__name__}"
    )


def _url_scheme(path: str | _os.PathLike[str]) -> str | None:
    """The scheme when ``path`` is a URL rather than a path, else None.

    ``Path`` collapses the ``//``. One letter is a Windows drive.
    """
    match = _re.match(r"([A-Za-z][A-Za-z0-9+.-]+):[/\\]", _os.fspath(path))
    return match[1].lower() if match else None


def _url_hint(scheme: str) -> str:
    """Why a URL is refused where a path belongs. Never the URL, which can hold
    credentials."""
    if scheme in ("http", "https"):
        return (
            f"got a URL ({scheme}), and only local files are read here: "
            "fetch it yourself (for example with httpx or requests) and pass "
            "the bytes or a local file"
        )
    return (
        f"got a URL ({scheme}), and only local files are read here: "
        "open it with its own library and pass the bytes, a DataFrame or an Arrow stream"
    )


def _normalize_existing_file(path: str | _os.PathLike[str], *, arg_name: str = "path") -> str:
    normalized = _normalize_pathlike(path, arg_name=arg_name)
    try:
        _pathlib.Path(normalized).stat()
    except OSError as exc:
        # Windows reports a URL as an invalid name, other systems as missing.
        if (scheme := _url_scheme(normalized)) is not None:
            raise FileNotFoundError(_url_hint(scheme)) from None
        if not isinstance(exc, FileNotFoundError):
            raise
        raise FileNotFoundError(_errno.ENOENT, _os.strerror(_errno.ENOENT), normalized) from None
    return normalized
