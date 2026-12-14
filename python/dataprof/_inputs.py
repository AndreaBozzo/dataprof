"""Dependency-free input decoding into named columns."""

from __future__ import annotations as _annotations

import csv as _csv
import datetime as _datetime
import decimal as _decimal
import io as _io
import json as _json
import math as _math
import re as _re
import threading as _threading
from typing import Any as _Any

from ._dataprof import _decode_csv_text, _detect_csv_delimiter, _jsonl_line_error


def _bytes_buffer(source: bytes | bytearray | memoryview | _io.BytesIO) -> _io.BytesIO:
    if isinstance(source, _io.BytesIO):
        return _io.BytesIO(source.getvalue())
    return _io.BytesIO(bytes(source))


class _NonStandardJsonConstant(ValueError):
    """A JSON token the readers refuse: a JavaScript numeric constant that RFC
    8259 does not permit, an integer outside the 64-bit range, a number that
    overflows a float, or a string escape that encodes a lone surrogate.

    ``description`` names the problem for an error message.
    """

    def __init__(self, value: str, description: str | None = None) -> None:
        super().__init__(value)
        self.value = value
        self.description = description or f"non-standard numeric constant {value!r}"


def _reject_nonstandard_json_constant(value: str) -> None:
    raise _NonStandardJsonConstant(value)


_INT64_MIN = -(2**63)
_UINT64_MAX = 2**64 - 1


def _parse_json_int(token: str) -> int:
    # The file and async readers hold an integer outside the 64-bit range as
    # the nearest float, so they refuse it rather than merge distinct values;
    # bytes refuse it too, so every route reads the same input alike (#1103).
    # The value stays out of the message, as with every record error.
    # A token over 20 digits is out of range whatever its value, and is refused
    # before int(), which raises its own ValueError past Python's digit limit.
    value = int(token) if len(token.lstrip("-")) <= 20 else None
    if value is None or not _INT64_MIN <= value <= _UINT64_MAX:
        raise _NonStandardJsonConstant(
            token,
            "an integer outside the 64-bit range; write such integers as strings to profile them",
        )
    return value


class _FloatLiteral(float):
    """A JSON float whose literal names a value the float does not hold.

    ``1000000000000000.01`` reads as ``1000000000000000.0``, so distinct
    literals became one value. A cell profiles as the literal instead, as the
    file and async readers do for a field (#1156). Inside a container it stays
    the float: ``json.dumps`` writes a float subclass as the float.
    """

    literal: str


def _decimal_value(text: str) -> tuple[bool, str, int]:
    """A decimal number as (negative, significant digits, power of ten of the
    last digit), so that equal values compare equal however they are spelled.

    ``decimal.Decimal`` refuses an exponent like ``1e-99999999999999999999``,
    which JSON allows and a float reads as zero. Such an exponent lies far
    outside the float range either way, so it is clamped, as the file readers
    do (#1156).
    """
    negative = text.startswith("-")
    mantissa, _, exponent_text = text.lstrip("-").lower().partition("e")
    # Leading zeros do not make an exponent larger: `1e000` is `1`.
    magnitude = exponent_text.lstrip("+-").lstrip("0")
    sign = -1 if exponent_text.startswith("-") else 1
    exponent = sign * (10**30 if len(magnitude) > 18 else int(magnitude or "0"))
    whole, _, fraction = mantissa.partition(".")
    significant = (whole + fraction).lstrip("0")
    trimmed = significant.rstrip("0")
    if not trimmed:
        return (False, "", 0)
    return (negative, trimmed, exponent - len(fraction) + len(significant) - len(trimmed))


def _parse_json_float(token: str) -> float:
    # json.loads turns a finite token past the float range, like 1e400, into
    # infinity, which then profiles as one invalid value with no parse error.
    # The file and async readers refuse it as out of range (#1086).
    value = float(token)
    if _math.isinf(value):
        raise _NonStandardJsonConstant(token, "a number outside the 64-bit float range")
    # repr writes the shortest digits that read back as the same float.
    if token != repr(value) and _decimal_value(token) != _decimal_value(repr(value)):
        lossy = _FloatLiteral(value)
        lossy.literal = token
        return lossy
    return value


#: A ``\uXXXX`` escape in the surrogate range, paired or not.
_SURROGATE_ESCAPE = _re.compile(r"\\u[dD][89a-fA-F][0-9a-fA-F]{2}")
_SURROGATE = _re.compile("[\ud800-\udfff]")


def _reject_lone_surrogates(text: str, value: _Any) -> None:
    # json.loads joins an escaped pair into one character but keeps a lone
    # surrogate escape as a code point no UTF-8 string can hold, so the record
    # crashed later with UnicodeEncodeError. The file and async readers refuse
    # it while decoding (#1142). Decoded UTF-8 holds no surrogate of its own,
    # so one found here came from an escape, in a key or in a string value.
    if not _SURROGATE_ESCAPE.search(text):
        return
    stack = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, str):
            found = _SURROGATE.search(item)
            if found:
                # The code point came from an escape, so the text spells it.
                escape = _re.compile(rf"\\u{ord(found.group()):04x}", _re.IGNORECASE)
                spelling = escape.search(text)
                assert spelling is not None
                raise _NonStandardJsonConstant(
                    spelling.group(), "a lone surrogate escape, which is not valid Unicode"
                )
        elif isinstance(item, dict):
            stack.extend(item)
            stack.extend(item.values())
        elif isinstance(item, list):
            stack.extend(item)


def _strict_json_loads(text: str) -> _Any:
    """Decode RFC 8259 JSON, rejecting Python's NaN/Infinity extensions,
    integers outside the 64-bit range, numbers that overflow a float and lone
    surrogate escapes."""
    value = _json.loads(
        text,
        parse_constant=_reject_nonstandard_json_constant,
        parse_int=_parse_json_int,
        parse_float=_parse_json_float,
    )
    _reject_lone_surrogates(text, value)
    return value


# --- Dependency-free columnar inputs (see _dataprof.profile_columns) ---
#
# dict, list-of-dicts, and decoded byte buffers all reduce to named columns of
# optional strings, which the Rust core types and profiles directly. Keeping
# these off pandas is what lets the base wheel honour its documented contract.

#: One column handed to the core: its name, its cells (`None` for null), the
#: ascending row indices of the cells that were a dict or a list, and those of
#: the cells that were a typed scalar (see `_is_typed_scalar`). A container
#: crosses as JSON text; the indices are what tell the core it was not a
#: string, so a column of containers profiles as ``nested`` (#637).
_Column = tuple[str, list[str | None], list[int], list[int]]


def _is_container(value: object) -> bool:
    """Whether a cell is one `_cell_to_str` renders as a container."""
    return isinstance(value, (dict, list))


def _numpy_kind(value: object) -> str | None:
    """The dtype kind of a NumPy scalar, without importing NumPy."""
    dtype = getattr(value, "dtype", None)
    if dtype is None or getattr(value, "ndim", None) != 0:
        return None
    kind = getattr(dtype, "kind", None)
    return kind if isinstance(kind, str) else None


def _is_infinite(value: object) -> bool:
    """Whether a cell is an infinite float, NumPy float or ``Decimal``."""
    if isinstance(value, float) or _numpy_kind(value) == "f":
        return _math.isinf(value)  # ty: ignore[invalid-argument-type]
    return isinstance(value, _decimal.Decimal) and value.is_infinite()


def _is_typed_scalar(value: object) -> bool:
    """Whether a cell is a boolean, temporal or infinite value rather than text.

    It renders as text, so listing its row keeps a text null vocabulary such as
    ``null_values=["true"]``, ``["1900-01-01"]`` or ``["inf"]`` off it, as on
    the typed Arrow paths, while the same string still matches. A finite
    number needs no marker: its text is a decimal, which only a numeric marker
    can name, by value, on either path. ``NaT`` stays unlisted because
    `_cell_to_str` emits a null for it.
    """
    if isinstance(value, bool) or _is_infinite(value):
        return True
    if isinstance(value, (_datetime.date, _datetime.time, _datetime.timedelta)) or _numpy_kind(
        value
    ) in ("b", "M", "m"):
        return bool(value == value)
    return False


def _column(name: str, values: _Any) -> _Column:
    """Render one column's cells and record which were containers or typed scalars."""
    values = list(values)
    containers = [row for row, value in enumerate(values) if _is_container(value)]
    scalars = [row for row, value in enumerate(values) if _is_typed_scalar(value)]
    return (name, [_cell_to_str(v) for v in values], containers, scalars)


def _cell_to_str(value: object) -> str | None:
    """Render one Python cell as the string the core will type-infer.

    ``None``, NaN (float, NumPy float, ``Decimal``), pandas ``NA`` and pandas or
    NumPy ``NaT`` become nulls here. The core additionally treats
    null-like tokens (``""``, ``"null"``, ``"nan"``, ``"NA"``, ``"None"``, ...) as
    missing, so the result matches what the CSV and Arrow paths report for the
    same data.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    cls = type(value)
    if cls.__name__ in ("NAType", "NaTType") and cls.__module__.startswith("pandas."):
        return None
    if isinstance(value, float) and _math.isnan(value):
        return None
    if isinstance(value, _decimal.Decimal) and value.is_nan():
        return None
    if _numpy_kind(value) in ("f", "M", "m") and value != value:  # NumPy NaN or NaT
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, _FloatLiteral):
        return value.literal
    if _is_container(value):
        try:
            return _json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        except (TypeError, ValueError):
            # Contents aren't JSON-serialisable (datetime, set, circular ref, ...);
            # fall back to str() so one odd cell doesn't abort profiling.
            return str(value)
    return str(value)


def _pandas_to_pyarrow_table(  # noqa: C901
    df: _Any, pyarrow: _Any, *, container_markers: bool = False
) -> _Any:
    """Convert a pandas DataFrame to a pyarrow Table, handling mixed object columns.

    Profiles ``df.columns`` only (``preserve_index=False``): the DataFrame index
    (unnamed, named, or MultiIndex) is never included as columns. Callers that
    want index levels profiled as data call ``df.reset_index()`` first.

    Fast path: delegates directly to
    ``pyarrow.Table.from_pandas(df, preserve_index=False)``.
    Fallback path: for object and categorical columns whose values Arrow cannot
    cast into a single type (e.g. numeric with placeholder text or mixed
    booleans/dates), converts their cells via ``_cell_to_str`` into string arrays
    so they can be profiled with ``type_homogeneity`` rather than aborting (#976).

    When requested, return the table, the container flags and the typed scalar
    flags (see `_is_typed_scalar`) collected during that same fallback
    conversion. Flags use original column positions and cover all source rows;
    native analysis applies its row cap and column projection.
    """
    try:
        table = pyarrow.Table.from_pandas(df, preserve_index=False)
        if table.num_columns == 0 and len(df) > 0:
            # A frame with no columns converts to a table with no rows; keep
            # the frame's row count through a zero-field struct array, built
            # from its length alone so no per-row object is allocated.
            rows = pyarrow.Array.from_buffers(pyarrow.struct([]), len(df), [None], children=[])
            table = pyarrow.Table.from_batches([pyarrow.RecordBatch.from_struct_array(rows)])
        return (table, {}, {}) if container_markers else table
    except (pyarrow.ArrowInvalid, pyarrow.ArrowTypeError):
        # If columns have duplicate labels, pyarrow Table.from_pandas fails with
        # ValueError; duplicate column frames cannot be converted.
        if hasattr(df.columns, "is_unique") and not df.columns.is_unique:
            raise

        failing_cols: dict[int, _Any] = {}
        for i in range(len(df.columns)):
            col = df.iloc[:, i]
            # CategoricalDtype is an extension dtype whose name is "category".
            # It can also hold mixed Python values that Arrow cannot cast.
            if col.dtype != object and getattr(col.dtype, "name", None) != "category":
                continue
            name = df.columns[i]
            try:
                pyarrow.Array.from_pandas(col)
            except (pyarrow.ArrowInvalid, pyarrow.ArrowTypeError):
                failing_cols[i] = name

        if not failing_cols:
            raise

        df_fixed = df.copy(deep=False)
        markers: dict[int, list[bool]] = {}
        scalar_markers: dict[int, list[bool]] = {}
        for index, name in failing_cols.items():
            col = df[name]
            try:
                cells = zip(col.isna(), col) if hasattr(col, "isna") else ((False, v) for v in col)
                rendered = []
                flags = []
                scalar_flags = []
                for is_missing, value in cells:
                    rendered.append(None if is_missing else _cell_to_str(value))
                    if container_markers:
                        flags.append(not is_missing and _is_container(value))
                        scalar_flags.append(not is_missing and _is_typed_scalar(value))
                df_fixed[name] = rendered
                if any(flags):
                    markers[index] = flags
                if any(scalar_flags):
                    scalar_markers[index] = scalar_flags
            except Exception as exc:
                raise ValueError(
                    f"pandas DataFrame: column {name!r} could not be converted for profiling: {exc}"
                ) from exc

        try:
            table = pyarrow.Table.from_pandas(df_fixed, preserve_index=False)
            return (table, markers, scalar_markers) if container_markers else table
        except Exception as exc:
            for name in failing_cols.values():
                try:
                    pyarrow.Array.from_pandas(df_fixed[name])
                except (pyarrow.ArrowInvalid, pyarrow.ArrowTypeError) as col_exc:
                    raise ValueError(
                        f"pandas DataFrame: column {name!r} could not be converted for profiling: "
                        f"{col_exc}"
                    ) from col_exc
            raise ValueError(f"pandas DataFrame conversion failed: {exc}") from exc


def _pandas_native_types(df: _Any, table: _Any) -> list[str | None]:
    """Each column's pandas dtype, in the order of ``table``'s columns (#906).

    ``table`` is ``df`` converted by ``_pandas_to_pyarrow_table`` with
    ``preserve_index=False``, so its columns match ``df.columns`` in order and
    never include the index. A layout this cannot match column for column
    records no dtype rather than a wrong one.
    """
    dtypes: list[str | None] = [str(dtype) for dtype in df.dtypes]
    if table.num_columns == len(dtypes):
        return dtypes
    return [None] * table.num_columns


def _columns_from_dict(source: dict[_Any, _Any]) -> list[_Column]:
    """Convert a dict of equal-length sequences into columns."""
    columns: list[_Column] = []
    normalized_names: set[str] = set()
    for key, values in source.items():
        name = str(key)
        if name in normalized_names:
            raise ValueError(
                f"dict input: column keys collide after string conversion at {name!r}. "
                "Use distinct string column names."
            )
        normalized_names.add(name)
        if isinstance(values, (str, bytes)) or not isinstance(values, (list, tuple)):
            raise TypeError(
                f"dict input: column {key!r} must be a list or tuple of cells, "
                f"got {type(values).__name__}. For a single row, pass [{{...}}]."
            )
        columns.append(_column(name, values))

    lengths = {len(cells) for _, cells, _, _ in columns}
    if len(lengths) > 1:
        widths = ", ".join(f"{n}={len(c)}" for n, c, _, _ in columns)
        raise ValueError(f"dict input: columns have differing lengths ({widths}).")
    return columns


def _columns_from_records(
    rows: list[dict[_Any, _Any]],
    max_rows: int | None = None,
) -> tuple[list[_Column], int]:
    """Convert a list of row dicts into columns, keyed in first-seen order.

    Returns the columns and the source row count. The row count is carried
    separately because records with no fields at all produce no columns to hold
    it: ``[{}, {}]`` is two rows against zero columns, the same shape the file
    scanner reports, not an empty input.

    Rows need not share keys; a row missing a key contributes a null there.

    ``max_rows`` caps *key discovery* at the first ``max_rows`` rows, so a column
    that only appears past the cap is never surfaced. Cells are materialised for
    one row beyond the cap: the Rust profiler ignores that extra row (it analyses
    only ``max_rows`` of them) but uses its presence to detect that the source was
    truncated, without us stringifying every dropped row.
    """
    key_rows = rows if max_rows is None else rows[:max_rows]
    cell_rows = rows if max_rows is None else rows[: max_rows + 1]
    keys = list(dict.fromkeys(key for row in key_rows for key in row))

    normalized_names = [str(key) for key in keys]
    if len(set(normalized_names)) != len(normalized_names):
        collisions = sorted(
            name for name in set(normalized_names) if normalized_names.count(name) > 1
        )
        raise ValueError(
            "list-of-dicts input: column keys collide after string conversion: "
            f"{collisions!r}. Use distinct string column names."
        )

    columns = [
        _column(name, (row.get(key) for row in cell_rows))
        for key, name in zip(keys, normalized_names, strict=True)
    ]
    return columns, len(cell_rows)


def _unclosed_quote_at(text: str, delimiter: str, quote: str = '"') -> int | None:
    """Offset of a quote that opens a field and is never closed, if any.

    ``csv.reader`` outside strict mode, like the Rust CSV readers, reads a quote
    that is never closed as a field running to the end of the input, swallowing
    every following row (#782). The rules match theirs: a quote opens a field
    only at the start of one, and a doubled quote inside a field is a literal.
    Only quote characters are visited.
    """
    opened: int | None = None
    index = text.find(quote)
    while index >= 0:
        if opened is not None:
            if text.startswith(quote, index + 1):
                index = text.find(quote, index + 2)
                continue
            opened = None
        elif index == 0 or text[index - 1] in (delimiter, "\r", "\n"):
            opened = index
        index = text.find(quote, index + 1)
    return opened


_NOT_A_LINE_END = _re.compile(r"[^\r\n]")

#: ``csv.field_size_limit`` is process-wide, so the raise and the restore around
#: one parse must not interleave with another thread's.
_FIELD_LIMIT_LOCK = _threading.Lock()


#: How CSV bytes were split: the delimiter, with ``(header_fields, runner_up,
#: unlisted_delimiter)`` from detection when the caller did not set it (#1100).
_CsvSource = tuple[str, tuple[int, str | None, str | None] | None]


def _columns_from_csv_bytes(
    buffer: _io.BytesIO,
    delimiter: str | None,
    max_rows: int | None = None,
    encoding: str | None = None,
) -> tuple[list[_Column], _CsvSource]:
    """Parse CSV bytes with no field-size limit below the input's own length.

    The Rust CSV readers have no per-field limit, while ``csv.reader`` refuses a
    field over 131,072 characters by default (#1173). No field is longer than
    the input, so its byte length is limit enough; it stays within a C long,
    which is what the setting takes on every platform.
    """
    limit = min(buffer.getbuffer().nbytes, 2**31 - 1)
    with _FIELD_LIMIT_LOCK:
        previous = _csv.field_size_limit()
        _csv.field_size_limit(max(previous, limit))
        try:
            return _parse_csv_bytes(buffer, delimiter, max_rows, encoding)
        finally:
            _csv.field_size_limit(previous)


def _parse_csv_bytes(
    buffer: _io.BytesIO,
    delimiter: str | None,
    max_rows: int | None = None,
    encoding: str | None = None,
) -> tuple[list[_Column], _CsvSource]:
    """Parse CSV bytes into columns, preserving explicit empty fields as ``""``.

    Returns the columns with the delimiter they were split on, and what
    detection saw when it chose it.

    Explicit empty CSV fields stay present strings (``""``) so downstream
    classification can distinguish them from typed nulls while applying the
    active null vocabulary.

    ``max_rows`` bounds the rows read: a record past the cap is not part of the
    profile, so it is never parsed, and a ragged row or an unclosed quote there
    is not refused (#757).
    """
    # Match the Rust CSV readers: a UTF-8 BOM marks the encoding and is not part
    # of the first column's name.
    delimiter_bytes = buffer.getvalue()
    if encoding is None or (isinstance(encoding, str) and encoding.lower() == "utf-8"):
        text = delimiter_bytes.decode("utf-8-sig")
    else:
        text = _decode_csv_text(delimiter_bytes, encoding)
        if delimiter is None:
            delimiter_bytes = text.encode("utf-8")
    source: _CsvSource
    if delimiter is None:
        # The detector every file and async route uses, so the same bytes read
        # the same way. csv.Sniffer silently became comma on a sample it could
        # not resolve, which hid a column and passed a gate (#1095).
        delimiter, header_fields, runner_up, unlisted = _detect_csv_delimiter(delimiter_bytes)
        source = (delimiter, (header_fields, runner_up, unlisted))
    else:
        source = (delimiter, None)

    def refuse_an_unclosed_quote() -> None:
        # This reader has no flexible mode to record the problem in, so it
        # refuses, as it refuses a ragged row. A quote left open swallows every
        # row after it, so only a read that reached the end of the text has
        # reached it: one stopped by the cap leaves it unjudged.
        unclosed = _unclosed_quote_at(text, delimiter)
        if unclosed is not None:
            before = text[:unclosed]
            line = before.count("\n") + before.count("\r") - before.count("\r\n") + 1
            raise ValueError(
                f"csv bytes: the quote opened on line {line} is never closed, so every "
                f"row after it would be read into one field. Close the quote, or write "
                f"the data to a file to use the flexible CSV engine (csv_flexible=True), "
                f"which profiles it and sets unterminated_quote."
            )

    stream = _io.StringIO(text, newline="")
    reader = _csv.reader(stream, delimiter=delimiter)
    try:
        # Rust's CSV readers ignore blank physical records, including those
        # before the header. A quoted empty field is still a real record.
        header = next(row for row in reader if row)
    except StopIteration:
        return [], source

    # Reject duplicate headers before profiling: name-keyed mapping access would
    # otherwise shadow one column and silently drop its profile. Single pass,
    # first-seen order, matching the Rust-side validate_unique_column_names.
    seen: set[str] = set()
    collisions: list[str] = []
    for name in header:
        if name in seen:
            if name not in collisions:
                collisions.append(name)
        else:
            seen.add(name)
    if collisions:
        raise ValueError(
            "csv bytes input: duplicate column name(s): "
            f"{collisions!r}. Column names must be unique."
        )

    def read_to_the_end() -> bool:
        # Whether only line ends are left after the records read. The rest is
        # looked at, never parsed: a record past the cap is not judged, not
        # even against the field-size limit.
        return _NOT_A_LINE_END.search(text, stream.tell()) is None

    cells: list[list[str | None]] = [[] for _ in header]
    rows_read = 0
    while max_rows is None or rows_read < max_rows:
        row = next(reader, None)
        if row is None:
            refuse_an_unclosed_quote()
            break
        if not row:
            continue
        if len(row) != len(header):
            # A row that swallowed the rest of the text is ragged for that
            # reason, which is the one to report.
            if read_to_the_end():
                refuse_an_unclosed_quote()
            raise ValueError(
                f"csv bytes: row {reader.line_num} has {len(row)} fields, "
                f"expected {len(header)}. Write the data to a file to use "
                f"the flexible CSV engine (csv_flexible=True)."
            )
        for i, field in enumerate(row):
            cells[i].append(field)
        rows_read += 1
    else:
        # The cap stopped the read. A record left past it is marked by one
        # null row, as `_columns_from_records` marks it, for the Rust profiler
        # to tell that the source was truncated.
        if read_to_the_end():
            refuse_an_unclosed_quote()
        else:
            for column in cells:
                column.append(None)
    return [(str(name), cells[i], [], []) for i, name in enumerate(header)], source


def _json_kind(value: object) -> str:
    """Name a decoded JSON value's type the way the Rust scanners do."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    return "object"


#: What the file and async JSONL readers trim from a line: Rust's ``str::trim``,
#: the Unicode White_Space set. ``str.strip()`` would also remove U+001C to
#: U+001F, which they keep, and so read a line of them as blank.
_RECORD_WHITESPACE = "".join(
    map(
        chr,
        (
            0x09,
            0x0A,
            0x0B,
            0x0C,
            0x0D,
            0x20,
            0x85,
            0xA0,
            0x1680,
            *range(0x2000, 0x200B),
            0x2028,
            0x2029,
            0x202F,
            0x205F,
            0x3000,
        ),
    )
)


#: The whitespace JSON itself allows around a value (RFC 8259).
_JSON_WHITESPACE = " \t\n\r"


def _blank_outer_white_space(text: str) -> str:
    """Make the Unicode White_Space around a JSON document readable to ``json``.

    The file and async readers read a single object with ``str::trim`` and
    skip the same characters around an array, so no-break space, NEL, LS and
    the rest may surround a document (#1146). ``json.loads`` allows only its
    own four. Each other character of the outer runs becomes a space rather
    than being cut, so a decode error still points at the line and column of
    the original text.
    """
    body = text.strip(_RECORD_WHITESPACE)
    if not body:
        return text
    start = len(text) - len(text.lstrip(_RECORD_WHITESPACE))
    end = start + len(body)

    def blank(run: str) -> str:
        return "".join(c if c in _JSON_WHITESPACE else " " for c in run)

    return blank(text[:start]) + body + blank(text[end:])


#: A JSON number as ``json``'s scanner reads it, which hands the match to its
#: ``parse_int`` or ``parse_float`` hook before reading on (json.scanner).
_JSON_NUMBER = _re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][-+]?[0-9]+)?")

#: The bare words ``json`` hands to its ``parse_constant`` hook.
_JSON_CONSTANTS = ("NaN", "Infinity", "-Infinity")


def _refused_token_start(record: str, token: str) -> int | None:
    """Where in ``record`` the token a ``json.loads`` hook refused begins.

    The hooks get the token without its position. A literal is found as the
    first literal outside strings that spells it, read as ``json`` reads one,
    so ``1e400`` of ``1e400foo`` counts: ``json`` decodes in order and an
    earlier one would have been refused first, while the same text inside a
    string is not a token at all (#1143). A lone surrogate escape is found as
    the first escape inside a string that no adjacent escape pairs. ``None``
    when neither is found, so the caller reports the line without a column
    rather than a wrong one.
    """
    surrogate = token.startswith("\\u")
    i = 0
    while i < len(record):
        char = record[i]
        if char == '"':
            i += 1
            # Where the last high surrogate escape that a low one joined ended,
            # so a low escape knows it was taken.
            joined_at = -1
            while i < len(record) and record[i] != '"':
                if record[i] != "\\":
                    i += 1
                    continue
                if surrogate and _SURROGATE_ESCAPE.match(record, i):
                    # `\uD8xx`-`\uDBxx` is a high surrogate, `\uDCxx`-`\uDFxx`
                    # a low one; json joins a high escape directly followed by
                    # a low one.
                    if record[i + 3] in "89abAB":
                        low = _SURROGATE_ESCAPE.match(record, i + 6)
                        if low is None or record[i + 9] not in "cdefCDEF":
                            return i
                        joined_at = i + 6
                    elif i != joined_at:
                        return i
                i += 6 if record.startswith("\\u", i) else 2
            i += 1
            continue
        constant = next((c for c in _JSON_CONSTANTS if record.startswith(c, i)), None)
        number = None if constant else _JSON_NUMBER.match(record, i)
        literal = constant or (number.group() if number else None)
        if literal is None:
            i += 1
            continue
        if not surrogate and literal == token:
            return i
        i += len(literal)
    return None


def _scan_jsonl_records(
    buffer: _io.BytesIO, on_error: str, max_rows: int | None
) -> tuple[list[dict], int]:
    """Scan JSONL text into row objects, honoring the malformed-record policy.

    Mirrors the file JSONL scanner: a record is a line ended by ``\\n``
    and nothing else, trimmed of Unicode whitespace as it trims it, blank lines
    are ignored, and only object records become rows. ``str.splitlines()``
    would also break at U+2028, U+0085 and other characters a JSON string may
    hold, cutting one record in two (#1087). A record that is either malformed
    or valid JSON that is not an object is skipped-and-counted ("skip") or
    raised on ("strict") — a non-object record is never silently discarded,
    because that would turn the source into a smaller clean-looking dataset.
    Error messages carry the 1-based line number, never the record contents.
    Input that yields no valid record but had skipped ones fails.
    """
    rows: list[dict] = []
    skipped = 0
    for lineno, raw in enumerate(buffer, start=1):
        line = raw.decode("utf-8-sig" if lineno == 1 else "utf-8").removesuffix("\n")
        record = line.strip(_RECORD_WHITESPACE)
        if not record:
            continue
        if max_rows is not None and len(rows) >= max_rows:
            # _columns_from_records needs one extra row to signal truncation.
            # Like the file reader, only check that a nonblank line remains.
            rows.append({})
            break
        try:
            value = _strict_json_loads(record)
        except _json.JSONDecodeError as exc:
            if on_error == "strict":
                # The file readers' message for the line: one reason, column
                # and boundary rule on every route (#1143). ``json`` places
                # most faults elsewhere and cannot tell a record cut short.
                # For a line serde reads although ``json`` refused it,
                # ``json``'s own position and reason stand. The record text is
                # never included.
                message = _jsonl_line_error(line, lineno)
                if message is None:
                    leading = len(line) - len(line.lstrip(_RECORD_WHITESPACE))
                    message = (
                        f"malformed JSON record on line {lineno}, "
                        f"column {leading + exc.colno}: {exc.msg}"
                    )
                raise ValueError(f"jsonl bytes: {message}.") from None
            skipped += 1
            continue
        except _NonStandardJsonConstant as exc:
            if on_error == "strict":
                leading = len(line) - len(line.lstrip(_RECORD_WHITESPACE))
                start = _refused_token_start(record, exc.value)
                where = "" if start is None else f", column {leading + start + 1}"
                raise ValueError(
                    f"jsonl bytes: malformed JSON record on line {lineno}{where} "
                    f"({exc.description})."
                ) from None
            skipped += 1
            continue
        if isinstance(value, dict):
            rows.append(value)
            continue
        if on_error == "strict":
            raise ValueError(
                f"jsonl bytes: non-object JSON record on line {lineno}: expected an "
                f"object with fields to profile, found {_json_kind(value)}."
            )
        skipped += 1
    if not rows and skipped:
        raise ValueError(
            "jsonl bytes: no valid JSON records found "
            "(every record was malformed, not a JSON object, or held an integer "
            "outside the 64-bit range)."
        )
    return rows, skipped


def _scan_json_array_records(values: list, on_error: str) -> tuple[list[dict], int]:
    """Apply the same record policy to the elements of a JSON array document.

    Only objects are rows; any other element is counted ("skip") or raised on
    ("strict") rather than dropped. Positions are 1-based over the elements.
    """
    rows: list[dict] = []
    skipped = 0
    for position, value in enumerate(values, start=1):
        if isinstance(value, dict):
            rows.append(value)
            continue
        if on_error == "strict":
            raise ValueError(
                f"json bytes: non-object JSON record at position {position}: expected an "
                f"object with fields to profile, found {_json_kind(value)}."
            )
        skipped += 1
    if not rows and skipped:
        raise ValueError(
            "json bytes: no valid JSON records found "
            "(every record was malformed, not a JSON object, or held an integer "
            "outside the 64-bit range)."
        )
    return rows, skipped
