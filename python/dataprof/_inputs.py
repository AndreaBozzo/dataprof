"""Dependency-free input decoding into named columns."""

from __future__ import annotations as _annotations

import datetime as _datetime
import decimal as _decimal
import json as _json
import math as _math
from typing import Any as _Any

#: One column handed to the core: its name, its cells (`None` for null), the
#: ascending row indices of the cells that were a dict or a list, those of the
#: cells that were a non-numeric typed scalar (see `_is_typed_scalar`), and
#: those of the cells that were a finite typed number (see `_is_typed_number`).
#: A container crosses as JSON text; the indices are what tell the core it was
#: not a string, so a column of containers profiles as ``nested`` (#637).
_Column = tuple[str, list[str | None], list[int], list[int], list[int]]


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


def _is_typed_number(value: object) -> bool:
    """Whether a cell is a finite Python or NumPy number rather than text.

    Finite numbers cross as decimal strings, so listing their rows keeps
    text-only heuristics such as ``dot_grouped_count`` off them while still
    letting numeric null markers match by value, as on the Arrow paths.
    ``NaN`` becomes null in ``_cell_to_str`` and infinities are handled by
    ``_is_typed_scalar``.
    """
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return True
    if isinstance(value, float):
        return _math.isfinite(value)
    if isinstance(value, _decimal.Decimal):
        return value.is_finite()
    kind = _numpy_kind(value)
    if kind in ("i", "u"):
        return True
    if kind == "f":
        return _math.isfinite(value)  # ty: ignore[invalid-argument-type]
    return False


def _column(name: str, values: _Any) -> _Column:
    """Render one column's cells and record containers, typed scalars and typed numbers."""
    values = list(values)
    containers = [row for row, value in enumerate(values) if _is_container(value)]
    scalars = [row for row, value in enumerate(values) if _is_typed_scalar(value)]
    numbers = [row for row, value in enumerate(values) if _is_typed_number(value)]
    return (name, [_cell_to_str(v) for v in values], containers, scalars, numbers)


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
    if _is_container(value):
        try:
            return _json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        except (TypeError, ValueError):
            # Contents aren't JSON-serialisable (datetime, set, circular ref, ...);
            # fall back to str() so one odd cell doesn't abort profiling.
            return str(value)
    return str(value)


def _pandas_to_pyarrow_table(  # noqa: C901
    df: _Any,
    pyarrow: _Any,
    *,
    container_markers: bool = False,
    number_markers: bool = False,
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

    When requested, return the table, the container flags, the typed scalar
    flags (see `_is_typed_scalar`), and (when ``number_markers=True``) the typed
    number flags (see `_is_typed_number`) collected during that same fallback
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
        if container_markers and number_markers:
            return (table, {}, {}, {})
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
        rendered_cols: dict[int, list[str | None]] = {}
        markers: dict[int, list[bool]] = {}
        scalar_markers: dict[int, list[bool]] = {}
        typed_number_markers: dict[int, list[bool]] = {}
        for index, name in failing_cols.items():
            col = df[name]
            try:
                cells = zip(col.isna(), col) if hasattr(col, "isna") else ((False, v) for v in col)
                rendered = []
                flags = []
                scalar_flags = []
                number_flags = []
                for is_missing, value in cells:
                    rendered.append(None if is_missing else _cell_to_str(value))
                    if container_markers:
                        flags.append(not is_missing and _is_container(value))
                        scalar_flags.append(not is_missing and _is_typed_scalar(value))
                    if number_markers:
                        number_flags.append(not is_missing and _is_typed_number(value))
                df_fixed[name] = rendered
                rendered_cols[index] = rendered
                if any(flags):
                    markers[index] = flags
                if any(scalar_flags):
                    scalar_markers[index] = scalar_flags
                if any(number_flags):
                    typed_number_markers[index] = number_flags
            except Exception as exc:
                raise ValueError(
                    f"pandas DataFrame: column {name!r} could not be converted for profiling: {exc}"
                ) from exc

        try:
            table = pyarrow.Table.from_pandas(df_fixed, preserve_index=False)
            # On pandas 3+, assigning a list of Python strings creates a StringDtype
            # column that pyarrow exports as large_string, whereas a non-fallback
            # object column of strings exports as string. Normalize fallback columns
            # to string when it fits so chunks of the same object column share one
            # Arrow schema across a frame iterable (#1645).
            for index, rendered in rendered_cols.items():
                field = table.schema.field(index)
                if field.type != pyarrow.string():
                    try:
                        col_array = pyarrow.array(rendered, type=pyarrow.string())
                    except pyarrow.ArrowCapacityError:
                        continue
                    table = table.set_column(index, field.name, col_array)
            if container_markers and number_markers:
                return (table, markers, scalar_markers, typed_number_markers)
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

    lengths = {len(cells) for _, cells, *_ in columns}
    if len(lengths) > 1:
        widths = ", ".join(f"{n}={len(c)}" for n, c, *_ in columns)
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
