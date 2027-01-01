"""Argument checks that give profiling options a readable error.

The native extension converts every option itself, and its own failures read as
conversion internals ("Can't extract `str` to `Vec`", "can't convert negative
int to unsigned", "'set' object is not an instance of 'Sequence'", "'float'
object cannot be interpreted as an integer"). These checks run first and name
the parameter and the form it accepts. They never change what a valid value
does.
"""

from __future__ import annotations as _annotations

import sys as _sys
from collections.abc import Mapping as _Mapping, Sequence as _Sequence
from typing import Any as _Any

from ._dataprof import NullValues as _NullValues

_NullRule = _Sequence[str] | _NullValues
_NullValuesInput = _NullRule | dict[str, _NullRule]
_ValueBoundsInput = dict[str, tuple[float | None, float | None]]
_ValueCountsInput = _Sequence[str] | _Mapping[str, int]


class _PolicyBounds(_ValueBoundsInput):
    """The command can have different bounds for the table and each group."""

    def __init__(self, table: _ValueBoundsInput, groups: _ValueBoundsInput) -> None:
        super().__init__(table)
        self.groups = groups


_VALUE_COUNTS_MAX_LIMIT = 1_024
_GROUP_MAX_LIMIT = 1_024

_U64_MAX = 2**64 - 1
_USIZE_MAX = _sys.maxsize * 2 + 1

# Option name -> largest value the native side accepts.
_UNSIGNED_LIMITS = {
    "max_rows": _U64_MAX,
    "memory_limit_mb": _USIZE_MAX,
    "progress_interval_ms": _U64_MAX,
    "duplicate_rows_exact_limit": _USIZE_MAX,
    "unique_keys_exact_limit": _USIZE_MAX,
    "threads": _USIZE_MAX,
    "csv_skip_lines": _U64_MAX,
}

# Integer options that refuse a bool: True would skip one line, or use one thread.
_NO_BOOL = ("threads", "csv_skip_lines")

#: Default of an option removed in 0.16, to tell "not passed" from any value.
_REMOVED: _Any = object()

# Removed option -> why, for the error that names the removal.
_REMOVED_OPTIONS = {
    "engine": "the columnar engine reads every CSV file, so there is nothing to choose",
    "chunk_size": (
        "it only sized the reads of the incremental engine, which is gone; "
        "use max_rows to profile a prefix"
    ),
    "sampling": (
        "every strategy read the whole file before sampling it; use max_rows to profile a prefix"
    ),
}

# Option name -> what its list holds, for the error message.
_NAME_LISTS = {
    "quality_dimensions": "quality dimension names",
    "metrics": "metric pack names",
    "columns": "column names",
    "positive_columns": "column names",
    "identifier_columns": "column names",
    "temporal_columns": "column names",
    "unchanged_ignore_columns": "column names",
}


def _removed_option_error(name: str) -> ValueError:
    return ValueError(f"{name}= was removed in 0.16: {_REMOVED_OPTIONS[name]}. Drop the argument.")


def _check_removed_options(**passed: _Any) -> None:
    """Refuse an option removed with the incremental CSV engine, whatever its value."""
    for name, value in passed.items():
        if value is not _REMOVED:
            raise _removed_option_error(name)


def _check_unsigned(name: str, value: _Any) -> None:
    if value is None:
        return
    limit = _UNSIGNED_LIMITS[name]
    # A bool is an int. True and False stay on the integer path, as they do
    # when the native conversion accepts them, except for the options added
    # after 0.16. A float, including 2.0, is the wrong type. The constructors
    # raise TypeError and name that type.
    if isinstance(value, float) or (isinstance(value, bool) and name in _NO_BOOL):
        lowest = 1 if name == "threads" else 0
        raise TypeError(
            f"{name} must be an integer between {lowest} and {limit}, got {type(value).__name__}."
        )
    if not isinstance(value, int):
        return
    if not 0 <= value <= limit:
        raise ValueError(f"{name} must be an integer between 0 and {limit}, got {value}.")


def _non_sequence(value: _Any) -> bool:
    """A set, a mapping, or another iterable that has no sequence protocol.

    An object with ``__getitem__`` is left to the native conversion. A pandas
    Index or a numpy array of names is a sequence there, and rejecting it here
    would change a value that already works.
    """
    if isinstance(value, (set, frozenset, _Mapping)):
        return True
    return not hasattr(value, "__getitem__")


def _check_name_list(name: str, value: _Any) -> None:
    if value is None:
        return
    held = _NAME_LISTS[name]
    if isinstance(value, (str, bytes)):
        kind = type(value).__name__
        suggestion = f"[{value!r}]"
        raise TypeError(f"{name} must be a list of {held}, got {kind}; did you mean {suggestion}?")
    if isinstance(value, (list, tuple)):
        for item in value:
            if not isinstance(item, str):
                raise TypeError(
                    f"{name} must be a list of {held}, got {type(item).__name__} {item!r}."
                )
        return
    if _non_sequence(value):
        raise TypeError(f"{name} must be a list of {held}, got {type(value).__name__}.")


def _check_temporal_pairs(value: _Any) -> None:
    if value is None:
        return
    if isinstance(value, (str, bytes)):
        kind = type(value).__name__
        raise TypeError(
            f"temporal_pairs must be a list of (start, end) column pairs, got {kind}; "
            "did you mean [('start_column', 'end_column')]?"
        )
    if isinstance(value, tuple) and len(value) == 2 and all(isinstance(v, str) for v in value):
        raise TypeError(
            "temporal_pairs must be a list of (start, end) column pairs, got a single pair; "
            f"did you mean [{value!r}]?"
        )
    if isinstance(value, (list, tuple)):
        for entry in value:
            if isinstance(entry, (str, bytes)):
                raise TypeError(
                    "temporal_pairs entries must be (start, end) column pairs, "
                    f"got {type(entry).__name__} {entry!r}; did you mean "
                    "[('start_column', 'end_column')]?"
                )
            if not isinstance(entry, (list, tuple)) and _non_sequence(entry):
                raise TypeError(
                    "temporal_pairs entries must be (start, end) column pairs, "
                    f"got {type(entry).__name__} {entry!r}."
                )
        return
    if _non_sequence(value):
        raise TypeError(
            "temporal_pairs must be a list of (start, end) column pairs, "
            f"got {type(value).__name__}."
        )


def _check_unique_count_exact_limits(value: _Any) -> None:
    if value is None:
        return
    if not isinstance(value, dict):
        raise TypeError("unique_count_exact_limits must be a dict from column names to limits.")
    for name, limit in value.items():
        if not isinstance(name, str) or not isinstance(limit, int):
            raise TypeError("unique_count_exact_limits must map string names to integer limits.")
        if not 1 <= limit <= _USIZE_MAX:
            raise ValueError(
                f"unique_count_exact_limits[{name!r}] must be between 1 and {_USIZE_MAX}."
            )


def _check_value_counts(value: _Any) -> None:
    if value is None:
        return
    if isinstance(value, (str, bytes)):
        kind = type(value).__name__
        raise TypeError(
            f"value_counts must be a list of column names or a dict mapping column names to "
            f"limits, got {kind}; did you mean [{value!r}]?"
        )
    if isinstance(value, _Mapping):
        for name, limit in value.items():
            if not isinstance(name, str):
                raise TypeError(
                    "value_counts dict keys must be column name strings, "
                    f"got {type(name).__name__} {name!r}."
                )
            if isinstance(limit, bool) or not isinstance(limit, int):
                raise TypeError(
                    f"value_counts[{name!r}] must be an integer between 1 and "
                    f"{_VALUE_COUNTS_MAX_LIMIT}, got {type(limit).__name__}."
                )
            if not 1 <= limit <= _VALUE_COUNTS_MAX_LIMIT:
                raise ValueError(
                    f"value_counts[{name!r}] must be between 1 and "
                    f"{_VALUE_COUNTS_MAX_LIMIT}, got {limit}."
                )
        return
    if isinstance(value, (list, tuple)):
        for item in value:
            if not isinstance(item, str):
                raise TypeError(
                    f"value_counts must be a list of column names, got "
                    f"{type(item).__name__} {item!r}."
                )
        return
    if _non_sequence(value):
        raise TypeError(
            "value_counts must be a list of column names or a dict mapping column names to "
            f"limits, got {type(value).__name__}."
        )


def _check_group_by(value: _Any) -> None:
    if value is None:
        return
    if not isinstance(value, str):
        raise TypeError(f"group_by must be a column name string, got {type(value).__name__}.")


def _check_group_limit(value: _Any) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(
            f"group_limit must be an integer between 1 and {_GROUP_MAX_LIMIT}, "
            f"got {type(value).__name__}."
        )
    if not 1 <= value <= _GROUP_MAX_LIMIT:
        raise ValueError(f"group_limit must be between 1 and {_GROUP_MAX_LIMIT}, got {value}.")


def _check_profile_options(options: _Mapping[str, _Any]) -> None:
    """Reject a bad list option or integer option before native conversion."""
    for name in _NAME_LISTS:
        _check_name_list(name, options.get(name))
    _check_temporal_pairs(options.get("temporal_pairs"))
    _check_unique_count_exact_limits(options.get("unique_count_exact_limits"))
    _check_value_counts(options.get("value_counts"))
    _check_group_by(options.get("group_by"))
    _check_group_limit(options.get("group_limit"))
    groups = options.get("unique_keys")
    if groups is not None:
        if not isinstance(groups, (list, tuple)):
            raise TypeError("unique_keys must be a list of column groups.")
        for group in groups:
            if not isinstance(group, (list, tuple)):
                raise TypeError("unique_keys must contain lists of column names.")
            if not group or any(not isinstance(column, str) for column in group):
                raise ValueError("Each unique_keys group must contain column names.")
    for name in _UNSIGNED_LIMITS:
        _check_unsigned(name, options.get(name))
