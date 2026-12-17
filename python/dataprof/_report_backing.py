"""Wrap a Rust-decoded flat summary in the shared accessor protocol."""

from __future__ import annotations

from typing import Any

from ._accessors import _MappingAccessor, _ReportView
from ._dataprof import FlatSummary as _FlatSummary


def _column_accessor(values: dict[str, Any]) -> _MappingAccessor:
    patterns = values.get("patterns")
    if patterns is not None:
        values["patterns"] = [_MappingAccessor(pattern) for pattern in patterns]
    return _MappingAccessor(values)


def _view_from_flat_summary(summary: _FlatSummary) -> _ReportView:
    """Expose a decoded :class:`FlatSummary` through :class:`_ReportView`."""
    values = summary.to_accessor_dict()
    quality = values.get("quality")
    if quality is not None:
        values["quality"] = _MappingAccessor(quality)
    values["column_profiles"] = [_column_accessor(column) for column in values["column_profiles"]]
    return _ReportView(_MappingAccessor(values), summary)
