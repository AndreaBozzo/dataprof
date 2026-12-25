"""Wrap a Rust-decoded flat summary in the shared accessor protocol."""

from __future__ import annotations

from typing import Any

from ._accessors import ColumnProfile, _MappingAccessor, _ReportView
from ._columns import column_to_dict
from ._dataprof import FlatSummary as _FlatSummary


def _column_accessor(values: dict[str, Any]) -> _MappingAccessor:
    patterns = values.get("patterns")
    if patterns is not None:
        values["patterns"] = [_MappingAccessor(pattern) for pattern in patterns]
    return _MappingAccessor(values)


def _normalize_flat_groups(groups: dict[str, Any]) -> dict[str, Any]:
    """Convert FlatSummary group column accessors into the serialized dict shape."""
    if groups.get("state") != "complete":
        return groups
    normalized = dict(groups)
    items: list[dict[str, Any]] = []
    for item in groups.get("items") or []:
        items.append(
            {
                "key": list(item["key"]),
                "rows": item["rows"],
                "column_profiles": [
                    column_to_dict(ColumnProfile(_column_accessor(col)))
                    for col in item["column_profiles"]
                ],
            }
        )
    normalized["items"] = items
    return normalized


def _view_from_flat_summary(summary: _FlatSummary) -> _ReportView:
    """Expose a decoded :class:`FlatSummary` through :class:`_ReportView`."""
    values = summary.to_accessor_dict()
    quality = values.get("quality")
    if quality is not None:
        values["quality"] = _MappingAccessor(quality)
    values["column_profiles"] = [_column_accessor(column) for column in values["column_profiles"]]
    groups = values.get("groups")
    if isinstance(groups, dict):
        values["groups"] = _normalize_flat_groups(groups)
    return _ReportView(_MappingAccessor(values), summary)
