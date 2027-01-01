"""Strip provenance before comparing serialized columns across routes."""

from __future__ import annotations

from typing import Any


def without_native_type(columns: Any) -> Any:
    """Serialized columns without each column's declared type.

    ``native_type`` records what the source declared (#906): an Arrow type for
    Arrow, polars and Parquet, the dtype for pandas, none for text inputs. Two
    routes over the same data declare different types by definition, so the
    field is provenance and stays outside the serialized-value parity
    comparison. ``has_native_dates`` says the same of single values. Takes a
    list of column mappings, or a mapping of them by name.
    """
    if isinstance(columns, dict):
        return {name: _strip(column) for name, column in columns.items()}
    return [_strip(column) for column in columns]


def _strip(column: dict[str, Any]) -> dict[str, Any]:
    return {
        key: value
        for key, value in column.items()
        if key not in ("native_type", "has_native_dates")
    }


def as_sampled(report: Any, ratio: float = 0.2) -> Any:
    """A report that records a sampled read, as a Parquet capped read does.

    CSV can no longer produce a sampled report, since sampling went with the
    incremental engine in 0.16. The gates and comparisons read only the recorded
    fact, so tests of them set it on a whole-file report.
    """
    import json

    import dataprof

    document = json.loads(report.to_json())
    document["execution"]["sampling_applied"] = True
    document["execution"]["sampling_ratio"] = ratio
    return dataprof.ProfileReport.from_json(json.dumps(document))
