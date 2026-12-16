"""Default null-vocabulary baseline across every route and Python ingestion presence (#846).

Pins the per-route ``null_count`` table under the default ``common_markers``
vocabulary, so the later #846 changes have a fixed reference, and verifies
that Python input adapters keep ``None`` and ``float('nan')`` distinct from
explicit empty strings ``""``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

try:
    import dataprof as dp
    from dataprof import _inputs
except ImportError:
    pytest.skip(
        "dataprof native extension not built. Run: maturin develop",
        allow_module_level=True,
    )

# The route helper imports dataprof itself, so it comes after the skip guard.
from _profile_routes import NAME, _routes

VALUES: list[Any] = ["NA", "ND", "-", "", None, "-200"]
EXPECTED_TOTAL_NULLS = 3
EXPECTED_EFFECTS = [1, 0, 0, 1, 1, 0]


def test_default_null_vocabulary_baseline_on_every_route(tmp_path: Path) -> None:
    """Every route in ``_profile_routes`` matches the default baseline table."""
    routes = _routes(tmp_path)
    assert len(routes) >= 8, list(routes)

    for label, run in routes.items():
        report = run(label, VALUES.copy())
        col = report.column_profiles[NAME]
        assert report.rows == col.total_count == len(VALUES), label
        assert report.metric_semantics is not None, label
        assert report.metric_semantics["null_tokens"] == "common_markers", label
        assert col.null_count == EXPECTED_TOTAL_NULLS, label

        effects = []
        for idx in range(len(VALUES)):
            control = VALUES.copy()
            control[idx] = "ok"
            control_report = run(f"{label}_{idx}", control)
            effects.append(col.null_count - control_report.column_profiles[NAME].null_count)

        assert effects == EXPECTED_EFFECTS, f"{label}: got {effects}"


def test_python_input_adapters_preserve_typed_nulls_apart_from_empty_strings() -> None:
    """Dict, list-of-dicts, and CSV bytes keep None/NaN distinct from ``""``."""
    dict_cols = _inputs._columns_from_dict({"v": [None, float("nan"), "", " ", "NA", "null", "ok"]})
    assert dict_cols[0][1] == [None, None, "", " ", "NA", "null", "ok"]

    row_cols, row_count = _inputs._columns_from_records(
        [
            {"v": None},
            {"v": float("nan")},
            {"v": ""},
            {"v": "null"},
            {},
            {"v": "ok"},
        ]
    )
    assert row_count == 6
    assert row_cols[0][1] == [None, None, "", "null", None, "ok"]

    csv_payload = b"a,b\n1,\n2,ok\n"
    # A blank CSV field is missing whatever the vocabulary, as in a file.
    assert dp.profile(csv_payload, format="csv", null_values=[])["b"].null_count == 1
    report = dp.profile(csv_payload, format="csv")
    assert report["b"].total_count == 2
    assert report["b"].null_count == 1
