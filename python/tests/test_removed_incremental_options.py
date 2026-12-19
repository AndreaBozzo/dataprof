"""Options removed with the incremental CSV engine fail loudly (#1567).

A caller passing a removed option or value must get an error that names the
removal and says what to use, never a silent full profile.
"""

from __future__ import annotations

import subprocess
import sys

import pytest
from conftest import CSV_FILE

try:
    import dataprof
except ImportError:
    pytest.skip(
        "dataprof native extension not built. Run: maturin develop",
        allow_module_level=True,
    )


@pytest.mark.parametrize("name", ["engine", "chunk_size", "sampling"])
@pytest.mark.parametrize("value", [None, "auto", "columnar", "incremental", 1024, "random"])
@pytest.mark.parametrize("entry", ["profile", "profile_file", "config"])
def test_a_removed_keyword_raises_whatever_its_value(name, value, entry):
    message = rf"^{name}= was removed in 0\.16: .*Drop the argument\.$"
    with pytest.raises(ValueError, match=message) as caught:
        if entry == "config":
            dataprof._dataprof.ProfilerConfig(**{name: value})
        else:
            getattr(dataprof, entry)(CSV_FILE, **{name: value})
    assert "max_rows" in str(caught.value) or name == "engine"


@pytest.mark.parametrize(
    ("method", "argument"),
    [("engine", "columnar"), ("chunk_size", 1024), ("sampling", "random")],
)
def test_a_removed_builder_method_raises(method, argument):
    with pytest.raises(ValueError, match=rf"^{method}= was removed in 0\.16"):
        getattr(dataprof.Profiler(), method)(argument)


def test_the_sampling_strategy_class_is_gone_and_says_so():
    assert not hasattr(dataprof, "SamplingStrategy")
    with pytest.raises(AttributeError, match=r"SamplingStrategy was removed in 0\.16.*max_rows"):
        getattr(dataprof, "SamplingStrategy")  # noqa: B009


@pytest.mark.parametrize(
    "build",
    [
        lambda: dataprof.StopCondition.schema_stable(10),
        lambda: dataprof.StopCondition.confidence_threshold(0.9),
        lambda: dataprof.StopCondition.memory_pressure(0.5),
        lambda: dataprof.StopCondition.schema_inference(),
        lambda: dataprof.StopCondition.quality_sample(),
    ],
    ids=[
        "schema_stable",
        "confidence_threshold",
        "memory_pressure",
        "schema_inference",
        "quality_sample",
    ],
)
def test_a_removed_stop_condition_raises_and_names_the_replacement(build):
    with pytest.raises(ValueError, match=r"was removed in 0\.16.*max_rows") as caught:
        build()
    assert "StopCondition.max_bytes" in str(caught.value)


@pytest.mark.parametrize("shorthand", ["schema_stable", "schema_inference", "quality_sample"])
def test_a_removed_stop_when_shorthand_raises_and_names_the_replacement(shorthand):
    with pytest.raises(ValueError, match=rf"stop_when\('{shorthand}'\) was removed in 0\.16"):
        dataprof.Profiler().stop_when(shorthand)


def test_the_surviving_stop_conditions_still_compose():
    condition = dataprof.StopCondition.max_rows(2) | dataprof.StopCondition.max_bytes(10_000)
    assert dataprof.profile(CSV_FILE, stop_condition=condition).rows <= 2


@pytest.mark.parametrize("value", ["auto", "columnar", "incremental", "streaming"])
def test_the_check_cli_refuses_the_removed_engine_flag(value):
    result = subprocess.run(
        [sys.executable, "-m", "dataprof.check", str(CSV_FILE), "--engine", value],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 3
    assert "--engine was removed in 0.16" in result.stderr


def test_the_engine_is_still_recorded_on_the_report():
    report = dataprof.profile(CSV_FILE)
    assert report.engine == "columnar"
    assert report.to_dict()["execution"]["engine"] == "columnar"


# Public names of dataprof 0.15.1 that 0.16 removed (#511, #1567).
REMOVED_NAMES = [
    "ProfilerConfig",
    "RecordBatch",
    "RowCountEstimate",
    "SamplingStrategy",
    "SchemaResult",
    "StructureColumnSummary",
    "StructureReport",
    "analyze_database_async",
    "analyze_structure",
    "asyncio",
    "column_to_dict",
    "count_table_rows_async",
    "get_table_schema_async",
    "infer_schema",
    "list_patterns",
    "quick_row_count",
    "test_connection_async",
]


@pytest.mark.parametrize("name", REMOVED_NAMES)
def test_removed_name_says_what_to_use_instead(name: str) -> None:
    with pytest.raises(AttributeError, match=rf"dataprof\.{name} was removed in 0\.16: \w"):
        getattr(dataprof, name)


def test_an_unknown_name_keeps_the_plain_error() -> None:
    with pytest.raises(AttributeError, match=r"has no attribute 'no_such_name'"):
        getattr(dataprof, "no_such_name")
