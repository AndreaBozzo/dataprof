"""dataprof - local data profiling and quality assessment."""

from __future__ import annotations as _annotations

from ._accessors import ColumnProfile as ColumnProfile, DataQualityMetrics as DataQualityMetrics
from ._api import (
    profile as profile,
    profile_file as profile_file,
)
from ._capabilities import Capabilities as Capabilities, capabilities as capabilities
from ._dataprof import (
    NullValues as NullValues,
    ProgressEvent as ProgressEvent,
    StopCondition as StopCondition,
    __version__ as __version__,
)
from ._findings import (
    Finding as Finding,
    FindingsResult as FindingsResult,
)
from ._gate import (
    QualityCheck as QualityCheck,
    QualityGateResult as QualityGateResult,
    combine_verdicts as combine_verdicts,
)
from ._profiler import Profiler as Profiler
from ._report import ProfileReport as ProfileReport
from ._report_schema import (
    GATE_RESULT_SCHEMA_VERSION as GATE_RESULT_SCHEMA_VERSION,
    REPORT_SCHEMA_VERSION as REPORT_SCHEMA_VERSION,
)

_SCHEMA_ONLY = 'profile the source with dp.profile(source, metrics=["schema"])'
_DATABASE = (
    "dataprof has no database connectors: run the query with an Arrow driver "
    "(ADBC, DuckDB, ConnectorX) and pass the result to dp.profile()"
)

# Public names removed in 0.16, and what to use instead, so an upgrading caller
# reads a migration step rather than a bare "no attribute" that looks like a typo.
_REMOVED_IN_0_16 = {
    "SamplingStrategy": (
        "every strategy read the whole file before sampling it. Use max_rows to profile a prefix"
    ),
    "ProfilerConfig": "pass the options to dp.profile() as keywords, or use dp.Profiler",
    "RecordBatch": "use report.to_arrow() for an Arrow export of the report",
    "column_to_dict": "use report.to_dict()['columns']",
    "asyncio": "run dp.profile in a thread: await asyncio.to_thread(dp.profile, source)",
    "interop": (
        "profile frames, Arrow data and files with dp.profile(), and export a report with "
        "report.to_arrow(), to_dataframe() or to_polars()"
    ),
    "infer_schema": _SCHEMA_ONLY,
    "quick_row_count": _SCHEMA_ONLY + " and read report.rows",
    "analyze_structure": _SCHEMA_ONLY,
    "list_patterns": "patterns are reported per column by dp.profile()",
    "SchemaResult": _SCHEMA_ONLY,
    "RowCountEstimate": _SCHEMA_ONLY + " and read report.rows",
    "StructureReport": _SCHEMA_ONLY,
    "StructureColumnSummary": _SCHEMA_ONLY,
    "analyze_database_async": _DATABASE,
    "count_table_rows_async": _DATABASE,
    "get_table_schema_async": _DATABASE,
    "test_connection_async": _DATABASE,
}


def __getattr__(name: str) -> object:
    if name in _REMOVED_IN_0_16:
        raise AttributeError(f"dataprof.{name} was removed in 0.16: {_REMOVED_IN_0_16[name]}.")
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "Capabilities",
    "capabilities",
    "GATE_RESULT_SCHEMA_VERSION",
    "REPORT_SCHEMA_VERSION",
    "profile",
    "profile_file",
    "Profiler",
    "ProfileReport",
    "Finding",
    "FindingsResult",
    "QualityCheck",
    "QualityGateResult",
    "combine_verdicts",
    "NullValues",
    "ColumnProfile",
    "DataQualityMetrics",
    "StopCondition",
    "ProgressEvent",
    "__version__",
]
