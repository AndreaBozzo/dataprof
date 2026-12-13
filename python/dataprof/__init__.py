"""dataprof - local data profiling and quality assessment."""

from __future__ import annotations as _annotations

from . import asyncio as asyncio
from ._accessors import ColumnProfile as ColumnProfile, DataQualityMetrics as DataQualityMetrics
from ._api import (
    profile as profile,
    profile_file as profile_file,
)
from ._capabilities import Capabilities as Capabilities, capabilities as capabilities
from ._database import (
    analyze_database_async as analyze_database_async,
    count_table_rows_async as count_table_rows_async,
    get_table_schema_async as get_table_schema_async,
    test_connection_async as test_connection_async,
)
from ._dataprof import (
    NullValues as NullValues,
    ProgressEvent as ProgressEvent,
    SamplingStrategy as SamplingStrategy,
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

__all__ = [
    "Capabilities",
    "capabilities",
    "GATE_RESULT_SCHEMA_VERSION",
    "REPORT_SCHEMA_VERSION",
    "analyze_database_async",
    "count_table_rows_async",
    "get_table_schema_async",
    "test_connection_async",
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
    "SamplingStrategy",
    "StopCondition",
    "ProgressEvent",
    "asyncio",
    "__version__",
]
