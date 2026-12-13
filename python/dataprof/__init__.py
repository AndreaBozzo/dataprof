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


def __getattr__(name: str) -> object:
    # `dp.SamplingStrategy` was removed with the incremental CSV engine; say so
    # instead of the bare "no attribute" a caller would read as a typo.
    if name == "SamplingStrategy":
        raise AttributeError(
            "dataprof.SamplingStrategy was removed in 0.16: every strategy read the "
            "whole file before sampling it. Use max_rows to profile a prefix."
        )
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
