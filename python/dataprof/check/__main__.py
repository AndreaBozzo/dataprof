"""Argument and exit-code adapter over the batch quality-gate API."""

from __future__ import annotations

import argparse
import csv
import errno
import json
import math
import os
import re
import shutil
import stat
import sys
import tempfile
import uuid
from argparse import ArgumentParser
from collections.abc import Sequence
from fractions import Fraction
from pathlib import Path
from typing import Any, NamedTuple, NoReturn

import dataprof
from dataprof import profile_file
from dataprof._api import _UniqueCountLimits
from dataprof._dataprof import (
    ProfilerConfig as _ProfilerConfig,
    QualityPolicy as _QualityPolicy,
    policy_file_keywords as _policy_file_keywords,
)
from dataprof._gate import (
    _open_check_lines,
    _Policy,
    _PolicyFieldError,
    _starter_policy_with_omissions,
    _summary_lines,
)
from dataprof._paths import _url_hint, _url_scheme

_EXIT_CODES = {"pass": 0, "fail": 1, "inconclusive": 2}
_ERROR_EXIT_CODE = 3
# Automatic exact distinct-value limit for each single column named in
# unique_columns (#1673). An explicit --unique-count-exact-limit always wins.
_AUTO_UNIQUE_COUNT_EXACT_LIMIT = 10_000_000
# The extensions detect_format() in dataprof-core maps to a format; keep the
# two lists in step. Files with any other extension (or none) are reported as
# skipped unless --format is supplied explicitly.
_INFERRED_EXTENSIONS = frozenset({".csv", ".tsv", ".txt", ".json", ".jsonl", ".ndjson", ".parquet"})
# Why a directory entry was not checked: the JSON reason and its stderr text.
_SKIP_REASONS = {
    "format_not_inferred": "format could not be inferred",
    "not_a_regular_file": "not a regular file",
}
# The names --promote DIR stages under, so an interrupted run's leftovers are not
# taken for baselines. They do not grow with the name of the source, which may
# already be close to the longest name the file system takes.
_STAGED_NAME = re.compile(r"\.dataprof-staged-[0-9a-f]{12}\.json")
_POLICY_DEFAULTS: dict[str, Any] = {
    "min_rows": None,
    "min_quality_score": None,
    "min_dimension_scores": None,
    "max_null_percentage": None,
    "max_null_count": None,
    "max_invalid_percentage": None,
    "max_invalid_count": None,
    "max_duplicate_rows": None,
    "unique_columns": None,
    "max_date_age": None,
    "max_date_gap": None,
    "min_value": None,
    "max_value": None,
    "column_types": None,
    "allowed_values": None,
    "require_metrics": None,
    "require_columns": None,
    "exact_columns": None,
    "scope": "full_source",
    "max_quality_score_drop": None,
    "max_dimension_score_drops": None,
    "max_null_percentage_increase": None,
    "max_null_count_increase": None,
    "forbid_value_changes": None,
    "forbid_new_values": None,
    "forbid_date_format_changes": None,
    "forbid_date_regression": None,
    "max_date_lag_increase": None,
    "max_unchanged_days": None,
    "max_distinct_drop": None,
    "max_mean_change": None,
    "max_row_count_drop": None,
    "max_row_count_growth": None,
    "forbid_removed_columns": False,
    "forbid_added_columns": False,
    "forbid_findings": None,
    "groups": None,
    "timeliness_clock": "fixed",
    "allow_missing_baseline": False,
    "promote": None,
}
_NON_RULE_POLICY_KEYS = frozenset(
    {"scope", "timeliness_clock", "allow_missing_baseline", "promote"}
)


def _has_explicit_policy(args: argparse.Namespace) -> bool:
    """Return True when the caller supplied --policy or any explicit rule flag."""
    if args.policy is not None or args.unique_key is not None:
        return True
    return any(
        getattr(args, key) is not None
        for key in _POLICY_DEFAULTS
        if key not in _NON_RULE_POLICY_KEYS
    )


def _write_policy_file(path: Path, policy: dict[str, Any]) -> None:
    """Atomically write a derived policy dict as UTF-8 JSON."""
    payload = json.dumps(policy, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".dataprof-policy-", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(payload)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _named_percentage(text: str) -> tuple[str, float]:
    name, separator, value = text.rpartition("=")
    if not separator or not name:
        raise argparse.ArgumentTypeError("expected NAME=PERCENT")
    try:
        return name, float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected NAME=PERCENT") from exc


def _named_days(text: str) -> tuple[str, int]:
    name, separator, value = text.rpartition("=")
    if not separator or not name:
        raise argparse.ArgumentTypeError("expected COLUMN=DAYS")
    try:
        return name, int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected COLUMN=DAYS") from exc


def _temporal_pair_fields(text: str) -> list[str]:
    try:
        return next(csv.reader([text], strict=True))
    except csv.Error as exc:
        raise argparse.ArgumentTypeError("expected START,END with CSV quoting") from exc


def _named_count(text: str) -> tuple[str, int]:
    name, separator, value = text.rpartition("=")
    if not separator or not name:
        raise argparse.ArgumentTypeError("expected NAME=COUNT")
    try:
        return name, int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected NAME=COUNT") from exc


def _named_number(text: str) -> tuple[str, float]:
    name, separator, value = text.rpartition("=")
    if not separator or not name:
        raise argparse.ArgumentTypeError("expected COLUMN=VALUE")
    try:
        number = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected COLUMN=VALUE") from exc
    # A non-finite bound is refused by the policy with its own message.
    if math.isfinite(number):
        try:
            _QualityPolicy({"min_value": {"value": Fraction(value.strip())}})
        except _PolicyFieldError as exc:
            raise argparse.ArgumentTypeError(
                f"{value} is compared as its shortest decimal form {number!r}; "
                + str(exc).rpartition("; ")[2]
            ) from exc
    return name, number


def _named_type(text: str) -> tuple[str, str]:
    name, separator, data_type = text.rpartition("=")
    if not separator or not name:
        raise argparse.ArgumentTypeError("expected COLUMN=TYPE")
    return name, data_type


def _named_allowed_values(text: str) -> tuple[str, list[str]]:
    name, separator, raw = text.partition("=")
    if not separator or not name:
        raise argparse.ArgumentTypeError("expected COLUMN=V1,V2,...")
    if raw == "":
        return name, []
    try:
        values = next(csv.reader([raw], strict=True))
    except csv.Error as exc:
        raise argparse.ArgumentTypeError("expected COLUMN=V1,V2,... with CSV quoting") from exc
    return name, values


def _value_counts_limit(value: str) -> tuple[str, int]:
    name, separator, limit_text = value.rpartition("=")
    if not separator or not name:
        raise argparse.ArgumentTypeError("expected COLUMN=LIMIT")
    limit = _positive_int(limit_text)
    if limit > 1_024:
        raise argparse.ArgumentTypeError("value_counts limit must be between 1 and 1024")
    return name, limit


def _group_limit(value: str) -> int:
    limit = _positive_int(value)
    if limit > 1_024:
        raise argparse.ArgumentTypeError("group limit must be between 1 and 1024")
    return limit


# The names profile_file() accepts for --format/--metric, mirroring
# the case-insensitive parsing (and aliases) on the Rust side. argparse
# choices= would reject the documented aliases ("streaming", "arrow", "ndjson")
# and case variants the API accepts, so validate explicitly: bogus names still
# fail here as argument errors instead of surfacing later as input errors.
_FORMATS = ("csv", "json", "jsonl", "ndjson", "parquet")
_METRIC_PACKS = ("schema", "statistics", "patterns", "quality")


def _removed_engine(value: str) -> str:
    raise argparse.ArgumentTypeError(
        "--engine was removed in 0.16: the columnar engine reads every CSV file, "
        "so there is nothing to choose. Drop the flag."
    )


def _format_name(value: str) -> str:
    if value.lower() not in _FORMATS:
        raise argparse.ArgumentTypeError(
            f"invalid format: {value!r} (choose from {', '.join(_FORMATS)})"
        )
    return value


def _metric_pack(value: str) -> str:
    if value.lower() not in _METRIC_PACKS:
        raise argparse.ArgumentTypeError(
            f"invalid metric pack: {value!r} (choose from {', '.join(_METRIC_PACKS)})"
        )
    return value


def _non_negative_int(value: str) -> int:
    try:
        result = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid non-negative integer: {value!r}") from None
    if result < 0:
        raise argparse.ArgumentTypeError(f"invalid non-negative integer: {value!r}")
    return result


def _positive_int(value: str) -> int:
    try:
        result = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid positive integer: {value!r}") from None
    if result < 1:
        raise argparse.ArgumentTypeError(f"invalid positive integer: {value!r}")
    return result


def _column_exact_limit(value: str) -> tuple[str, int]:
    name, separator, limit = value.rpartition("=")
    if not separator:
        raise argparse.ArgumentTypeError("expected COLUMN=LIMIT")
    return name, _positive_int(limit)


def _key_group(value: str) -> list[str]:
    columns = value.split(",")
    if not all(columns) or len(set(columns)) != len(columns):
        raise argparse.ArgumentTypeError(
            "expected a comma-separated group of distinct column names"
        )
    return columns


def _json_requested(parser: ArgumentParser, argv: Sequence[str]) -> bool:
    """Detect --json (or an unambiguous abbreviation) using argparse's own rules.

    argparse accepts unambiguous long-option abbreviations (``allow_abbrev``),
    so ``--js`` selects ``--json``. Mirror that here so usage errors honor the
    JSON error contract no matter how the flag was spelled.
    """
    for arg in argv:
        if arg == "--":
            break
        if not arg.startswith("--"):
            continue
        name = arg.split("=", 1)[0]
        # _option_string_actions is private argparse API; the abbreviated---json
        # test pins this behavior so an upstream rename fails loudly, not silently.
        matches = [opt for opt in parser._option_string_actions if opt.startswith(name)]
        if matches == ["--json"]:
            return True
    return False


class _CheckArgumentParser(ArgumentParser):
    """An ArgumentParser whose usage errors exit 3, not argparse's default 2.

    With --json, a usage error writes ``{"error": {"kind": "argument", ...}}``
    to stdout instead of printing usage to stderr, so machine consumers never
    need to parse stderr.
    """

    def __init__(self, *args: Any, argv: Sequence[str] | None = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._argv = list(sys.argv[1:] if argv is None else argv)

    def error(self, message: str) -> NoReturn:
        if _json_requested(self, self._argv):
            print(json.dumps({"error": {"kind": "argument", "message": message}}))
        else:
            # The usage with every option runs to about 50 lines, which pushes the
            # error itself out of view.
            sys.stderr.write(
                f"usage: {self.prog} [options] SOURCE [SOURCE ...]\n"
                f"{self.prog}: error: {message}\nRun '{self.prog} --help' for the options.\n"
            )
        raise SystemExit(_ERROR_EXIT_CODE)


# The errors Path.exists() treats as "not there" on Python 3.11 to 3.13.
_ABSENT_ERRNOS = frozenset({errno.ENOENT, errno.ENOTDIR, errno.EBADF, errno.ELOOP})


def _stat_if_present(path: Path) -> os.stat_result | None:
    """Stat ``path``, or return None where ``Path.exists()`` would be False.

    Any other OSError, such as EACCES, is raised for the caller to report
    against this path.
    """
    try:
        return path.stat()
    except OSError as exc:
        if exc.errno in _ABSENT_ERRNOS:
            return None
        raise


def _report_error(kind: str, message: str, *, path: Path | None, json_output: bool) -> int:
    """Report an input, policy, argument, or output error; always returns exit code 3."""
    if json_output:
        error: dict[str, Any] = {"kind": kind, "message": message}
        if path is not None:
            error["path"] = str(path)
        print(json.dumps({"error": error}))
    else:
        print(f"dataprof.check: error: {message}", file=sys.stderr)
    return _ERROR_EXIT_CODE


def _version() -> str:
    """The version, with the commit where the build recorded one: a development
    build carries the version of the release it follows."""
    build = dataprof.capabilities()
    if build.commit is None:
        return f"dataprof {dataprof.__version__}"
    dirty = ", dirty" if build.dirty else ""
    return f"dataprof {dataprof.__version__} ({build.commit[:12]}{dirty})"


def _parser(argv: list[str] | None = None) -> _CheckArgumentParser:
    parser = _CheckArgumentParser(
        prog="python -m dataprof.check",
        argv=argv,
        description="Profile one or more local files and evaluate a quality policy.",
        epilog=(
            "Exit codes: 0 = pass (every source passed; also --help and --version); "
            "1 = a proven policy violation (at least one source failed); "
            "2 = inconclusive (nothing failed, and at least one threshold could not be evaluated); "
            "3 = an argument, policy, source, or baseline could not be read or used, "
            "or the report could not be written (including any unreadable source or empty "
            "directory in a multi-source run). "
            "A proven violation takes precedence over unevaluated checks. "
            "In a multi-source run, unreadable sources are reported without stopping the "
            "remaining sources, and files whose format cannot be inferred from the "
            "extension (in a directory or among several sources) are reported as skipped. "
            "Rules about change need --baseline. With --allow-missing-baseline, they are "
            "not applicable to a source whose baseline is absent. For several sources or a "
            "directory, --baseline and --promote name a directory that holds one report per "
            "source: the source's path relative to the directory argument, or its file name, "
            "plus .json. --promote then saves every report, only when every source passed. A "
            "baseline whose source is not in the run makes a passing run inconclusive."
        ),
    )
    parser.add_argument(
        "sources",
        type=Path,
        nargs="+",
        metavar="SOURCE",
        help="CSV, JSON, JSONL, or Parquet file, or a directory containing them",
    )
    parser.add_argument(
        "--one-dataset",
        action="store_true",
        help="profile one directory of Parquet parts as a single source",
    )
    parser.add_argument(
        "-r",
        "--recursive",
        action="store_true",
        help="recurse into subdirectories of directory arguments",
    )
    parser.add_argument(
        "--policy",
        type=Path,
        metavar="PATH",
        help="path to a UTF-8 JSON policy; flags replace matching keys",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="write the QualityGateResult JSON (or multi-source document) to stdout",
    )
    parser.add_argument(
        "--report",
        type=Path,
        metavar="PATH",
        help=(
            "save the full profile to a .json file, including on fail or inconclusive "
            "(single source file only)"
        ),
    )
    parser.add_argument(
        "--source-version",
        metavar="VERSION",
        help=(
            "the version of the source being checked (a table snapshot, commit or load ID), "
            "recorded verbatim in saved reports and QualityGateResult.source_identity"
        ),
    )
    parser.add_argument(
        "--content-digest",
        action="store_true",
        default=None,
        help=(
            "compute SHA-256 content_sha256 of the local file (already on by default for "
            "CSV/JSON/JSONL; opts Parquet files into a whole-file streaming hash)"
        ),
    )
    parser.add_argument(
        "--version",
        action="version",
        version=_version(),
    )
    parser.add_argument(
        "--min-rows",
        type=int,
        help="minimum number of rows the scan must read",
    )
    parser.add_argument(
        "--min-quality",
        dest="min_quality_score",
        type=float,
        help="minimum overall quality score (0-100)",
    )
    parser.add_argument(
        "--min-dimension",
        dest="min_dimension_scores",
        type=_named_percentage,
        action="append",
        metavar="NAME=PERCENT",
        help="minimum dimension score (0-100); repeat for multiple dimensions",
    )
    parser.add_argument(
        "--max-null",
        dest="max_null_percentage",
        type=_named_percentage,
        action="append",
        metavar="COLUMN=PERCENT",
        help="maximum null percentage (0-100); use *=PERCENT for all columns; repeatable",
    )
    parser.add_argument(
        "--max-null-count",
        dest="max_null_count",
        type=_named_count,
        action="append",
        metavar="COLUMN=COUNT",
        help="maximum null count, decided on the exact count (COLUMN=0 means no nulls); "
        "use *=COUNT for all columns; repeatable",
    )
    parser.add_argument(
        "--max-invalid-percentage",
        dest="max_invalid_percentage",
        type=_named_percentage,
        action="append",
        metavar="COLUMN=PERCENT",
        help="maximum percentage (0-100) of non-null values that did not parse as the "
        "column's type; repeatable",
    )
    parser.add_argument(
        "--max-invalid-count",
        dest="max_invalid_count",
        type=_named_count,
        action="append",
        metavar="COLUMN=COUNT",
        help="maximum count of non-null values that did not parse as the column's type, "
        "decided on the exact count (COLUMN=0 means every value parsed); repeatable",
    )
    parser.add_argument("--max-duplicate-rows", type=int, help="maximum duplicate-row count")
    parser.add_argument(
        "--max-date-age",
        dest="max_date_age",
        type=_named_days,
        action="append",
        metavar="COLUMN=DAYS",
        help="how many days the column's newest date may lie before today; repeatable",
    )
    parser.add_argument(
        "--max-date-gap",
        dest="max_date_gap",
        type=_named_days,
        action="append",
        metavar="COLUMN=DAYS",
        help="the longest gap allowed between the column's consecutive dates "
        "(1 allows no missing day); repeatable",
    )
    parser.add_argument(
        "--min-value",
        dest="min_value",
        type=_named_number,
        action="append",
        metavar="COLUMN=VALUE",
        help="minimum numeric value allowed for a column (inclusive); repeatable",
    )
    parser.add_argument(
        "--max-value",
        dest="max_value",
        type=_named_number,
        action="append",
        metavar="COLUMN=VALUE",
        help="maximum numeric value allowed for a column (inclusive); repeatable",
    )
    parser.add_argument(
        "--column-type",
        dest="column_types",
        type=_named_type,
        action="append",
        metavar="COLUMN=TYPE",
        help="declared inferred type required for a column (string, identifier, integer, "
        "float, date, boolean, nested); repeatable",
    )
    parser.add_argument(
        "--require-metric",
        dest="require_metrics",
        action="append",
        metavar="NAME",
        help="require quality or a dimension to be analyzed; absence fails; repeatable",
    )
    parser.add_argument(
        "--require-column",
        dest="require_columns",
        action="append",
        metavar="NAME",
        help="require a column to be profiled; fails when the source lacks it; repeatable",
    )
    parser.add_argument(
        "--exact-column",
        dest="exact_columns",
        action="append",
        metavar="NAME",
        help="declare the exact set of columns the source must have (order ignored); "
        "fails on missing or extra columns; repeatable",
    )
    parser.add_argument(
        "--unique-column",
        dest="unique_columns",
        action="append",
        metavar="NAME",
        help="fail when a non-null value of the column occurs more than once; repeatable",
    )
    parser.add_argument(
        "--unique-key",
        action="append",
        metavar="COLUMN[,COLUMN...]",
        type=_key_group,
        help="require uniqueness of this ordered column group (repeatable)",
    )
    parser.add_argument(
        "--forbid-finding",
        dest="forbid_findings",
        action="append",
        metavar="CODE",
        help="fail when findings() reports this code, such as locale_numbers; repeatable",
    )
    parser.add_argument(
        "--scope",
        choices=("full_source", "observed"),
        help="require evidence about the full source (default) or the observed population",
    )
    parser.add_argument(
        "--engine",
        type=_removed_engine,
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--format",
        type=_format_name,
        help="explicit input format; inferred from the path by default",
    )
    parser.add_argument(
        "--encoding",
        metavar="ENCODING",
        help="CSV encoding (utf-8 by default, latin-1 or windows-1252 for legacy files)",
    )
    parser.add_argument(
        "--csv-skip-lines",
        type=_non_negative_int,
        metavar="N",
        help="lines to skip before the CSV header, such as an export's title or timestamp",
    )
    parser.add_argument(
        "--null-value",
        action="append",
        metavar="TOKEN",
        help=(
            "null marker for all sources (repeatable). Use Python for per-column rules. "
            "Use --null-value=-200 for a negative marker or --null-value= for blanks"
        ),
    )
    parser.add_argument(
        "--null-values-mode",
        choices=("add", "replace"),
        help=(
            "add to common markers (default) or replace them. Replace without "
            "--null-value counts only typed missing values"
        ),
    )
    parser.add_argument(
        "--max-rows",
        type=_non_negative_int,
        help="cap the number of profiled rows",
    )
    parser.add_argument(
        "--duplicate-rows-exact-limit",
        type=_positive_int,
        metavar="ROWS",
        help=(
            "count duplicate rows exactly up to ROWS distinct rows (default: 1000000), so "
            "--max-duplicate-rows can decide on a larger source; costs 10-20 bytes per row"
        ),
    )
    parser.add_argument(
        "--unique-count-exact-limit",
        action="append",
        metavar="COLUMN=LIMIT",
        type=_column_exact_limit,
        help="count distinct values exactly up to LIMIT for COLUMN; repeatable",
    )
    parser.add_argument(
        "--value-counts-limit",
        action="append",
        metavar="COLUMN=LIMIT",
        type=_value_counts_limit,
        help="cap exact value counts at LIMIT (1-1024) for COLUMN; repeatable",
    )
    parser.add_argument(
        "--group-by",
        metavar="COLUMN",
        help="profile each value of COLUMN separately and apply group rules from --policy",
    )
    parser.add_argument(
        "--group-limit",
        type=_group_limit,
        metavar="N",
        help="list up to N groups (1-1024, default 64). If there are more, list none.",
    )
    # A policy file states these rules; no flag does.
    parser.set_defaults(groups=None)
    parser.add_argument(
        "--allowed-values",
        dest="allowed_values",
        action="append",
        metavar="COLUMN=V1,V2,...",
        type=_named_allowed_values,
        help="require every non-null value of COLUMN to be in this CSV-quoted list; repeatable",
    )
    parser.add_argument(
        "--unique-keys-exact-limit",
        type=_positive_int,
        metavar="LIMIT",
        help="track up to LIMIT distinct keys per group (default: 1000000)",
    )
    parser.add_argument(
        "--threads",
        type=_positive_int,
        metavar="COUNT",
        help="use at most COUNT threads per scan (default: available processors, up to 8)",
    )
    parser.add_argument(
        "--metric",
        dest="metrics",
        action="append",
        metavar="PACK",
        type=_metric_pack,
        help="select a profiling metric pack; repeatable; default: all packs",
    )
    parser.add_argument(
        "--reference-date",
        metavar="YYYY-MM-DD",
        help="calendar date for timeliness and --max-date-age (default: today's UTC date)",
    )
    parser.add_argument(
        "--identifier-column",
        dest="identifier_columns",
        action="append",
        metavar="COLUMN",
        help="treat a column as an identifier (repeatable)",
    )
    parser.add_argument(
        "--row-ignore-column",
        dest="row_ignore_columns",
        action="append",
        metavar="COLUMN",
        help=(
            "leave a column out of whole-row measures "
            "(duplicate rows and --max-unchanged-days) (repeatable)"
        ),
    )
    parser.add_argument(
        "--temporal-column",
        dest="temporal_columns",
        action="append",
        metavar="COLUMN",
        help="include a column's dates in staleness checks (repeatable)",
    )
    parser.add_argument(
        "--positive-column",
        dest="positive_columns",
        action="append",
        metavar="COLUMN",
        help="expect a column's numeric values to be non-negative (repeatable)",
    )
    parser.add_argument(
        "--temporal-pair",
        dest="temporal_pairs",
        action="append",
        type=_temporal_pair_fields,
        metavar="START,END",
        help="compare dates in a start/end pair (repeatable). Use CSV quotes for names "
        "with commas, e.g. '\"start,date\",end'",
    )
    parser.add_argument(
        "--baseline",
        type=Path,
        metavar="PATH",
        help=(
            "a .json report an earlier run saved to measure change from, or a directory "
            "of them, one per source"
        ),
    )
    parser.add_argument(
        "--allow-missing-baseline",
        action="store_const",
        const=True,
        help="allow an absent baseline; only absolute rules decide the verdict of that source",
    )
    parser.add_argument(
        "--promote",
        type=Path,
        metavar="PATH",
        help=(
            "save the profile to a .json path only on pass, or one per source to a directory "
            "only when every source passes; refused when it could not serve as a baseline"
        ),
    )
    parser.add_argument(
        "--write-policy",
        type=Path,
        metavar="PATH",
        help=(
            "write the starter policy derived from --baseline to a .json file "
            "(single source file with --baseline and no explicit rules)"
        ),
    )
    parser.add_argument(
        "--max-quality-drop",
        dest="max_quality_score_drop",
        type=float,
        metavar="POINTS",
        help="how far the overall quality score may fall below the baseline's (0-100)",
    )
    parser.add_argument(
        "--max-dimension-drop",
        dest="max_dimension_score_drops",
        type=_named_percentage,
        action="append",
        metavar="NAME=POINTS",
        help="how far a dimension score may fall below the baseline's (0-100); repeatable",
    )
    parser.add_argument(
        "--max-row-drop",
        dest="max_row_count_drop",
        type=float,
        metavar="PERCENT",
        help="how far the row count may fall, in percent of the baseline's (0-100)",
    )
    parser.add_argument(
        "--max-row-growth",
        dest="max_row_count_growth",
        type=float,
        metavar="PERCENT",
        help="how far the row count may grow, in percent of the baseline's (0 or more)",
    )
    parser.add_argument(
        "--max-null-increase",
        dest="max_null_percentage_increase",
        type=_named_percentage,
        action="append",
        metavar="COLUMN=POINTS",
        help=(
            "how far a column's null percentage may rise above the baseline's (0-100); "
            "use *=POINTS for every column both reports profiled; repeatable"
        ),
    )
    parser.add_argument(
        "--max-null-count-increase",
        dest="max_null_count_increase",
        type=_named_count,
        action="append",
        metavar="COLUMN=N",
        help=(
            "how many nulls a column may gain over the baseline's, decided on the exact counts; "
            "use *=N for every column both reports profiled; repeatable"
        ),
    )
    parser.add_argument(
        "--max-distinct-drop",
        dest="max_distinct_drop",
        type=_named_percentage,
        action="append",
        metavar="COLUMN=PERCENT",
        help=(
            "how far a column's distinct count may fall, in percent of the baseline's (0-100), "
            "failing only when its distinct share of non-null values fell as far; "
            "use *=PERCENT for every column both reports profiled; repeatable"
        ),
    )
    parser.add_argument(
        "--max-mean-change",
        dest="max_mean_change",
        type=_named_percentage,
        action="append",
        metavar="COLUMN=PERCENT",
        help=(
            "how far a numeric column's mean may move, up or down, in percent of the baseline's "
            "(0 or more); names its columns, there is no * form; repeatable"
        ),
    )
    parser.add_argument(
        "--forbid-value-change",
        dest="forbid_value_changes",
        action="append",
        metavar="COLUMN",
        help="require a column's canonical values to match the baseline; repeatable",
    )
    parser.add_argument(
        "--forbid-new-values",
        dest="forbid_new_values",
        action="append",
        metavar="COLUMN",
        help="fail when a column holds a non-null value absent from the baseline; repeatable",
    )
    parser.add_argument(
        "--forbid-date-format-change",
        dest="forbid_date_format_changes",
        action="append",
        metavar="COLUMN",
        help="fail on any date format absent from the baseline; slash dates may take "
        "either order while the baseline proves none (repeatable, 0.17+)",
    )
    parser.add_argument(
        "--forbid-date-regression",
        dest="forbid_date_regression",
        action="append",
        metavar="COLUMN",
        help="fail when a date column's newest date moves earlier than the baseline's; repeatable",
    )
    parser.add_argument(
        "--max-date-lag-increase",
        dest="max_date_lag_increase",
        type=_named_days,
        action="append",
        metavar="COLUMN=DAYS",
        help="how many days a date column's lag behind the reference date may exceed the "
        "baseline's carried lag; repeatable",
    )
    parser.add_argument(
        "--max-unchanged-days",
        dest="max_unchanged_days",
        type=int,
        metavar="DAYS",
        help="how many days the whole content may stay the same, counted from when the "
        "promoted baselines first saw it",
    )
    parser.add_argument(
        "--forbid-removed-columns",
        action="store_const",
        const=True,
        help="fail when a column the baseline profiled is gone",
    )
    parser.add_argument(
        "--forbid-added-columns",
        action="store_const",
        const=True,
        help="fail when a column the baseline did not profile appears (a closed schema)",
    )
    parser.add_argument(
        "--timeliness-clock",
        choices=("fixed", "rolling"),
        help=(
            "how the timeliness reference dates may differ from the baseline's: fixed "
            "(default) needs the same date, rolling lets each run measure against its own day"
        ),
    )
    return parser


def _policy(args: argparse.Namespace) -> dict[str, Any]:
    policy = dict(_POLICY_DEFAULTS)
    if args.policy is not None:
        try:
            raw_bytes = args.policy.read_bytes()
        except OSError as exc:
            raise ValueError(f"cannot read policy file {args.policy}: {exc.strerror}") from exc
        # A file name need not be valid Unicode, and here it is only shown.
        shown = str(args.policy).encode("utf-8", "backslashreplace").decode()
        policy.update(_policy_file_keywords(raw_bytes, shown))
    for key in policy:
        value = getattr(args, key)
        if value is not None:
            if key in (
                "min_dimension_scores",
                "max_null_percentage",
                "max_null_count",
                "max_invalid_percentage",
                "max_invalid_count",
                "max_date_age",
                "max_date_gap",
                "min_value",
                "max_value",
                "column_types",
                "allowed_values",
                "max_dimension_score_drops",
                "max_null_percentage_increase",
                "max_null_count_increase",
                "max_date_lag_increase",
                "max_distinct_drop",
                "max_mean_change",
            ):
                if key == "column_types":
                    # Each flag's name is checked before a later flag for the
                    # same column replaces it.
                    for column, type_name in value:
                        _QualityPolicy({key: {column: type_name}})
                value = dict(value)
            policy[key] = value
    if args.unique_key is not None:
        policy["unique_columns"] = [*(args.unique_columns or ()), *args.unique_key]

    # These two steer the run before the policy as a whole is validated.
    promote = policy["promote"]
    _QualityPolicy(
        {
            "allow_missing_baseline": policy["allow_missing_baseline"],
            # A path from `--promote` needs no check, and need not be Unicode.
            "promote": None if isinstance(promote, Path) else promote,
        }
    )
    policy["promote"] = None if promote is None else Path(promote)
    return policy


def _is_directory(path: Path) -> bool:
    """Return True when ``path`` resolves to an existing directory."""
    try:
        st = _stat_if_present(path)
    except OSError:
        return False
    return st is not None and stat.S_ISDIR(st.st_mode)


def _expand_directory(
    directory: Path,
    *,
    recursive: bool,
    explicit_format: str | None,
) -> tuple[list[tuple[Path, str | None]], list[tuple[Path, str]]]:
    """Expand a directory into ``(path, pre_error)`` items and skipped paths.

    Supported files are returned in deterministic sorted order. Files whose
    format cannot be inferred (when ``explicit_format`` is None), and entries
    that are not regular files (a named pipe would block the read), are
    returned in ``skipped`` with a reason rather than dropped silently.
    Symlinked directories are not traversed so directory cycles cannot loop
    infinitely.
    """
    items: list[tuple[Path, str | None]] = []
    skipped: list[tuple[Path, str]] = []

    def _add_file(entry: Path, mode: int) -> None:
        if not stat.S_ISREG(mode):
            skipped.append((entry, "not_a_regular_file"))
        elif explicit_format is not None or entry.suffix.lower() in _INFERRED_EXTENSIONS:
            items.append((entry, None))
        else:
            skipped.append((entry, "format_not_inferred"))

    def _walk(current: Path) -> None:
        try:
            entries = sorted(current.iterdir(), key=lambda p: p.name)
        except OSError as exc:
            detail = exc.strerror or str(exc)
            items.append((current, f"cannot list directory {current}: {detail}"))
            return
        for entry in entries:
            # lstat first: is_symlink() raises PermissionError on Python 3.11
            # for an entry in a directory that can be listed but not searched.
            try:
                entry_st = entry.lstat()
            except OSError as exc:
                detail = exc.strerror or str(exc)
                items.append((entry, f"cannot stat {entry}: {detail}"))
                continue
            if stat.S_ISLNK(entry_st.st_mode):
                try:
                    target_st = entry.stat()
                except OSError:
                    # A broken link: queue it so its read error is reported.
                    if explicit_format is not None or entry.suffix.lower() in _INFERRED_EXTENSIONS:
                        items.append((entry, None))
                    else:
                        skipped.append((entry, "format_not_inferred"))
                    continue
                if stat.S_ISDIR(target_st.st_mode):
                    continue
                _add_file(entry, target_st.st_mode)
                continue
            if stat.S_ISDIR(entry_st.st_mode):
                if recursive:
                    _walk(entry)
                continue
            _add_file(entry, entry_st.st_mode)

    _walk(directory)
    if not items:
        if skipped:
            suffix = f" ({len(skipped)} skipped file(s))"
        else:
            suffix = ""
        items.append((directory, f"no supported files found in directory {directory}{suffix}"))
    return items, skipped


class _Source(NamedTuple):
    """One source of a multi-source run, or a path that could not be expanded."""

    path: Path
    # Where its report sits in a baseline directory, without the .json suffix:
    # relative to the directory argument, so drop/ and drop/* agree.
    name: Path
    pre_error: str | None


def _expand_sources(
    sources: Sequence[Path],
    *,
    recursive: bool,
    explicit_format: str | None,
) -> tuple[list[_Source], list[tuple[Path, str]]]:
    """Expand positional arguments, turning directory arguments into their files."""
    items: list[_Source] = []
    skipped: list[tuple[Path, str]] = []
    for source in sources:
        if _is_directory(source):
            dir_items, dir_skipped = _expand_directory(
                source,
                recursive=recursive,
                explicit_format=explicit_format,
            )
            items.extend(
                _Source(path, path.relative_to(source), error) for path, error in dir_items
            )
            skipped.extend(dir_skipped)
        elif (
            explicit_format is None
            and source.suffix.lower() not in _INFERRED_EXTENSIONS
            and _is_regular_file(source)
        ):
            # The same rule as a directory, so a drop/* glob and drop/ agree.
            # A missing or unreadable path is still queued, to report its error.
            skipped.append((source, "format_not_inferred"))
        else:
            items.append(_Source(source, Path(source.name), None))
    return items, skipped


def _is_regular_file(path: Path) -> bool:
    """Return True when ``path`` resolves to an existing regular file."""
    try:
        st = _stat_if_present(path)
    except OSError:
        return False
    return st is not None and stat.S_ISREG(st.st_mode)


def _policy_error(
    args: argparse.Namespace,
    exc: Exception,
    *,
    several_sources: bool = False,
) -> int:
    message = str(exc)
    if isinstance(exc, _PolicyFieldError) and exc.key == "baseline":
        hint = (
            "pass --baseline DIR, a directory with one report per source"
            if several_sources
            else "pass --baseline PATH"
        )
        message = f"{message}: {hint}"
    # A value error names the file only when the file supplied that key
    # and no flag replaced it. A missing baseline is no file's key.
    from_flag = isinstance(exc, _PolicyFieldError) and (
        exc.key == "baseline"
        or getattr(args, exc.key, None) is not None
        or (exc.key == "unique_columns" and args.unique_key is not None)
        or (
            exc.key == "value_bounds" and (args.min_value is not None or args.max_value is not None)
        )
    )

    if (
        not args.json
        and args.policy is not None
        and isinstance(exc, _PolicyFieldError)
        and not from_flag
    ):
        message = f"policy file {args.policy}: {message}"

    return _report_error(
        "policy", message, path=None if from_flag else args.policy, json_output=args.json
    )


def _validate_policy(
    args: argparse.Namespace,
    policy: dict[str, Any],
    baseline: dataprof.ProfileReport | None,
    *,
    several_sources: bool = False,
) -> _Policy | int:
    try:
        return _Policy(**policy, baseline=None if baseline is None else baseline._delta_input())
    except (OSError, ValueError, RuntimeError) as exc:
        return _policy_error(args, exc, several_sources=several_sources)


def _profile_for_policy(
    source: Path, args: argparse.Namespace, policy: _Policy
) -> dataprof.ProfileReport:
    value_counts = dict(policy.value_counts)
    for column, limit in args.value_counts_limit or ():
        value_counts[column] = limit
    explicit = dict(args.unique_count_exact_limit or ())
    automatic = {
        column: _AUTO_UNIQUE_COUNT_EXACT_LIMIT
        for column in policy.unique_columns
        if column not in explicit
    }
    return profile_file(
        source,
        format=args.format,
        encoding=args.encoding,
        csv_skip_lines=args.csv_skip_lines,
        max_rows=args.max_rows,
        null_values=args.null_values,
        metrics=args.metrics,
        reference_date=args.reference_date,
        identifier_columns=args.identifier_columns,
        temporal_columns=args.temporal_columns,
        positive_columns=args.positive_columns,
        temporal_pairs=args.temporal_pairs,
        duplicate_rows_exact_limit=args.duplicate_rows_exact_limit,
        unique_count_exact_limits=_UniqueCountLimits(explicit, automatic),
        value_counts=value_counts or None,
        value_bounds=policy.value_bounds,
        group_by=args.group_by,
        group_limit=args.group_limit,
        unique_keys=policy.unique_keys or None,
        unique_keys_exact_limit=args.unique_keys_exact_limit,
        row_ignore_columns=args.row_ignore_columns,
        threads=args.threads,
        source_version=args.source_version,
        content_digest=args.content_digest,
    )


def _multi_summary_lines(
    verdict: str,
    outcomes: Sequence[tuple[Path, dataprof.QualityGateResult | None, str | None]],
    skipped: Sequence[tuple[Path, str]],
    *,
    version: str,
    missing: Sequence[tuple[Path, Path]] = (),
    notes: Sequence[str] = (),
) -> list[str]:
    """Format the human-readable stderr summary for a multi-source run."""
    passed = sum(1 for _, res, _ in outcomes if res is not None and res.verdict == "pass")
    failed = sum(1 for _, res, _ in outcomes if res is not None and res.verdict == "fail")
    inconclusive = sum(
        1 for _, res, _ in outcomes if res is not None and res.verdict == "inconclusive"
    )
    errors = sum(1 for _, _, err in outcomes if err is not None)
    lines = [
        f"dataprof {version}: {verdict}: {len(outcomes)} sources "
        f"({passed} passed, {failed} failed, {inconclusive} inconclusive, {errors} errors"
        + (f", {len(missing)} missing)" if missing else ")")
    ]
    lines.extend(f"  {note}" for note in notes)
    for path, result, error_message in outcomes:
        if error_message is not None:
            lines.append(f"  error: {path}: {error_message}")
            continue
        assert result is not None
        lines.append(
            f"  {result.verdict}: {path} "
            f"({len(result.checks)} checks, {len(result.violations)} violations, "
            f"{len(result.unevaluated)} unevaluated)"
        )
        lines.extend(f"    {line}" for line in _open_check_lines(result.checks))
    for path, reason in skipped:
        lines.append(f"  skipped: {path}: {_SKIP_REASONS[reason]}")
    for name, baseline_path in missing:
        lines.append(
            f"  missing: {name.as_posix()}: {baseline_path} is a baseline for a source that is "
            "not in this run; delete or move it if the source is retired"
        )
    return lines


def _validate_output(
    parser: _CheckArgumentParser,
    args: argparse.Namespace,
    flag: str,
    path: Path,
    protected: Sequence[tuple[str, str, Path | None]],
) -> int | None:
    if path.suffix.lower() != ".json":
        parser.error(f"{flag} path must end in .json for a reloadable report: {path}")
    # Older Python versions raise RuntimeError on a symlink loop in resolve().
    try:
        target = path.resolve()
        if args.one_dataset:
            source = args.sources[0]
            source_id = _identity(source)
            # A policy write replaces a final symlink in place, so check the
            # directory entry as well as the resolved target.
            entry_parent = path.parent.resolve()
            parents = (*target.parents, entry_parent, *entry_parent.parents)
            if source_id is not None and any(_identity(parent) == source_id for parent in parents):
                parser.error(f"{flag} must be outside the --one-dataset directory {source}: {path}")
        target_stat = _stat_if_present(target)
    except (OSError, ValueError, RuntimeError) as exc:
        return _report_error(
            "output",
            f"could not resolve {flag.removeprefix('--')} path {path}: {exc}",
            path=path,
            json_output=args.json,
        )
    for label, kind, other in protected:
        if other is None:
            continue
        try:
            overwrites = target == other.resolve()
            if not overwrites and target_stat is not None:
                other_stat = _stat_if_present(other)
                overwrites = other_stat is not None and os.path.samestat(target_stat, other_stat)
        except (OSError, ValueError, RuntimeError) as exc:
            return _report_error(
                kind,
                f"could not resolve {label} path {other}: {exc}",
                path=other,
                json_output=args.json,
            )
        if overwrites:
            parser.error(f"{flag} would overwrite the {label} file: {path}")
    return None


# A path that runs through a regular file is "not found" on Windows and "not a
# directory" elsewhere. Either way there is no baseline at it.
_ABSENT_ERRORS = (FileNotFoundError, NotADirectoryError)


def _read_baseline(path: Path, *, allow_missing: bool) -> dataprof.ProfileReport | None:
    try:
        return dataprof.ProfileReport.load(path)
    except _ABSENT_ERRORS:
        if allow_missing:
            # A dangling link occupies the path, or a directory on the way to
            # it, and must remain an error.
            if not any(
                os.path.lexists(part) and not os.path.exists(part) for part in (path, *path.parents)
            ):
                return None
        raise


def _unusable_as_baseline(report: dataprof.ProfileReport, policy: dict[str, Any]) -> str | None:
    """Why ``report``, which passed ``policy``, cannot serve as its next baseline.

    A first run never reads the baseline side of a change rule, so a report
    without the evidence the rule needs would pass once and leave every later
    run inconclusive.
    """
    # The report passed, so a check it cannot answer against itself is one that
    # needs evidence the report does not hold as a baseline.
    unusable = report.check(**policy, baseline=report).unevaluated
    if not unusable:
        return None
    details = "; ".join(
        f"{check.code}{f' on {check.column}' if check.column else ''}: {check.message}"
        for check in unusable
    )
    hint = (
        f". The read stopped before the end of the source ({report.truncation_reason}): read "
        "it all, or pass --scope observed"
        if policy["scope"] == "full_source" and report.truncation_reason is not None
        else ""
    )
    return f"later runs could not compare with this report ({details}){hint}"


def _names_directory(path: Path) -> bool:
    """Whether a --baseline or --promote path means a directory of reports.

    An absent path does when it has no suffix, so that a mistyped file name is
    not created as a directory.
    """
    try:
        present = _stat_if_present(path)
    except OSError:
        return False
    return path.suffix == "" if present is None else stat.S_ISDIR(present.st_mode)


def _baseline_path(directory: Path, name: Path) -> Path:
    return directory / name.parent / f"{name.name}.json"


def _name_key(name: Path) -> str:
    """Equal for two names that may be one file in a baseline directory."""
    key = os.path.normcase(name)
    # The default macOS file system ignores case, and normcase() does not say so.
    return key.lower() if sys.platform == "darwin" else key


def _validate_baseline_directories(
    parser: _CheckArgumentParser,
    args: argparse.Namespace,
    items: Sequence[_Source],
    baseline_dir: Path | None,
    promote_dir: Path | None,
) -> None:
    """Refuse a layout where one report would stand for two files."""
    directories = [
        (flag, path, path.resolve())
        for flag, path in (("--baseline", baseline_dir), ("--promote", promote_dir))
        if path is not None
    ]
    if not directories:
        return
    for flag, path, resolved in directories:
        for source in args.sources:
            other = source.resolve()
            if other.is_relative_to(resolved) or (
                args.recursive and _is_directory(source) and resolved.is_relative_to(other)
            ):
                parser.error(
                    f"{flag} directory {path} must be separate from the source {source}: "
                    "the saved reports would be read as sources"
                )
    if len(directories) == 2:
        first, second = directories[0][2], directories[1][2]
        if first != second and (first.is_relative_to(second) or second.is_relative_to(first)):
            parser.error("--baseline and --promote must be the same directory or separate ones")

    # Expansion errors have no report names. Keep them in the run's outcomes.
    named_items = [item for item in items if item.pre_error is None]
    names: dict[str, Path] = {}
    for item in named_items:
        previous = names.setdefault(_name_key(item.name), item.path)
        if previous is not item.path:
            if previous == item.path:
                parser.error(f"{item.path} is given more than once")
            parser.error(
                f"{previous} and {item.path} would share the baseline {item.name.as_posix()}.json: "
                "pass their common parent directory with --recursive, or check them separately"
            )
    reports = {_name_key(_baseline_path(Path(), item.name)): item for item in named_items}
    for item in named_items:
        for parent in item.name.parents:
            clash = reports.get(_name_key(parent))
            if clash is not None:
                parser.error(
                    f"the baseline of {clash.path} needs a file named {parent.as_posix()}, and "
                    f"the baseline of {item.path} a directory of that name"
                )

    if promote_dir is None:
        return
    protected: dict[tuple[int, int], Path] = {}
    for other in [item.path for item in items] + ([args.policy] if args.policy else []):
        found = _identity(other)
        if found is not None:
            protected[found] = other
    scanned = [Path(os.path.realpath(path)) for path in args.sources if _is_directory(path)]
    destinations: dict[str, Path] = {}
    for item in named_items:
        target = _baseline_path(promote_dir, item.name)
        found = _identity(target)
        if found is not None and found in protected:
            parser.error(f"--promote would overwrite {protected[found]}: {target}")
        # Links can lead a report into the sources, or two names to one file,
        # also while it does not exist.
        final = Path(os.path.realpath(target))
        for directory in scanned:
            if final.parent == directory or (args.recursive and final.is_relative_to(directory)):
                parser.error(f"--promote would save {target} among the sources, as {final}")
        other = destinations.setdefault(_name_key(final), target)
        if other is not target:
            parser.error(f"--promote would save two reports to one file: {other} and {target}")


def _identity(path: Path) -> tuple[int, int] | None:
    """The file a path leads to, or None when it cannot be told."""
    try:
        found = _stat_if_present(path)
    except OSError:
        # Reading or writing the path reports the error.
        return None
    return None if found is None else (found.st_dev, found.st_ino)


def _missing_sources(baseline_dir: Path, items: Sequence[_Source]) -> list[tuple[Path, Path]]:
    """Return ``(name, baseline path)`` for each baseline whose source is not in the run.

    A name with a data extension always counts. Any other .json file counts
    only when it holds a report: a run with ``--format`` saves one for every
    extension, and a policy file may sit beside them.
    """

    # A source that could not be read is in the run, with its error.
    present = {str(item.name) for item in items}
    folded = {str(item.name).casefold(): item.name for item in items}

    def _is_present(name: Path, path: Path) -> bool:
        if str(name) in present:
            return True
        # Names that differ in case are one source only where the file system
        # says they lead to one baseline.
        other = folded.get(str(name).casefold())
        if other is None:
            return False
        found = _identity(path)
        return found is not None and found == _identity(_baseline_path(baseline_dir, other))

    missing: list[tuple[Path, Path]] = []

    def _walk(directory: Path, above: frozenset[str]) -> None:
        # Loading a baseline follows links to directories, so this does too. A
        # link back to a directory being walked would never end.
        real = os.path.normcase(os.path.realpath(directory))
        if real in above:
            return
        for path in directory.iterdir():
            if _is_directory(path):
                _walk(path, above | {real})
                continue
            name = path.relative_to(baseline_dir).with_suffix("")
            if path.suffix.lower() != ".json" or _STAGED_NAME.fullmatch(path.name):
                continue
            if _is_present(name, path):
                continue
            if name.suffix.lower() not in _INFERRED_EXTENSIONS and not _holds_a_report(path):
                continue
            missing.append((name, path))

    _walk(baseline_dir, frozenset())
    return sorted(missing)


def _holds_a_report(path: Path) -> bool:
    if not _is_regular_file(path):
        # Reading a named pipe would block the run.
        return False
    try:
        dataprof.ProfileReport.load(path)
    except (ValueError, TypeError, RuntimeError):
        return False
    return True


def _save_all(reports: Sequence[tuple[dataprof.ProfileReport, Path]]) -> None:
    """Save every report or none: a failure restores the files already replaced."""
    leftovers: list[Path] = []
    staged: list[tuple[Path, Path, Path | None]] = []
    replaced: list[tuple[Path, Path | None]] = []

    def _sibling(target: Path) -> Path:
        path = target.with_name(f".dataprof-staged-{uuid.uuid4().hex[:12]}.json")
        leftovers.append(path)
        return path

    try:
        for report, path in reports:
            # Through a symlink, replace the file it leads to, as save() does.
            target = Path(os.path.realpath(path))
            target.parent.mkdir(parents=True, exist_ok=True)
            new = _sibling(target)
            report.save(new)
            backup = None
            if _stat_if_present(target) is not None:
                backup = _sibling(target)
                shutil.copy2(target, backup)
                shutil.copymode(target, new)
            staged.append((new, target, backup))
        for new, target, backup in staged:
            os.replace(new, target)
            replaced.append((target, backup))
    except BaseException as exc:
        unrestored: list[str] = []
        for target, backup in reversed(replaced):
            try:
                if backup is None:
                    target.unlink()
                else:
                    os.replace(backup, target)
            except OSError as failure:
                kept = ""
                if backup is not None:
                    leftovers.remove(backup)
                    kept = f" (its previous content is in {backup})"
                unrestored.append(f"{target}: {failure}{kept}")
        if unrestored:
            raise RuntimeError(f"{exc}; then could not restore {'; '.join(unrestored)}") from exc
        raise
    finally:
        for path in leftovers:
            try:
                if path.exists():
                    # A copy of a read-only baseline is read-only, and Windows
                    # does not delete such a file.
                    path.chmod(0o600)
                    path.unlink()
            except OSError:
                # A stray staged file is ignored by later runs.
                pass


def _run_single(
    parser: _CheckArgumentParser, args: argparse.Namespace, source: Path, policy: dict[str, Any]
) -> int:
    promote: Path | None = policy.pop("promote")
    allow_missing = policy["allow_missing_baseline"]
    if allow_missing and args.baseline is None:
        parser.error("--allow-missing-baseline requires --baseline PATH")
    if args.write_policy is not None:
        if args.baseline is None:
            parser.error("--write-policy requires --baseline PATH")
        if _has_explicit_policy(args):
            parser.error("--write-policy cannot be combined with --policy or explicit rule flags")

    if promote is not None:
        error = _validate_output(
            parser,
            args,
            "--promote",
            promote,
            (
                ("source", "input", source),
                ("--policy", "policy", args.policy),
                ("--report", "output", args.report),
                ("--write-policy", "output", args.write_policy),
            ),
        )
        if error is not None:
            return error

    if args.write_policy is not None:
        error = _validate_output(
            parser,
            args,
            "--write-policy",
            args.write_policy,
            (
                ("source", "input", source),
                ("--policy", "policy", args.policy),
                ("--baseline", "baseline", args.baseline),
                ("--report", "output", args.report),
                ("--promote", "output", promote),
            ),
        )
        if error is not None:
            return error

    baseline = None
    if args.baseline is not None:
        try:
            baseline = _read_baseline(args.baseline, allow_missing=allow_missing)
        except (OSError, ValueError, TypeError, RuntimeError) as exc:
            detail = exc.strerror if isinstance(exc, OSError) and exc.strerror else exc
            return _report_error(
                "baseline",
                f"cannot read baseline {args.baseline}: {detail}",
                path=args.baseline,
                json_output=args.json,
            )

    policy_derived = False
    policy_written = False
    omitted: dict[str, list[str]] = {}
    if args.baseline is not None and not _has_explicit_policy(args):
        if baseline is not None:
            derived, omitted = _starter_policy_with_omissions(baseline)
            derived = derived or {"min_rows": 1}
        else:
            derived = {"min_rows": 1}
        policy.update(derived)
        policy_derived = True
        if args.write_policy is not None and baseline is not None:
            try:
                _write_policy_file(args.write_policy, derived)
            except OSError as exc:
                return _report_error(
                    "output",
                    f"could not write policy {args.write_policy}: {exc}",
                    path=args.write_policy,
                    json_output=args.json,
                )
            policy_written = True

    validated = _validate_policy(args, policy, baseline)
    if isinstance(validated, int):
        return validated
    try:
        report = _profile_for_policy(source, args, validated)
    except (OSError, ValueError, TypeError, RuntimeError, OverflowError) as exc:
        return _report_error("input", str(exc), path=source, json_output=args.json)
    try:
        result = report.check(**policy, baseline=baseline)
    except (OSError, ValueError, TypeError, RuntimeError, OverflowError) as exc:
        # The policy was validated and today's report is native, so a
        # comparison that cannot start is the baseline's: a summary load()
        # accepts can still be one the gate cannot decode.
        if baseline is not None:
            return _report_error(
                "baseline",
                f"cannot compare with baseline {args.baseline}: {exc}",
                path=args.baseline,
                json_output=args.json,
            )
        return _report_error("input", str(exc), path=source, json_output=args.json)

    # Save the unconditional report first. A failure there must leave the
    # promotion target untouched. save() stages next to the target and replaces it.
    # Only a promotion pays for the copy that carries the freshness state forward.
    promoting = promote is not None and result.passed
    promoted_report = (
        report.for_promotion(baseline) if promoting and baseline is not None else report
    )
    for label, path, target_report in (
        ("report", args.report, report),
        ("promotion", promote if result.passed else None, promoted_report),
    ):
        if path is None:
            continue
        try:
            if label == "promotion":
                reason = _unusable_as_baseline(target_report, policy)
                if reason is not None:
                    return _report_error(
                        "output",
                        f"did not promote to {path}: {reason}",
                        path=path,
                        json_output=args.json,
                    )
            target_report.save(path)
        except (OSError, ValueError, TypeError, RuntimeError, OverflowError) as exc:
            return _report_error(
                "output",
                f"could not write {label} {path}: {exc}",
                path=path,
                json_output=args.json,
            )

    if args.json:
        print(result.to_json())
    summary_lines = _summary_lines(
        result, version=dataprof.__version__, baseline_path=args.baseline
    )
    if policy_derived:
        if baseline is None:
            note = (
                "  policy: derived bootstrap (min_rows=1; full starter policy applies "
                "once baseline exists)"
            )
            if args.write_policy is not None:
                note += (
                    f"; did not write {args.write_policy}: there is no baseline to derive "
                    "it from yet"
                )
        elif policy_written:
            note = f"  policy: derived from baseline (wrote {args.write_policy})"
        else:
            note = (
                "  policy: derived from baseline (pass --write-policy PATH to save and customize)"
            )
        summary_lines.insert(1, note)
        if omitted:
            left_out = "; ".join(
                f"{rule} for {', '.join(names)}" for rule, names in omitted.items()
            )
            summary_lines.insert(
                2,
                f"  policy: left out {left_out}: the baseline records an older date grammar; "
                "derive the policy again from the promoted baseline to restore them",
            )
    for line in summary_lines:
        print(line, file=sys.stderr)
    return _EXIT_CODES[result.verdict]


class _SourceError(Exception):
    """An error that stops one source and lets the others continue."""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind


class _Checked(NamedTuple):
    """One source of a multi-source run, checked against its own baseline."""

    report: dataprof.ProfileReport
    result: dataprof.QualityGateResult
    policy: dict[str, Any]
    baseline: dataprof.ProfileReport | None
    # Starter rules left out because the baseline is too old to state them.
    omitted: dict[str, list[str]]


def _check_one_of_several(
    item: _Source, args: argparse.Namespace, policy: dict[str, Any], baseline_dir: Path | None
) -> _Checked:
    omitted: dict[str, list[str]] = {}
    if item.pre_error is not None:
        raise _SourceError("input", item.pre_error)
    baseline = None
    if baseline_dir is not None:
        path = _baseline_path(baseline_dir, item.name)
        allow_missing = policy["allow_missing_baseline"]
        try:
            baseline = _read_baseline(path, allow_missing=allow_missing)
        except (OSError, ValueError, TypeError, RuntimeError) as exc:
            detail = exc.strerror if isinstance(exc, OSError) and exc.strerror else exc
            hint = (
                "; --allow-missing-baseline accepts a source without one"
                if isinstance(exc, _ABSENT_ERRORS) and not allow_missing
                else ""
            )
            raise _SourceError("baseline", f"cannot read baseline {path}: {detail}{hint}") from exc
        if not _has_explicit_policy(args):
            derived: dict[str, Any] = {}
            if baseline is not None:
                derived, omitted = _starter_policy_with_omissions(baseline)
            policy = {**policy, **(derived or {"min_rows": 1})}
    try:
        validated = _Policy(
            **policy, baseline=None if baseline is None else baseline._delta_input()
        )
    except (OSError, ValueError, RuntimeError) as exc:
        # The policy itself was validated before the first source.
        raise _SourceError("baseline", f"cannot use baseline for {item.path}: {exc}") from exc
    try:
        report = _profile_for_policy(item.path, args, validated)
    except (OSError, ValueError, TypeError, RuntimeError, OverflowError) as exc:
        raise _SourceError("input", str(exc)) from exc
    try:
        result = report.check(**policy, baseline=baseline)
    except (OSError, ValueError, TypeError, RuntimeError, OverflowError) as exc:
        if baseline is None:
            raise _SourceError("input", str(exc)) from exc
        raise _SourceError("baseline", f"cannot compare with baseline {path}: {exc}") from exc
    return _Checked(report, result, policy, baseline, omitted)


def _promote_all(candidates: Sequence[tuple[_Source, _Checked]], directory: Path) -> str | None:
    """Save every candidate as a baseline, or none and return why."""
    refused = []
    reports = []
    try:
        for item, checked in candidates:
            report = checked.report
            if checked.baseline is not None:
                # Carry the freshness state forward, as a single run does.
                report = report.for_promotion(checked.baseline)
            reports.append((report, _baseline_path(directory, item.name)))
            reason = _unusable_as_baseline(report, checked.policy)
            if reason is not None:
                refused.append(f"{item.path}: {reason}")
        if refused:
            return "did not promote any report: " + "; ".join(refused)
        _save_all(reports)
    except (OSError, ValueError, TypeError, RuntimeError, OverflowError) as exc:
        return f"could not write the promotion to {directory}: {exc}"
    return None


def _run_multi(
    parser: _CheckArgumentParser, args: argparse.Namespace, policy: dict[str, Any]
) -> int:
    promote_dir: Path | None = policy.pop("promote")
    baseline_dir: Path | None = args.baseline
    allow_missing = policy["allow_missing_baseline"]
    if allow_missing and baseline_dir is None:
        parser.error("--allow-missing-baseline requires --baseline PATH")
    derive = baseline_dir is not None and not _has_explicit_policy(args)
    if not derive:
        # With a baseline directory, whether each baseline is there is decided
        # per source; every other policy error stops the run here.
        validated = _validate_policy(
            args,
            {**policy, "allow_missing_baseline": baseline_dir is not None},
            baseline=None,
            several_sources=True,
        )
        if isinstance(validated, int):
            return validated

    items, skipped = _expand_sources(
        args.sources,
        recursive=args.recursive,
        explicit_format=args.format,
    )
    missing: list[tuple[Path, Path]] = []
    try:
        _validate_baseline_directories(parser, args, items, baseline_dir, promote_dir)
        if baseline_dir is not None:
            if _is_directory(baseline_dir):
                missing = _missing_sources(baseline_dir, items)
            elif not allow_missing or os.path.lexists(baseline_dir):
                return _report_error(
                    "baseline",
                    f"cannot read baseline directory {baseline_dir}: it does not exist. "
                    "--allow-missing-baseline accepts a first run without one",
                    path=baseline_dir,
                    json_output=args.json,
                )
    except (OSError, RuntimeError) as exc:
        return _report_error(
            "baseline",
            f"cannot read the baseline directory: {exc}",
            path=baseline_dir or promote_dir,
            json_output=args.json,
        )

    results: list[dataprof.QualityGateResult] = []
    source_documents: list[dict[str, Any]] = []
    outcomes: list[tuple[Path, dataprof.QualityGateResult | None, str | None]] = []
    candidates: list[tuple[_Source, _Checked]] = []
    first_runs = 0
    omissions: list[str] = []

    for item in items:
        document: dict[str, Any] = {"path": str(item.path)}
        source_documents.append(document)
        try:
            checked = _check_one_of_several(item, args, policy, baseline_dir)
        except _SourceError as exc:
            document["error"] = {"kind": exc.kind, "message": str(exc)}
            outcomes.append((item.path, None, str(exc)))
            continue
        result = checked.result
        results.append(result)
        document["result"] = result.to_dict()
        if baseline_dir is not None:
            document["baseline"] = (
                None if checked.baseline is None else str(_baseline_path(baseline_dir, item.name))
            )
            first_runs += checked.baseline is None
        if checked.omitted:
            left_out = "; ".join(
                f"{rule} for {', '.join(names)}" for rule, names in checked.omitted.items()
            )
            omissions.append(
                f"policy: left out {left_out} in {item.path}: its baseline records an older date "
                "grammar; the promoted baseline restores them"
            )
        outcomes.append((item.path, result, None))
        if promote_dir is not None and result.passed:
            candidates.append((item, checked))

    if len(results) < len(items) or not results:
        # No results means every positional source was skipped: nothing was
        # checked, which must not read as a pass.
        verdict = "error"
    else:
        verdict = dataprof.combine_verdicts(results)
        if verdict == "pass" and missing:
            # Every source here passed, and an expected one was not checked.
            verdict = "inconclusive"

    notes: list[str] = []
    if derive:
        if first_runs < len(results):
            notes.append("policy: derived from the baseline of each source")
        else:
            notes.append("policy: derived bootstrap (min_rows=1) until baselines exist")
        notes.extend(omissions)
    if first_runs:
        notes.append(f"baseline: {first_runs} source(s) had none; only absolute rules applied")
    promotion: dict[str, Any] | None = None
    if promote_dir is not None:
        promotion = {"directory": str(promote_dir)}
        if verdict != "pass":
            promotion |= {"status": "withheld", "message": f"the verdict of the run is {verdict}"}
        else:
            problem = _promote_all(candidates, promote_dir)
            if problem is None:
                promotion |= {
                    "status": "saved",
                    "message": f"saved {len(candidates)} report(s) to {promote_dir}",
                }
            else:
                verdict = "error"
                promotion |= {"status": "error", "message": problem}
        withheld = "withheld: " if promotion["status"] == "withheld" else ""
        notes.append(f"promotion: {withheld}{promotion['message']}")

    if args.json:
        output: dict[str, Any] = {
            "verdict": verdict,
            "sources": source_documents,
            "skipped": [{"path": str(path), "reason": reason} for path, reason in skipped],
        }
        if baseline_dir is not None:
            output["missing"] = [
                {"name": name.as_posix(), "baseline": str(path)} for name, path in missing
            ]
        if promotion is not None:
            output["promotion"] = promotion
        print(json.dumps(output, indent=2))
    for line in _multi_summary_lines(
        verdict, outcomes, skipped, version=dataprof.__version__, missing=missing, notes=notes
    ):
        print(line, file=sys.stderr)
    return _EXIT_CODES.get(verdict, _ERROR_EXIT_CODE)


def main(argv: list[str] | None = None) -> int:
    """Run a gate; return 0 for pass, 1 for fail, 2 when inconclusive, 3 on error.

    Raises:
        SystemExit: Argument parsing exits with 0 for ``--help``, or 3 for
            invalid arguments.
    """
    parser = _parser(argv)
    args = parser.parse_args(argv)
    if args.null_values_mode == "add" and not args.null_value:
        parser.error("--null-values-mode add requires at least one --null-value")
    args.null_values = None
    try:
        if args.null_values_mode == "replace":
            args.null_values = dataprof.NullValues.replace(args.null_value or [])
        elif args.null_value:
            args.null_values = dataprof.NullValues.add(args.null_value)
    except ValueError as exc:
        parser.error(str(exc))
    except TypeError:
        # Arguments are always str here, so only an undecodable byte, carried
        # as a lone surrogate, fails the conversion to Rust text.
        parser.error("--null-value must be UTF-8 text")
    if (
        args.reference_date is not None
        or args.temporal_pairs is not None
        or args.encoding is not None
    ):
        # Use the API's option validation before opening any source.
        # Column names and value bindings are validated during profiling.
        try:
            _ProfilerConfig(
                reference_date=args.reference_date,
                temporal_pairs=args.temporal_pairs,
                encoding=args.encoding,
            )
        except ValueError as exc:
            parser.error(str(exc))
    for source in args.sources:
        scheme = _url_scheme(source)
        if scheme is not None and not os.path.lexists(source):
            parser.error(_url_hint(scheme))
    if args.group_limit is not None and args.group_by is None:
        parser.error("--group-limit requires --group-by COLUMN")
    if args.one_dataset:
        if len(args.sources) != 1 or not _is_directory(args.sources[0]):
            parser.error("--one-dataset requires exactly one directory")
        if args.recursive:
            parser.error("--one-dataset cannot be combined with --recursive")
    single = args.one_dataset or (len(args.sources) == 1 and not _is_directory(args.sources[0]))
    if single and args.report is not None:
        # Validate the unconditional report path against the inputs before
        # opening any of them, including the policy file.
        error = _validate_output(
            parser,
            args,
            "--report",
            args.report,
            (
                ("source", "input", args.sources[0]),
                ("--policy", "policy", args.policy),
                ("--baseline", "baseline", args.baseline),
            ),
        )
        if error is not None:
            return error
    elif not single:
        for key in ("report", "write_policy"):
            if getattr(args, key) is not None:
                flag = "--" + key.replace("_", "-")
                parser.error(f"{flag} is only supported with a single source file")
    try:
        policy = _policy(args)
        if policy["groups"] is not None and args.group_by is None:
            # Every such rule would be inconclusive on a report without groups.
            raise _PolicyFieldError(
                "groups", "groups rules need the column to group by: pass --group-by COLUMN"
            )
    except (OSError, ValueError, RuntimeError) as exc:
        return _policy_error(args, exc, several_sources=not single)
    checkpoints = (("--baseline", args.baseline), ("--promote", policy["promote"]))
    if single and (
        args.one_dataset
        or not any(path is not None and _names_directory(path) for _, path in checkpoints)
    ):
        return _run_single(parser, args, args.sources[0], policy)
    for flag, path in checkpoints:
        if path is None or _names_directory(path):
            continue
        hint = ""
        if path.suffix and not os.path.lexists(path):
            hint = ". Create a new directory with a dot in its name first"
        if single:
            parser.error(
                f"--baseline and --promote must both be .json files or both directories{hint}"
            )
        parser.error(
            f"{flag} needs a directory with several sources or a directory source, to hold "
            f"one report per source: {path}{hint}"
        )
    if single:
        # One file with a directory of baselines, such as a glob that matched
        # a single file, behaves as a run over several sources.
        for flag, path in (("--report", args.report), ("--write-policy", args.write_policy)):
            if path is not None:
                parser.error(f"{flag} cannot be combined with a directory of baselines")
    return _run_multi(parser, args, policy)


if __name__ == "__main__":
    raise SystemExit(main())
