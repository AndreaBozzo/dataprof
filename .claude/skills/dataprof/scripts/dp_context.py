#!/usr/bin/env python3
"""Bounded, redaction-safe dataprof summaries for an agent to execute.

This is NOT a dataprof CLI. dataprof deliberately ships no binary: the release
surface is Rust crates plus Python wheels. This file lives inside the Claude
skill, is not packaged, is not installed, and is not registered as a console
script. It exists because an agent following the skill would otherwise rewrite
the same twenty lines of Python every session — differently each time, and
occasionally printing a whole report dict into the conversation.

Executed rather than read, so it costs no context beyond its output.

    python scripts/dp_context.py data.csv
    python scripts/dp_context.py data.csv --max-tokens 500
    python scripts/dp_context.py data.csv --column email
    python scripts/dp_context.py data.csv --structure-only
    python scripts/dp_context.py before.csv --compare after.csv
    python scripts/dp_context.py data.csv --root /srv/data   # sandboxed

Exit codes: 0 success, 1 profiling or policy error, 2 bad usage.
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

# Dimensions in the order the reference documents them, so output ordering is
# stable across runs and diffable between two profiles.
DIMENSIONS = (
    "completeness",
    "consistency",
    "uniqueness",
    "accuracy",
    "timeliness",
    "validity",
    "precision",
)

# Execution fields that change how the numbers should be read. Printed only
# when set, so a clean profile stays quiet and a caveated one cannot be missed.
TRUST_SIGNALS = (
    "sampling_applied",
    "sampling_ratio",
    "truncation_reason",
    "low_sample_warning",
    "error_count",
    "ragged_row_count",
    "unterminated_quote",
)


def _import_dataprof() -> Any:
    try:
        import dataprof
    except ImportError:
        sys.exit(
            "dataprof is not installed in this interpreter.\n"
            "Install it with: pip install dataprof\n"
            "In the dataprof repo itself: uv sync --no-install-project, "
            "then uv run --no-sync maturin develop"
        )
    return dataprof


def _caveats(report: Any) -> list[str]:
    """Trust signals worth reporting, as human-readable lines.

    A truncated or sampled read still produces confident-looking statistics.
    Surfacing these next to the numbers is the whole point of the script.
    """
    lines = []
    for name in TRUST_SIGNALS:
        value = getattr(report, name, None)
        if value in (None, False, 0):
            continue
        lines.append(f"  {name}: {value}")
    nested = getattr(report, "nested_records", None)
    if nested and nested["arrays"]:
        # The pointer is left out: its deeper keys come from inside a cell, and
        # a key can be of any length.
        lines.append(
            f"  nested_records: arrays={nested['arrays']}, "
            f"largest={nested['largest']['records']} objects "
            "(read as one row; report.nested_records says where they are)"
        )
    if not report.source_exhausted:
        lines.append("  source_exhausted: False (the source was not read to the end)")
    return lines


# Why a report carries no quality assessment. "Not analyzed" is only one of
# the answers: a computation that was asked for and failed leaves the same hole,
# and a reader told only that it was "not analyzed" would report a clean skip.
_QUALITY_ABSENCE = {
    "not_requested": "quality: not analyzed (not requested for this run)",
    "no_data": "quality: not analyzed (no quality sample was supplied)",
    "withheld_by_projection": (
        "quality: not analyzed (withheld: the requested dimensions measure whole "
        "rows and only some columns were profiled)"
    ),
    "unrecorded": "quality: not analyzed (this report predates the recorded reason)",
}


def _quality_block(report: Any) -> list[str]:
    """Dimension scores plus their evidence, skipping what was not assessed."""
    quality = report.quality
    if quality is None:
        status = getattr(report, "quality_status", "unrecorded")
        if status == "failed":
            error = getattr(report, "quality_error", None) or "no detail reported"
            # This output is line-oriented and read by an agent, so a newline in
            # the message would forge lines of its format, and an unbounded one
            # would inflate the summary this script exists to keep small. The
            # library controls the text today; neither guard depends on that.
            flattened = " ".join(str(error).split())
            if len(flattened) > 200:
                flattened = f"{flattened[:200]}... (+{len(flattened) - 200} chars)"
            return [f"quality: COMPUTATION FAILED -- {flattened}"]
        return [_QUALITY_ABSENCE.get(status, "quality: not analyzed")]

    # Read the values from the public serialized projection rather than the
    # native quality object.  The latter exposes full-precision floats, while
    # ``to_dict()`` applies the report contract's rounding to scores and every
    # piece of dimension evidence.
    serialized = report.to_dict()["quality"]
    scores = serialized["dimension_scores"]
    overall = serialized["overall_score"]
    # None means no dimension was assessable. Printing it as "None" invites the
    # reader to treat it as a zero; name the state instead.
    lines = [f"quality score: {overall if overall is not None else 'not assessed'}"]
    for dimension in DIMENSIONS:
        score = scores.get(dimension)
        if score is None:
            # Absent means not assessed. Saying so beats omitting the row,
            # which reads as a clean result.
            lines.append(f"  {dimension}: not assessed")
            continue
        evidence = serialized.get(dimension)
        detail = ""
        if isinstance(evidence, dict):
            interesting = {
                k: v for k, v in sorted(evidence.items()) if v not in (0, 0.0, False, [], None)
            }
            if interesting:
                detail = "  " + json.dumps(interesting, default=str)
        lines.append(f"  {dimension}: {round(score, 2)}{detail}")
    return lines


def _profiler(args: argparse.Namespace, dataprof: Any) -> Any:
    """Return something with .profile(): guard or module.

    With --root, every read goes through AgentGuard, which resolves paths inside
    the sandbox and bounds the work. Without it, the caller is trusted.
    """
    if args.root is None:
        return dataprof

    from dataprof.agent import AgentGuard, SandboxPolicy

    # The policy owns the row ceiling. --max-rows can only lower it.
    if args.max_rows is None:
        return AgentGuard(SandboxPolicy(roots=[args.root]))
    ceiling = SandboxPolicy(roots=[args.root]).max_rows
    return AgentGuard(SandboxPolicy(roots=[args.root], max_rows=min(args.max_rows, ceiling)))


def _sanitize(runner: Any, exc: BaseException) -> str:
    """Render an exception as a line that is safe to put in front of a model.

    An arbitrary error from the engine or the filesystem may carry an absolute
    host path or a fragment of the row that failed to parse — a script that
    promises never to print cell values cannot echo those. Guard rejections are
    already written to be safe and pass through intact.

    Delegates to ``AgentGuard.sanitize_error`` when a guard is in play so the
    two surfaces cannot drift apart, and applies the same policy when it is not.
    """
    if hasattr(runner, "sanitize_error"):
        message = runner.sanitize_error(exc)
    else:
        from dataprof.agent import AgentSecurityError

        message = (
            str(exc)
            if isinstance(exc, AgentSecurityError)
            else "request failed (details withheld at the agent boundary)"
        )

    # sanitize_error already prefixes the type for non-guard errors but not for
    # guard rejections; prefix uniformly so the caller always sees what failed.
    name = type(exc).__name__
    return message if message.startswith(name) else f"{name}: {message}"


def _describe_column(report: Any, name: str) -> int:
    if name not in report:
        print(f"column {name!r} not found. Columns: {', '.join(report)}", file=sys.stderr)
        return 1

    column = report[name]
    patterns = [p.name for p in (column.patterns or [])]
    summary = {
        "name": column.name,
        "data_type": str(column.data_type),
        "total_count": column.total_count,
        "null_count": column.null_count,
        "null_percentage": column.null_percentage,
        "unique_count": column.unique_count,
        "uniqueness_ratio": column.uniqueness_ratio,
        "approximate": bool(column.is_approximate or column.unique_count_is_approximate),
        # Counts by lexical class, which is what says whether a `string` column
        # is text or a column that defeated type inference. Counts, not values:
        # nothing here echoes a cell.
        "type_homogeneity": column.type_homogeneity,
        # Of the text values, how many are numbers like 1.234,56 that no
        # numeric statistic includes.
        "locale_number_count": column.locale_number_count,
        "patterns": patterns,
    }
    # Pattern names only. Values are withheld unconditionally: this script has
    # no opt-in for samples, because an agent surface is the wrong place for one.
    print(json.dumps(summary, indent=2, default=str))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="dp_context.py",
        description="Bounded dataprof summaries for agent use. Never prints raw cell values.",
    )
    parser.add_argument("source", help="path to a CSV, JSON, JSONL, or Parquet file")
    parser.add_argument(
        "--max-tokens",
        type=int,
        default=1000,
        help=(
            "token ceiling for the LLM summary only; the quality block and "
            "caveats follow it (default: 1000)"
        ),
    )
    parser.add_argument("--column", help="print detail for one column instead of the summary")
    parser.add_argument(
        "--compare",
        metavar="OTHER",
        help="profile OTHER too and print the deltas between the two",
    )
    parser.add_argument(
        "--structure-only",
        action="store_true",
        help="cheap structural pass; skips the full metrics",
    )
    parser.add_argument("--max-rows", type=int, default=None, help="stop after this many rows")
    parser.add_argument(
        "--root",
        default=None,
        help="sandbox root; use when the path came from a model or untrusted caller",
    )
    args = parser.parse_args(argv)

    if args.column and args.compare:
        parser.error("--column and --compare are mutually exclusive")

    dataprof = _import_dataprof()

    # SandboxPolicy validates --root, so building the guard can fail — and its
    # message names the resolved directory. Sanitize it like any other error
    # rather than letting a traceback carry a host path into the transcript.
    try:
        runner = _profiler(args, dataprof)
    except Exception as exc:
        print(_sanitize(None, exc), file=sys.stderr)
        return 1

    # AgentGuard rejects a per-call max_rows outright, including an explicit
    # None, because the policy owns that ceiling; with --root the flag went
    # into the policy above. Without --root, forward it only when set.
    limit = {} if args.max_rows is None or args.root is not None else {"max_rows": args.max_rows}

    try:
        if args.structure_only:
            report = runner.profile(args.source, metrics=["schema"], **limit)
            fmt = report.source_format or "unknown"
            print(f"source: {report.source}")
            print(f"format: {fmt}  rows: {report.rows}")
            for column in report.profiles:
                nulls = (
                    f"{column.null_percentage:.1f}%" if column.null_percentage is not None else "?"
                )
                approx = "~" if column.unique_count_is_approximate else ""
                print(
                    f"  {column.name}: {column.data_type} "
                    f"nulls={nulls} unique={approx}{column.unique_count}"
                )
            caveats = _caveats(report)
            if caveats:
                print("\ncaveats (these numbers are not the whole dataset):")
                print("\n".join(caveats))
            return 0

        report = runner.profile(args.source, **limit)

        if args.column:
            return _describe_column(report, args.column)

        if args.compare:
            other = runner.profile(args.compare, **limit)
            print(json.dumps(report.compare(other), indent=2, default=str))
            return 0

        print(report.to_llm_context(max_tokens=args.max_tokens))
        print()
        print("\n".join(_quality_block(report)))

        caveats = _caveats(report)
        if caveats:
            print("\ncaveats (these numbers are not the whole dataset):")
            print("\n".join(caveats))
        return 0

    except FileNotFoundError as exc:
        # Echoes back only the path the caller just supplied, which tells them
        # nothing they did not already know.
        print(f"{exc.filename}: no such file", file=sys.stderr)
        return 1
    except Exception as exc:
        print(_sanitize(runner, exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
