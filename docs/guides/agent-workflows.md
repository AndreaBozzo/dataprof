# Agent Workflows

These snippets teach coding agents how to use `dataprof` without dumping raw rows into chat. Copy the format that matches your agent runner.

## AGENTS.md snippet

```markdown
## dataprof workflow

When analyzing tabular data with dataprof:

1. Call `dp.capabilities()` before profiling Parquet -- optional features are compiled in, not always present.
2. Start with `dp.profile(path, metrics=["schema"])` for a cheap first pass over columns, row count, and inferred types.
3. Use `dp.profile(path)` for full profiling. It computes every metric pack by default; pass `metrics=[...]` only to narrow it to a subset of `schema`, `statistics`, `patterns`, `quality`.
4. Before reporting any number, check `report.sampling_applied`, `report.truncation_reason`, `report.source_exhausted`, `report.low_sample_warning`, `report.error_count`, `report.ragged_row_count`, and `report.unterminated_quote`. Also read `report.quality_sampled_dimensions`, `report.quality_score_bounds`, and `report.quality_columns_without_value_checks`: a complete scan may still use sampled quality evidence or skip nested values. On columns, `is_approximate` flags sampled numeric statistics and `unique_count_is_approximate` flags estimated distinct counts.
5. Export compact context with `report.to_llm_context()` -- the only export that enforces redaction -- or `report.to_markdown()`, `report.quality_summary()`, or the top-level fields of `report.to_dict()` (`source`, `source_type`, `execution`, `quality`); its `columns` entry grows with table width.
6. Use `report.compare(other_report)` for before/after drift, pipeline changes, or data-cleaning validation.
7. Read `report.findings()` and its `not_evaluated` list. For acceptance decisions use `report.check(...)`, inspect both `violations` and `unevaluated`, and proceed only when `result.passed` is true. A high score alone does not establish the requested requirements.
8. For a checkpoint, load the last accepted report with `dp.ProfileReport.load(path)` and pass `baseline=` to `check()`. Save a separate candidate and promote it only on a pass. Inspect `definition_not_comparable` before deliberately refreshing an older baseline. Inspect schema diagnostics too; a type-change diagnostic alone does not fail a gate.
9. Prefer schema summaries, quality metrics, and selected column details over raw row dumps.

`None` means "not analyzed" and empty means "analyzed, found nothing" -- never present a `None` score as perfect or replace it with zero.

Always report the source path, metrics requested, and any sampling or max-row limit.
```

The workflow above includes fields added in 0.14. Choose explicit checks for the question being asked:

| Question | Profiling option or gate rule |
|---|---|
| Did a feed stop advancing? | `max_date_age={"published_at": 3}`; `reference_date=` fixes the profiling clock |
| Did a date column start using a new text format? | `baseline=...`, `forbid_date_format_changes=["date"]` (0.17+) |
| Did a date column roll back to an older extract? | `baseline=...`, `forbid_date_regression=["published_at"]` (0.15.1+) |
| Is a period missing inside its date range? | `max_date_gap={"published_at": 1}` checks consecutive distinct days |
| Did a numeric column leave its range or pick up a sentinel value? | `min_value={"value": 0}`, `max_value={"value": 1000}` |
| Did a numeric or date column hold values that failed to parse as its type? | `max_invalid_count={"votes": 0}` |
| Does a column match its expected inferred type? | `column_types={"id": "integer", "amount": "float"}` |
| Did a column's values shrink or grow together? | `baseline=...`, `max_mean_change={"amount": 10}` |
| Did volume fall or grow? | `baseline=...`, `max_row_count_drop=10`, `max_row_count_growth=20`; `min_rows=1` sets a floor |
| Did a business key repeat? | Use `unique_columns=["order_id"]` with `max_null_count={"order_id": 0}`, or request `unique_keys=[["order_id", "line_no"]]` when profiling and pass the group to `unique_columns`. `identifier_columns` supplies a single column for the score and `key_duplicates` finding. |
| Did a reported defect occur? | `forbid_findings=["key_duplicates"]` |

Keep profiling settings consistent between runs. `temporal_columns` adds
explicit date roles and `temporal_pairs` declares start/end relations. For
baseline score rules, use the same fixed `reference_date` on both runs or
`timeliness_clock="rolling"` for clocks that each used their own run day.
`source_version=` records a caller-supplied batch identity, without verifying
it; retain that identity with the gate's evidence. See the
[checkpoint and freshness recipes](examples.md#checkpoint-and-volume-changes).

For CI, `python -m dataprof.check` exits `0` on pass, `1` on fail, `2` on
inconclusive, and `3` on argument, policy, input, baseline or output errors.
`--report candidate.json --json` retains the report and emits the verdict as
JSON. Direct `check()` calls return a result and do not exit the process.

Compare serialized metrics only for the same logical data, schema semantics,
options and analyzed population. The [numeric contract](../schema/README.md#numeric-equality-contract)
covers Rust Serde output and Python `to_dict()` / `to_json()`; provenance is
compared separately, raw floats can differ, and values near `f64`'s limits are
an approximate domain.

## Cursor rule

Copy `.cursor/rules/dataprof.mdc` into a project that uses Cursor. It contains the same workflow in Cursor rule form. Keep the `.mdc` extension and its frontmatter -- a plain `.md` file in `.cursor/rules/` is ignored by Cursor.

## Agent skill

This repository ships a reusable skill under `.claude/skills/dataprof/`.

To make it available in your own projects, copy the whole `dataprof/` directory (keep the folder name, including `reference/` and `scripts/`):

- **Claude Code:** `.claude/skills/dataprof/` (project) or `~/.claude/skills/dataprof/` (global)
- **Codex:** `~/.codex/skills/dataprof/`
- **Antigravity:** `~/.gemini/config/skills/dataprof/`, or register `.claude/skills` in your project's `.agents/skills.json`

It packages the capabilities -> structure -> profile -> verify -> summarize -> compare -> gate workflow as on-demand knowledge, and it loads from that path in this repo too. Copy the whole directory, including `reference/`:

```text
.claude/skills/dataprof/
|-- SKILL.md                      # the workflow, always loaded when triggered
|-- reference/
|   |-- api.md                    # full API surface, loaded on demand
|   `-- interpretation.md         # what each signal does and does not mean
|-- scripts/
|   `-- dp_context.py             # executed, not read; costs only its output
`-- evals/                        # optional: scenarios for testing the skill
```

The reference files stay on disk and cost nothing until the agent needs them, which is what keeps `SKILL.md` short enough to be read in full. `evals/` is only needed if you want to re-test the skill; it can be left behind.

`scripts/dp_context.py` covers the common calls -- summary, single column, structure-only, comparison, and sandboxed profiling of an untrusted path -- so an agent stops rewriting the same snippet each session. It is **not** a dataprof CLI: it is not packaged, not installed, and not a console script. dataprof still ships no binary.

### Keeping it accurate

`python/tests/test_agent_docs_sync.py` fails the build when any of these files names an API that does not exist, passes a keyword the callee does not accept, or lists a field that is not on the type its section claims. Add new agent-facing docs to `AGENT_DOCS` in that test so they are covered too.

## Agent-safe output

`ProfileReport.to_llm_context()` is the preferred summary for chat or MCP-style agent surfaces. By default it emits dataset shape, caveats, quality flags, schema, and detected pattern names, but no raw cell values.

`include_samples=True` is an explicit opt-in for non-sensitive numeric extrema only. If a column has a detected sensitive pattern, such as email, phone, identifier, financial, geographic, network, or file-path data, `to_llm_context()` still withholds the concrete values and reports only the pattern name and counts.

For sandboxed tools, use `guard.llm_context(report)` to also hide the host's
absolute source path. It names datasets relative to the first containing sandbox
root, using forward slashes (for example, `exports/customers.csv`), so the agent
can reuse that name in a follow-up call. Sources that cannot be placed inside a
root appear as `<source withheld>`. This works for saved reports even after the
source file is removed. The original `report.source` and direct report exports
retain the source path for trusted callers; their cell-value redaction does not
hide host paths.

## Why this order

`dp.profile(path, metrics=["schema"])` is the cheap first look. It helps an agent avoid over-reading a dataset before it knows the shape, and returns the row count and column types without computing statistics, patterns, or quality scores. `profile()` with default metrics is the full pass. `to_llm_context()` is the safest chat-facing summary; `to_markdown()`, `quality_summary()`, and the top-level fields of `to_dict()` are useful when a more structured export is needed. `compare()` is the right tool when the question is about drift or whether a cleaning step helped.
