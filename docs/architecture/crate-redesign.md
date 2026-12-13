# Crate Redesign

This note explains the workspace architecture behind dataprof 0.8. The goal is
not to split crates for its own sake. The goal is to make the package easier
to install, understand, test, and embed.

## Current Diagnosis

dataprof grew into several products inside one crate:

- a Rust library API
- a Python package
- a retired CLI lineage for profiling files from the terminal
- format readers for CSV, JSON, JSONL, Parquet, Arrow, and databases
- streaming and async ingestion
- ISO 8000/25012 quality metrics
- benchmark and academic-paper support

That breadth is useful, but it created adoption friction:

- new users do not immediately know whether dataprof is primarily a Rust
   library, a Python package, or a research artifact with tool history attached
- default Rust builds pull in heavy format dependencies even when the user only
  wants simple CSV profiling
- public APIs, Python bindings, retired CLI history, and internal engines used
   to live close together, so changes felt riskier than they should
- the project has many valuable features, but the first-use path is not sharp
  enough

## Design Goals

1. Make the Rust library embeddable without CLI, Python, database, or heavy
   columnar dependencies unless requested.
2. Keep the retired CLI out of the shipped facade so the package reads clearly
   as a library product.
3. Keep Python ergonomics independent from Rust internals where possible.
4. Let format support grow through small, testable crates instead of one
   increasingly crowded parser layer.
5. Keep the public Rust facade compact and stable at the top level while
   treating the old broad module tree and CLI as non-goals for 0.8.
6. Make benchmarks and paper artifacts reproducible without making the main
   package feel research-only.

## Status After The Workspace Split

The workspace now has clear ownership lines:

- `dataprof-core` owns shared classification, execution, source,
   output, progress, config, and column/profile model types
- `dataprof-metrics` owns `analysis/`, `stats/`, pattern detection,
   validators, the SIMD numeric helper, and the quality metric result types
- `dataprof-runtime` owns `ProfileReport`, report assembly, streaming stats,
   and profile-building helpers that used to live under `src/core/`
- `dataprof-csv` now owns the standard CSV parser, delimiter detection, and
   CSV report-building flow
- `dataprof-json` now owns both the low-level JSON scanner and the higher-level
   JSON/JSONL report-building flow
- `dataprof-parquet` owns the Parquet parser, the shared `RecordBatchAnalyzer`
  and the columnar CSV engine `ArrowProfiler`. The facade calls the latter
  with the `arrow` feature and uses `dataprof-csv` directly without it.
- `dataprof-core` owns `PeakMemorySampler`
- `dataprof-python` now owns the PyO3 extension module and Python-facing report
  wrappers; `pyproject.toml` points maturin at that crate
- the CLI implementation and CLI-only output module have been removed from the
   facade crate, and the facade no longer carries CLI compatibility feature
   names
- the top-level `dataprof` package now uses `crates/dataprof/src` for its
   facade source and exposes common APIs through top-level re-exports
- the former top-level `src/` shell has been removed instead of carried
   forward as a compatibility layer
- parser and engine implementation modules are
  accessed through their owning workspace crates when callers need low-level
  control

The important outcome for users is simpler than the crate graph: the top-level
crate is smaller, the Python package has its own home, and optional behavior is
exposed through sharper feature boundaries instead of dead compatibility
surface.

## Current Boundary Status

The current layout is concrete enough to talk about the remaining work in terms
of real boundaries instead of hypothetical ones:

| Area | What is already true | What is still coupled |
| --- | --- | --- |
| Packaging | The repo is now a workspace with `dataprof-core`, `dataprof-metrics`, `dataprof-runtime`, `dataprof-csv`, `dataprof-json`, `dataprof-parquet`, and `dataprof-python`, and the facade crate supports meaningful library builds | The facade still owns the high-level `Profiler` orchestration API |
| Shared model | Core report and profiling DTOs live in `dataprof-core`, `PeakMemorySampler` lives in `dataprof-core`, and `ProfileReport` plus report assembly live in `dataprof-runtime` | The facade still owns top-level API wiring by design |
| Parser boundary | Standard CSV, JSON/JSONL, Parquet and columnar CSV parsing now live outside the facade crate | New format behavior should start in owning crates |
| Metrics boundary | `analysis/`, `stats/`, quality result types, pattern detection, and validators now live in `dataprof-metrics` | Parser and engine code still reach metrics through runtime or facade re-exports rather than a smaller explicit adapter boundary |
| Public API | Existing top-level exports remain available through facade re-exports | `crates/dataprof/src/profiler.rs` remains the facade-owned builder/orchestration surface |
| Python boundary | PyO3 classes, functions, and extension registration now live in `dataprof-python`; the root facade no longer exposes Python alias features | Python wrappers still depend on the facade API rather than smaller leaf crates directly |
| Product surfaces | `dataprof-parquet` owns the columnar CSV engine | The facade owns the `Profiler` builder and routes requests to the readers |

## End-State Workspace

The likely workspace shape is:

| Crate | Role |
| --- | --- |
| `dataprof-core` | Core report types, errors, data model, profiler traits, metric selection, stop conditions |
| `dataprof-metrics` | ISO 8000/25012 quality metrics, pattern detection, validators, statistical summaries |
| `dataprof-runtime` | Shared runtime composition helpers, report assembly, streaming stats, and cross-crate profiling adapters |
| `dataprof-csv` | Standard CSV parsing, delimiter detection, robust CSV recovery helpers, diagnostics, and CSV report assembly |
| `dataprof-json` | JSON and JSONL scanning plus JSON report assembly |
| `dataprof-parquet` | Parquet files and buffers, shared Arrow `RecordBatchAnalyzer` and columnar CSV `ArrowProfiler` |
| `dataprof-python` | PyO3 extension and Python report wrappers |
| `dataprof` | Compact facade crate for common Rust users, re-exporting stable top-level APIs behind features |

The facade crate should remain the main package people discover. Internally,
the workspace can become more modular without forcing users to understand every
crate on day one.

## Recommended Execution Order

The implemented sequence ended up looking like this:

| Step | Deliverable | Why this order is safer |
| --- | --- | --- |
| 1 | `dataprof-core` | Completed. Shared report types, progress/error/config primitives, and profiling model types now have a stable internal home |
| 2 | `dataprof-metrics` | Completed. `analysis/` and `stats/` proved isolated enough to move behind the new core boundary |
| 3 | `dataprof-runtime`, `dataprof-csv`, and full `dataprof-json` ownership | Completed. Shared report-building helpers moved first, then standard CSV and JSON parser ownership followed |
| 4 | `dataprof-parquet` | The Parquet reader and shared Arrow analysis moved behind one feature boundary. |
| 5 | `dataprof-python` and facade | The extension builds separately. The facade routes columnar CSV directly to `dataprof-parquet`. |

## Feature Boundary Proposal

The facade builds without Arrow or Parquet under `--no-default-features`.

| Feature | Intended dependency boundary |
| --- | --- |
| default | Library-friendly default feature set; no CLI binary |
| always-on | CSV plus JSON/JSONL parsing through lightweight workspace crates |
| `arrow` | Columnar CSV through `dataprof-parquet/arrow` |
| `parquet` | Parquet reader plus Arrow-backed dependencies |

The facade crate now optimizes for `dataprof = "0.14"` as a Rust dependency. A
CLI could return later as a separate product if it becomes useful, but it is
not part of the shipped 0.13 surface.

## Migration Plan

### Phase 0: Packaging Baseline

Completed in the 0.8 workspace:

- Turn Arrow and Parquet into optional dependencies.
- Make unsupported backend paths fail explicitly at runtime.
- Remove the former CLI binary and command modules from the facade crate.
- Remove old `cli`/`full-cli` compatibility aliases from the facade crate.

### Phase 1: Extract `dataprof-core`

Completed in the current workspace:

- shared classification, execution, output, source, and
   column/profile model types now live in `dataprof-core`
- stable config primitives (`IsoQualityConfig`) and progress/error types are
   available through the same core boundary
- the facade crate re-exports those items as top-level API

### Phase 2: Move Metrics Behind The Core Boundary

Completed in the current workspace:

- `analysis/`, `stats/`, pattern detection, validators, and quality metric
   result types now live in `dataprof-metrics`
- the facade crate exposes common analysis/statistics helpers as top-level
   re-exports rather than owning the implementations directly
- the workspace has been revalidated against the facade library build matrix after
   the split, though broader public-API compile-test coverage still needs to be
   formalized

### Phase 3: Split Reader Crates

Completed for the extracted reader crates in the current workspace:

- `dataprof-runtime` now owns the shared report-building and streaming helpers
   that used to block parser extraction
- `dataprof-csv` owns the standard CSV parser, delimiter detection flow,
  robust CSV recovery helpers, and `CsvDiagnostics`
- `dataprof-json` owns both the JSON scanner and the higher-level JSON/JSONL
   report-building API
- `dataprof-parquet` owns the synchronous Parquet parser and the shared
  `RecordBatchAnalyzer` used by Parquet-backed batch analysis
- the facade exposes the common parser entry points as top-level re-exports
- the facade no longer owns `robust_csv`

### Phase 4: Heavy Optional Crates

- Database connectors were removed in 0.16. Callers can supply Arrow batches.
- Python bindings have moved to `dataprof-python`, with maturin configured to
   build the extension crate directly.
- In 0.16 the facade calls `dataprof_parquet::ArrowProfiler` directly.
  The incremental and adaptive engines, the memory-mapped reader and
  async HTTP profiling have been removed.
- The remaining `src/` tree has been removed. The published `dataprof` crate
   now builds from `crates/dataprof/src`, with a compact facade and no broad
   compatibility module shell.
- Run hygiene and architectural review of the new crate graph, new repository
   structure, fix any issues, and update documentation to reflect the new
   structure.
- Keep `dataprof` as the stable discovery package and dependency facade.

### Phase 5: Release Story

- Publish a release that is explicitly about usability and packaging, with
   `dataprof` positioned as the compact Rust facade users discover first.
- Document the 0.8 top-level facade through the README, changelog, and public
   API inventory rather than reviving the retired CLI surface or broad module
   shell.
- Keep benchmark results separate from the main README, linked but not
   dominant. The benchmark workflow now runs the quick suite by default on free
   GitHub runners, with the full suite available through manual dispatch, and
   the Pages deploy has a navigable landing page.
- Finish the work started on release.yml. The release workflow now validates
   the workspace, publishes Rust crates in dependency order, builds Python
   wheels, publishes PyPI wheels, and only then makes the GitHub release public.
- Version bump 0.8.0 across workspace crates and README installation snippets.
- Run explicit facade feature checks before release:
   `cargo check --no-default-features`,
   `cargo check --no-default-features --features arrow`,
   `cargo test --test public_api_facade --no-default-features`, and
   `cargo test --test public_api_facade --all-features`.

## What Not To Do Yet

- Do not move every module at once.
- Do not reintroduce the old broad module shell unless a concrete user-facing
   migration need appears.
- Do not make Python wrappers depend on unstable private facade internals.
- Do not add more format support until the existing format boundary is smaller.
- Do not let academic framing be the first thing a practical user sees.

## Near-Term Next Steps

1. Keep tightening the `dataprof-python` split by moving
   Python internals toward owning crates where it is practical.
2. Review the full branch diff against `master`, fix PR-readiness issues, and
   open the release-oriented redesign PR.
