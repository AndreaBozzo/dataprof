# dataprof

`dataprof` is a local, deterministic data profiling and quality assessment
library for Rust. It reports column types, missing values, distributions, and
quality metrics, and `QualityPolicy` checks a report against rules and a saved
baseline. A check its evidence cannot decide, such as one on an estimated count
or, under the default full-source scope, over rows that were not read, is
reported as undecided. The project ships Rust libraries and Python wheels, with
no standalone CLI binary. Data transformation, cleaning, and movement stay with
the caller.

Add it with `cargo add dataprof` on Rust 1.96 or later. CSV, JSON, and JSONL
work with default features disabled. Defaults add Parquet and the Arrow-backed
CSV engine.

```rust,no_run
use dataprof::{Profiler, QualityPolicy, Verdict};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let report = Profiler::new().analyze_file("orders.csv")?;
    let result = QualityPolicy::new()
        .require_columns(["customer_id"])
        .max_null_count("customer_id", 0)
        .evaluate(&report)?;
    match result.verdict {
        Verdict::Pass => println!("pass"),
        Verdict::Fail => eprintln!("{} violated checks", result.violations().count()),
        Verdict::Inconclusive => eprintln!("{} unevaluated checks", result.unevaluated().count()),
        _ => eprintln!("unrecognized verdict"),
    }
    Ok(())
}
```

## Cargo features

| Facade feature | Enables | Pulls in |
| --- | --- | --- |
| `default` | Local Parquet and the Arrow-backed CSV engine | `parquet`, which enables `arrow` |
| `arrow` | Columnar CSV engine and conversion from Arrow errors | Arrow 60.1-compatible crates and the Arrow support in `dataprof-parquet`, `dataprof-core`, and `dataprof-engines` |
| `parquet` | Local Parquet files and Parquet buffers | `arrow`, Parquet 60.1-compatible crates, `bytes`, and Parquet support in the engines and partial analysis |
| `async-streaming` | Async profiling from streams, files, and URLs | `tokio/full`, `bytes`, `async-trait`, and `reqwest` with streaming and Rustls, even for an in-memory CSV |
| `parquet-async` | Parquet over HTTP Range requests | `parquet`, `async-streaming`, and Parquet's async reader |
| `database` | Database configuration and query analysis | `dataprof-db`, `tokio/full`, and database error support in `dataprof-core`. Choose a backend to connect |
| `postgres` | PostgreSQL queries | `database`, `tokio/full`, and SQLx's PostgreSQL backend |
| `mysql` | MySQL and MariaDB queries | `database`, `tokio/full`, and SQLx's MySQL backend |
| `sqlite` | SQLite queries | `database`, `tokio/full`, and SQLx's SQLite backend |
| `all-db` | All three database backends | `postgres`, `mysql`, and `sqlite` |

## Embed dataprof

For CSV, JSON, or JSONL buffers and async readers, enable `async-streaming`
and use `Profiler::profile_stream`. For Arrow batches, use
`dataprof_parquet::RecordBatchAnalyzer` with that crate's `arrow` feature.
The [Rust guide and API reference](https://docs.rs/dataprof/latest/dataprof/)
cover feature selection, synchronous readers, query results, and report
comparison.
