# dataprof

`dataprof` is a local, deterministic data profiling and quality assessment
library for Rust. It reports column types, missing values, distributions, and
quality metrics. The project ships Rust libraries and Python wheels, with no
standalone CLI binary. Data transformation, cleaning, and movement stay with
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

## Embed dataprof

For CSV, JSON, or JSONL buffers and async readers, enable `async-streaming`
and use `Profiler::profile_stream`. For Arrow batches, use
`dataprof_parquet::RecordBatchAnalyzer` with that crate's `arrow` feature.
The [Rust guide and API reference](https://docs.rs/dataprof/latest/dataprof/)
cover feature selection, synchronous readers, query results, and report
comparison.
