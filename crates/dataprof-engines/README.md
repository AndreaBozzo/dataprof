# dataprof-engines

Incremental, adaptive, and async execution engines. Most callers use
`Profiler` from the [`dataprof` facade](https://docs.rs/dataprof).

```rust,no_run
use dataprof_engines::streaming::IncrementalProfiler;
use std::path::Path;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let report = IncrementalProfiler::new().analyze_file(Path::new("orders.csv"))?;
    println!("Rows read: {}", report.execution.rows_processed);
    Ok(())
}
```

[API reference](https://docs.rs/dataprof-engines)
