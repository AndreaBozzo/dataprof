# dataprof-engines

The columnar CSV engine. Most callers use `Profiler` from the
[`dataprof` facade](https://docs.rs/dataprof), which runs it for every
synchronous CSV file.

```rust,no_run
# #[cfg(feature = "arrow")]
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use dataprof_engines::columnar::ArrowProfiler;
use std::path::Path;

let report = ArrowProfiler::new().analyze_csv_file(Path::new("orders.csv"))?;
println!("Rows read: {}", report.execution.rows_processed);
# Ok(())
# }
# #[cfg(not(feature = "arrow"))]
# fn main() {}
```

[API reference](https://docs.rs/dataprof-engines)
