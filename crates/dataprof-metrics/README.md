# dataprof-metrics

Compute column statistics, patterns, and quality metrics. The
[`dataprof` facade](https://docs.rs/dataprof) re-exports the common results
and helpers. This crate's `arrow` feature adds Arrow-specific metric helpers.

```rust
use dataprof_metrics::analyze_column;

let values = ["Rome".into(), "".into(), "Milan".into()];
let column = analyze_column("city", &values);
assert_eq!(column.total_count, 3);
assert_eq!(column.null_count, 1);
```

[API reference](https://docs.rs/dataprof-metrics)
