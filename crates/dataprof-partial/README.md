# dataprof-partial

Inspect schema, structure, or row counts. The
[`dataprof` facade](https://docs.rs/dataprof) re-exports these operations.

```rust,no_run
use dataprof_partial::quick_row_count;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let rows = quick_row_count("orders.csv")?;
    println!("{} rows (exact: {})", rows.count, rows.exact);
    Ok(())
}
```

[API reference](https://docs.rs/dataprof-partial)
