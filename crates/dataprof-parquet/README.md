# dataprof-parquet

The [`dataprof` facade](https://docs.rs/dataprof) handles Parquet files with
`parquet` and remote Parquet with `parquet-async`. For Arrow batches you
already hold, use this crate directly.

Enable this crate's `arrow` feature and add `arrow = "60.1"` to your own
manifest. Cargo can unify versions compatible with `60.1.0`.

```rust
# #[cfg(feature = "arrow")]
use arrow::array::{ArrayRef, Int32Array};
# #[cfg(feature = "arrow")]
use arrow::record_batch::RecordBatch;
# #[cfg(feature = "arrow")]
use dataprof_parquet::RecordBatchAnalyzer;
# #[cfg(feature = "arrow")]
use std::sync::Arc;

# #[cfg(feature = "arrow")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ids: ArrayRef = Arc::new(Int32Array::from(vec![Some(101), None]));
    let batch = RecordBatch::try_from_iter([("customer_id", ids)])?;
    let mut analyzer = RecordBatchAnalyzer::new();
    analyzer.initialize_schema(batch.schema().as_ref())?;
    analyzer.process_batch(&batch)?;
    let columns = analyzer.to_profiles(false, false, None);
    assert_eq!(columns[0].null_count, 1);
    Ok(())
}
# #[cfg(not(feature = "arrow"))]
# fn main() {}
```

[API reference](https://docs.rs/dataprof-parquet)
