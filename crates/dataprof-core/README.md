# dataprof-core

Shared options, source metadata, profile types, and errors. The
[`dataprof` facade](https://docs.rs/dataprof) re-exports the common types.

```rust
use dataprof_core::validate_unique_column_names;

let names = ["customer_id".into(), "customer_id".into()];
let error = validate_unique_column_names(&names, "orders header").unwrap_err();
assert_eq!(error.category(), "duplicate_column_name");
```

[API reference](https://docs.rs/dataprof-core)
