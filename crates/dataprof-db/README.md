# dataprof-db

Profile SQL query results. Enable `postgres`, `mysql`, or `sqlite` to connect,
or use the database API on the [`dataprof` facade](https://docs.rs/dataprof).

This example uses `sqlite` and an existing database with an `orders` table.
Add `tokio` with `rt` and `macros` if you use this runtime setup.

```rust,no_run
# #[cfg(feature = "sqlite")]
use dataprof_db::{DatabaseConfig, analyze_database};

# #[cfg(feature = "sqlite")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = DatabaseConfig {
        connection_string: "sqlite://orders.db".into(),
        ..Default::default()
    };
    let report = analyze_database(config, "SELECT customer_id FROM orders", true, None).await?;
    println!("Rows read: {}", report.execution.rows_processed);
    Ok(())
}
# #[cfg(not(feature = "sqlite"))]
# fn main() {}
```

[API reference](https://docs.rs/dataprof-db)
