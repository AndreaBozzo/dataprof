# dataprof-csv

Parse CSV from a reader or file. Use the
[`dataprof` facade](https://docs.rs/dataprof) for high-level file profiling.

```rust
use dataprof_csv::{CsvParserConfig, analyze_csv_from_reader};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let csv = b"id,city\n1,Rome\n2,\n";
    let (columns, _stats, rows, headers) =
        analyze_csv_from_reader(&csv[..], &CsvParserConfig::default())?;
    assert_eq!(headers, ["id", "city"]);
    assert_eq!(rows, 2);
    assert_eq!(columns[1].null_count, 1);
    Ok(())
}
```

[API reference](https://docs.rs/dataprof-csv)
