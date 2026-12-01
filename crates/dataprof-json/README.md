# dataprof-json

Scan or profile JSON and JSON Lines. Use the
[`dataprof` facade](https://docs.rs/dataprof) for high-level file profiling.

```rust
use dataprof_json::{JsonParserConfig, analyze_json_from_reader};
use std::io::Cursor;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let jsonl = "{\"id\":1,\"city\":\"Rome\"}\n{\"id\":2,\"city\":\"Milan\"}\n";
    let (columns, _stats, rows, malformed_lines, _format) =
        analyze_json_from_reader(Cursor::new(jsonl), &JsonParserConfig::jsonl())?;
    assert_eq!(rows, 2);
    assert_eq!(malformed_lines, 0);
    assert_eq!(columns[0].name, "id");
    Ok(())
}
```

[API reference](https://docs.rs/dataprof-json)
