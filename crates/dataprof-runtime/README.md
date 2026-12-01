# dataprof-runtime

Build, evaluate, and compare reports. The
[`dataprof` facade](https://docs.rs/dataprof) re-exports common report and
gate types. For direct use of `ReportAssembler`, see [#720](https://github.com/AndreaBozzo/dataprof/issues/720)
for the facade tiers.

```rust
use dataprof_core::{DataSource, ExecutionMetadata, FileFormat};
use dataprof_runtime::ReportAssembler;

let source = DataSource::Bytes {
    name: "empty.csv".into(),
    format: FileFormat::Csv,
    size_bytes: 0,
    csv_metadata: None,
};
let report = ReportAssembler::new(source, ExecutionMetadata::new(0, 0, 0))
    .skip_quality()
    .build();
assert!(report.column_profiles.is_empty());
assert!(report.quality.is_none());
```

## Serialized report contract

`ProfileReport` serialization is versioned apart from the crate release,
through `REPORT_SCHEMA_VERSION`. The
[JSON Schema 2020-12 artifact](https://github.com/AndreaBozzo/dataprof/blob/HEAD/docs/schema/profile-report.v1.schema.json)
describes every supported v1 dialect and is the contract for saved reports
and downstream validators; the
[report schema guide](https://github.com/AndreaBozzo/dataprof/blob/HEAD/docs/schema/README.md)
covers the numeric contract.

[API reference](https://docs.rs/dataprof-runtime)
