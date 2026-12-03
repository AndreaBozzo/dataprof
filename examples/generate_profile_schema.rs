//! Regenerate the committed JSON Schemas: the serialized profile report and
//! the quality gate result.
//!
//! Run from the workspace root:
//!
//! ```text
//! cargo run --example generate_profile_schema
//! ```

use std::fs;
use std::path::PathBuf;

use dataprof_runtime::{
    GATE_RESULT_SCHEMA_VERSION, REPORT_SCHEMA_VERSION, gate_result_schema_document,
    profile_report_schema_document,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("docs")
        .join("schema");
    fs::create_dir_all(&directory)?;
    for (name, document) in [
        (
            format!("profile-report.v{REPORT_SCHEMA_VERSION}"),
            profile_report_schema_document(),
        ),
        (
            format!("gate-result.v{GATE_RESULT_SCHEMA_VERSION}"),
            gate_result_schema_document(),
        ),
    ] {
        let output = directory.join(format!("{name}.schema.json"));
        let mut json = serde_json::to_string_pretty(&document)?;
        json.push('\n');
        fs::write(&output, json)?;
        println!("wrote {}", output.display());
    }
    Ok(())
}
