//! Samples of repeated keys leave out columns that look sensitive (#1154,
//! design decision 3), on every route and in the gate result.

use dataprof::{FileFormat, MetricPack, ProfileReport, Profiler, QualityPolicy};
use serde_json::{Value, json};

fn read(key: &[&str], text: &str, format: FileFormat) -> ProfileReport {
    let key = key.iter().map(ToString::to_string).collect();
    Profiler::new()
        .unique_keys(vec![key])
        .analyze_bytes(text.as_bytes().to_vec(), format, "rows")
        .unwrap()
}

fn entry(report: &ProfileReport) -> Value {
    serde_json::to_value(report).unwrap()["composite_keys"][0].clone()
}

const CSV: &str = "country,email\nIT,leaky-a@example.com\nIT,leaky-a@example.com\n\
                   FR,leaky-b@example.com\nFR,leaky-b@example.com\n";

#[test]
fn a_sensitive_column_withholds_the_samples_on_every_route() {
    let rows = [
        ("IT", "leaky-a@example.com"),
        ("IT", "leaky-a@example.com"),
        ("FR", "leaky-b@example.com"),
        ("FR", "leaky-b@example.com"),
    ]
    .map(|(country, email)| json!({"country": country, "email": email}).to_string());
    let key = ["country", "email"];
    let schema_only = Profiler::new()
        .unique_keys(vec![key.map(String::from).to_vec()])
        .metric_packs(vec![MetricPack::Schema])
        .analyze_bytes(CSV.as_bytes().to_vec(), FileFormat::Csv, "rows")
        .unwrap();
    for (route, report) in [
        ("csv", read(&key, CSV, FileFormat::Csv)),
        ("no patterns pack", schema_only),
        ("jsonl", read(&key, &rows.join("\n"), FileFormat::Jsonl)),
        (
            "json",
            read(&key, &format!("[{}]", rows.join(",")), FileFormat::Json),
        ),
    ] {
        let found = entry(&report);
        assert_eq!(found["sample_repeated_keys"], json!([]), "{route}");
        assert_eq!(
            found["samples_withheld"],
            json!({"column": "email", "reason": "Email"}),
            "{route}"
        );
        assert_eq!(found["repeated_rows"], 2, "{route}");
        let result = QualityPolicy::new()
            .unique_keys([key])
            .evaluate(&report)
            .unwrap();
        let result = serde_json::to_string(&result).unwrap();
        assert!(result.contains(r#""samples_withheld":{"column":"email""#));
        for text in [
            result,
            serde_json::to_string(&report.composite_keys).unwrap(),
            report.summary_json().unwrap(),
        ] {
            assert!(!text.contains("leaky"), "{route}: {text}");
        }
    }
}

#[test]
fn the_rows_and_the_sampled_values_are_both_read() {
    // Most rows hold emails, and the only repeated key does not.
    let mostly = "k\nplain\nplain\na@example.com\nb@example.com\nc@example.com\n";
    // Few rows hold emails, and every repeated key does.
    let few = "k\na@example.com\na@example.com\np1\np2\np3\np4\np5\np6\np7\np8\np9\n";
    for (name, csv) in [("rows", mostly), ("sampled values", few)] {
        let found = entry(&read(&["k"], csv, FileFormat::Csv));
        assert_eq!(found["samples_withheld"]["reason"], "Email", "{name}");
    }
}

#[test]
fn other_samples_and_saved_reports_are_unchanged() {
    let plain = read(&["k"], "k\nx\nx\ny\n", FileFormat::Csv);
    let found = entry(&plain);
    assert_eq!(found["sample_repeated_keys"], json!([["x"]]));
    assert!(found.get("samples_withheld").is_none());
    // Without a repeat there is no sample to withhold.
    let unique = read(&["k"], "k\na@example.com\nb@example.com\n", FileFormat::Csv);
    assert!(entry(&unique).get("samples_withheld").is_none());

    let withheld = read(&["country", "email"], CSV, FileFormat::Csv);
    for report in [plain, withheld] {
        let saved = report.to_json().unwrap();
        let reloaded: ProfileReport = serde_json::from_str(&saved).unwrap();
        assert_eq!(reloaded.to_json().unwrap(), saved);
    }
}
