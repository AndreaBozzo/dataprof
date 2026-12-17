use std::io::Write;

use dataprof::{
    DataFrameLibrary, DataSource, ExecutionMetadata, FileFormat, ProfileReport, Profiler,
    QualityAnalysisStatus, QualityAssessment, QualityMetrics, QueryEngine, REPORT_SCHEMA_VERSION,
};
use dataprof_core::StreamSourceSystem;
use serde_json::{Value, json};

fn committed_schema() -> Value {
    serde_json::from_str(include_str!(
        "../../docs/schema/profile-report.v1.schema.json"
    ))
    .expect("committed profile report schema must be valid JSON")
}

fn validator(schema: &Value) -> jsonschema::Validator {
    jsonschema::draft202012::options()
        .build(schema)
        .expect("committed profile report schema must compile without remote references")
}

fn assert_valid(schema: &Value, instance: &Value) {
    let errors = validator(schema)
        .iter_errors(instance)
        .map(|error| error.to_string())
        .collect::<Vec<_>>();
    assert!(
        errors.is_empty(),
        "report did not validate against the committed schema:\n{}",
        errors.join("\n")
    );
}

fn minimal_v1_document() -> Value {
    json!({
        "schema_version": REPORT_SCHEMA_VERSION,
        "id": "schema-test",
        "timestamp": "2026-07-30T12:00:00Z",
        "data_source": {
            "type": "file",
            "path": "sample.csv",
            "format": "csv",
            "size_bytes": 12
        },
        "column_profiles": [],
        "execution": {
            "rows_processed": 1,
            "columns_detected": 1,
            "scan_time_ms": 1,
            "error_count": 0,
            "source_exhausted": true,
            "sampling_applied": false
        }
    })
}

#[test]
fn sampled_row_ranges_are_optional_but_have_fixed_pair_shape() {
    let schema = committed_schema();
    let mut document = minimal_v1_document();
    assert_valid(&schema, &document);
    for ranges in [json!([]), json!([[0, 1], [99, 100]])] {
        document["execution"]["sampled_row_ranges"] = ranges;
        assert_valid(&schema, &document);
        let report: ProfileReport = serde_json::from_value(document.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(report).unwrap()["execution"]["sampled_row_ranges"],
            document["execution"]["sampled_row_ranges"],
        );
    }
    for malformed in [
        json!([[0]]),
        json!([[0, 1, 2]]),
        json!([[-1, 2]]),
        json!([[0, "1"]]),
    ] {
        document["execution"]["sampled_row_ranges"] = malformed;
        assert!(!validator(&schema).is_valid(&document));
    }
}

#[test]
fn recovery_events_are_additive_and_validated() {
    let schema = committed_schema();
    let mut document = minimal_v1_document();
    assert_valid(&schema, &document);
    for history in [
        json!([]),
        json!([
            {"kind": "engine_fallback", "attempted": "columnar", "retry": "incremental", "error": "failed"},
            {"kind": "csv_auto_recovery", "attempted": "strict", "retry": "flexible", "error": "ragged row"}
        ]),
    ] {
        document["execution"]["recovery_events"] = history;
        assert_valid(&schema, &document);
        let report: ProfileReport = serde_json::from_value(document.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(report).unwrap()["execution"]["recovery_events"],
            document["execution"]["recovery_events"]
        );
    }
    document["execution"]["recovery_events"][0]["kind"] = json!("unknown");
    assert!(!validator(&schema).is_valid(&document));
    document["execution"]["recovery_events"] = json!([{"kind": "engine_fallback"}]);
    assert!(!validator(&schema).is_valid(&document));
}

#[test]
fn committed_schema_is_current_and_valid_draft_2020_12() {
    let committed = committed_schema();
    let generated = dataprof_runtime::profile_report_schema_document();

    assert_eq!(
        committed, generated,
        "schema drift detected; run `cargo run --example generate_profile_schema`"
    );
    jsonschema::draft202012::meta::validate(&committed)
        .expect("generated document must validate against the Draft 2020-12 meta-schema");
    assert_eq!(
        committed["$schema"],
        "https://json-schema.org/draft/2020-12/schema"
    );
    assert_eq!(
        committed["$id"],
        "https://andreabozzo.github.io/dataprof/schema/profile-report.v1.schema.json"
    );
}

#[test]
fn canonical_json_and_summary_are_real_producers_for_the_v1_union() {
    let report: ProfileReport = serde_json::from_value(minimal_v1_document()).unwrap();
    let canonical = report.to_json().unwrap();
    let canonical_value: Value = serde_json::from_str(&canonical).unwrap();
    assert_eq!(canonical_value, serde_json::to_value(&report).unwrap());
    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    assert_valid(&committed_schema(), &canonical_value);
    assert_valid(&committed_schema(), &summary);
    assert!(canonical_value.get("column_profiles").is_some());
    assert!(canonical_value.get("columns").is_none());
    assert!(summary.get("columns").is_some());
    assert!(summary.get("column_profiles").is_none());
    let restored: ProfileReport = serde_json::from_str(&canonical).unwrap();
    assert_eq!(restored.to_json().unwrap(), canonical);
}

#[test]
fn rust_saves_the_shared_canonical_document() {
    // Python loads and saves this exact artifact too. It includes Unicode,
    // column ordering, historical frequencies, and absent versus empty metrics.
    let expected = include_str!("../fixtures/canonical_report.json").trim_end();
    let report: ProfileReport = serde_json::from_str(expected).unwrap();
    assert_eq!(report.to_json().unwrap(), expected);
    assert_valid(&committed_schema(), &serde_json::to_value(report).unwrap());
}

#[test]
fn canonical_json_sorts_nested_maps_without_reordering_arrays() {
    let mut document = minimal_v1_document();
    document["column_profiles"] = json!([
        {
            "name": "z", "data_type": "Date", "null_count": 0,
            "total_count": 3, "unique_count": 3, "patterns": [],
            "stats": {"DateTime": {
                "min_datetime": "2024-01-01", "max_datetime": "2025-02-02",
                "duration_days": 398.0,
                "year_distribution": {"2025": 1, "2024": 2},
                "month_distribution": {"2": 1, "1": 2},
                "day_of_week_distribution": {"Sunday": 1, "Monday": 2}
            }}
        },
        {
            "name": "a", "data_type": "String", "null_count": 0,
            "total_count": 3, "unique_count": null, "patterns": null, "stats": "None"
        }
    ]);
    let outputs = (0..10)
        .map(|_| {
            let report: ProfileReport = serde_json::from_value(document.clone()).unwrap();
            report.to_json().unwrap()
        })
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        outputs.len(),
        1,
        "randomized HashMaps must not change JSON bytes"
    );
    let emitted: Value = serde_json::from_str(outputs.iter().next().unwrap()).unwrap();
    assert_eq!(emitted["column_profiles"][0]["name"], "z");
    assert_eq!(emitted["column_profiles"][1]["name"], "a");
    assert_eq!(emitted["column_profiles"][0]["patterns"], json!([]));
    assert_eq!(emitted["column_profiles"][1]["patterns"], Value::Null);
}

#[test]
fn schema_references_are_self_contained_and_objects_allow_additive_fields() {
    fn inspect(value: &Value) {
        match value {
            Value::Object(object) => {
                if let Some(reference) = object.get("$ref").and_then(Value::as_str) {
                    assert!(
                        reference.starts_with("#/$defs/"),
                        "external schema reference is not allowed: {reference}"
                    );
                }
                assert_ne!(
                    object.get("additionalProperties"),
                    Some(&Value::Bool(false)),
                    "v1 objects must accept additive fields"
                );
                object.values().for_each(inspect);
            }
            Value::Array(items) => items.iter().for_each(inspect),
            _ => {}
        }
    }

    inspect(&committed_schema());

    let mut additive = minimal_v1_document();
    additive["future_top_level_field"] = json!({"enabled": true});
    additive["data_source"]["future_source_field"] = json!("preserved by newer writers");
    additive["execution"]["future_execution_field"] = json!(42);
    assert_valid(&committed_schema(), &additive);
}

#[test]
fn real_file_entry_paths_produce_schema_valid_reports() {
    let schema = committed_schema();
    let cases = [
        (".csv", "name,amount\nAlice,10\nBob,20\n"),
        (
            ".json",
            r#"[{"name":"Alice","amount":10},{"name":"Bob","amount":20}]"#,
        ),
        (
            ".jsonl",
            "{\"name\":\"Alice\",\"amount\":10}\n{\"name\":\"Bob\",\"amount\":20}\n",
        ),
    ];

    for (suffix, contents) in cases {
        let mut source = tempfile::Builder::new()
            .suffix(suffix)
            .tempfile()
            .expect("create schema test source");
        source
            .write_all(contents.as_bytes())
            .expect("write schema test source");
        source.flush().expect("flush schema test source");

        let report = Profiler::new()
            .analyze_file(source.path())
            .unwrap_or_else(|error| panic!("profile {suffix} source: {error}"));
        let serialized = serde_json::to_value(report).expect("serialize profile report");
        assert_valid(&schema, &serialized);
    }
}

#[cfg(feature = "parquet")]
#[test]
fn parquet_entry_path_produces_a_schema_valid_report() {
    let report = Profiler::new()
        .analyze_file("examples/test_data/sensors.parquet")
        .expect("profile Parquet fixture");
    assert_valid(
        &committed_schema(),
        &serde_json::to_value(report).expect("serialize Parquet report"),
    );
}

#[test]
fn every_data_source_variant_is_schema_valid() {
    let schema = committed_schema();
    let sources = [
        DataSource::Query {
            engine: QueryEngine::Sqlite,
            statement: "select 1".to_string(),
            database: Some("memory".to_string()),
            execution_id: None,
        },
        DataSource::DataFrame {
            name: "frame".to_string(),
            source_library: DataFrameLibrary::Pandas,
            row_count: 1,
            column_count: 1,
            memory_bytes: Some(8),
            columns_declared: Some(false),
        },
        DataSource::Stream {
            topic: "events".to_string(),
            batch_id: "batch-1".to_string(),
            partition: Some(0),
            consumer_group: None,
            source_system: Some(StreamSourceSystem::Kafka),
            format: None,
            session_id: None,
            first_record_at: None,
            last_record_at: None,
            csv_metadata: None,
        },
        // A caller that declares no system records none, and the field is
        // omitted (#1219).
        DataSource::Stream {
            topic: "events".to_string(),
            batch_id: "batch-1".to_string(),
            partition: None,
            consumer_group: None,
            source_system: None,
            format: None,
            session_id: None,
            first_record_at: None,
            last_record_at: None,
            csv_metadata: None,
        },
    ];

    for source in sources {
        let report = ProfileReport::new(source, vec![], ExecutionMetadata::new(1, 0, 1), None);
        assert_valid(
            &schema,
            &serde_json::to_value(report).expect("serialize source report"),
        );
    }
}

#[test]
fn legacy_v1_defaults_validate_and_deserialize() {
    let legacy = minimal_v1_document();
    assert_valid(&committed_schema(), &legacy);

    let report: ProfileReport =
        serde_json::from_value(legacy).expect("legacy v1 report must remain readable");
    assert_eq!(report.execution.ragged_row_count, None);
    assert!(report.semantic_hint_bindings.is_empty());
    // The writer did not record why quality was absent, and nothing in the
    // document can establish it. Saying so beats inventing a reason (#715).
    assert_eq!(report.quality_status, QualityAnalysisStatus::Unrecorded);
}

/// A report saved by an earlier v1 build carries no `quality_status`. The field
/// is additive, so those documents must still validate; declaring it `required`
/// would reject documents this build reads back happily.
#[test]
fn reports_saved_before_quality_status_still_validate() {
    let schema = committed_schema();

    for quality in [
        None,
        Some(QualityAssessment::exact(QualityMetrics::empty())),
    ] {
        let expected = if quality.is_some() {
            QualityAnalysisStatus::Computed
        } else {
            QualityAnalysisStatus::Unrecorded
        };
        let report = ProfileReport::new(
            DataSource::File {
                path: "sample.csv".to_string(),
                format: FileFormat::Csv,
                size_bytes: 12,
                modified_at: None,
                parquet_metadata: None,
                csv_metadata: None,
            },
            vec![],
            ExecutionMetadata::new(1, 0, 1),
            quality,
        );
        let mut document = serde_json::to_value(report).expect("serialize report");
        document
            .as_object_mut()
            .expect("a serialized report is a JSON object")
            .remove("quality_status")
            .expect("this build writes the field");

        assert_valid(&schema, &document);
        let restored: ProfileReport =
            serde_json::from_value(document).expect("pre-0.12 report must remain readable");
        assert_eq!(restored.quality_status, expected);
    }
}

/// A report saved before the accuracy rule units carries neither count. They
/// are additive, so those documents must still validate and read back as 0.
#[test]
fn reports_saved_before_the_accuracy_rule_units_still_validate() {
    let expected = include_str!("../fixtures/canonical_report.json");
    let mut document: Value = serde_json::from_str(expected).unwrap();
    let accuracy = document["quality"]["metrics"]["accuracy"]
        .as_object_mut()
        .expect("the canonical report assesses accuracy");
    for field in ["rule_values_checked", "rule_violating_values"] {
        accuracy
            .remove(field)
            .unwrap_or_else(|| panic!("this build writes {field}"));
    }

    assert_valid(&committed_schema(), &document);
    let restored: ProfileReport =
        serde_json::from_value(document).expect("a pre-0.13 report must remain readable");
    let accuracy = restored.quality.unwrap().metrics.accuracy.unwrap();
    assert_eq!(
        (accuracy.rule_values_checked, accuracy.rule_violating_values),
        (0, 0)
    );
}

#[test]
fn schema_rejects_wrong_versions_missing_fields_bad_enums_and_bad_primitives() {
    let schema = committed_schema();
    let validator = validator(&schema);

    let mut wrong_version = minimal_v1_document();
    wrong_version["schema_version"] = json!(REPORT_SCHEMA_VERSION + 1);
    assert!(!validator.is_valid(&wrong_version));

    let mut missing_required = minimal_v1_document();
    missing_required
        .as_object_mut()
        .expect("object")
        .remove("id");
    assert!(!validator.is_valid(&missing_required));

    let mut bad_enum = minimal_v1_document();
    bad_enum["data_source"]["type"] = json!("socket");
    assert!(!validator.is_valid(&bad_enum));

    let mut bad_primitive = minimal_v1_document();
    bad_primitive["execution"]["rows_processed"] = json!("one");
    assert!(!validator.is_valid(&bad_primitive));
}

#[test]
fn date_lag_days_is_optional_additive_and_rejects_null_or_non_integers() {
    let schema = committed_schema();
    let v = validator(&schema);
    let mut document = minimal_v1_document();
    assert_valid(&schema, &document);

    for valid in [json!({}), json!({"d": 3, "future": -2})] {
        document["date_lag_days"] = valid.clone();
        assert_valid(&schema, &document);
        let report: ProfileReport = serde_json::from_value(document.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(&report).unwrap()["date_lag_days"],
            valid
        );
    }

    for malformed in [
        json!(null),
        json!({"d": "3"}),
        json!({"d": 1.5}),
        json!([3]),
    ] {
        document["date_lag_days"] = malformed;
        assert!(!v.is_valid(&document));
        assert!(serde_json::from_value::<ProfileReport>(document.clone()).is_err());
    }
}

/// The reader refuses `rule_values_checked` without `rule_violating_values`,
/// so the schema does too (#1246).
#[test]
fn schema_and_reader_agree_on_a_missing_violation_count() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("amounts.csv");
    // Enough values for the outlier check, so accuracy is assessed either way.
    let rows: String = (1..=60).map(|n| format!("{n}\n")).collect();
    std::fs::write(&path, format!("amount\n{rows}")).unwrap();
    let validator = validator(&committed_schema());
    // The sign rule checks every value; without it no rule checks any.
    for (ruled, checked) in [(vec!["amount".to_string()], 60), (Vec::new(), 0)] {
        let report = Profiler::new()
            .positive_columns(ruled)
            .analyze_file(&path)
            .unwrap();
        let mut document = serde_json::to_value(&report).unwrap();
        let accuracy = &mut document["quality"]["metrics"]["accuracy"];
        assert_eq!(accuracy["rule_values_checked"], checked);
        accuracy
            .as_object_mut()
            .unwrap()
            .remove("rule_violating_values");
        let read = serde_json::from_value::<ProfileReport>(document.clone());
        assert_eq!(validator.is_valid(&document), checked == 0);
        match read {
            Ok(_) => assert_eq!(checked, 0),
            Err(error) => {
                assert!(checked > 0, "{error}");
                assert!(
                    error
                        .to_string()
                        .contains("missing `rule_violating_values`")
                );
            }
        }
    }
}
