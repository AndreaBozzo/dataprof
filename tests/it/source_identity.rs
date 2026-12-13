//! A report can record which data it describes (#866).
//!
//! `python/tests/test_source_identity.py` is the Python twin; it covers the
//! `source_version=` keyword on every input route, local-file `modified_at`,
//! and `python -m dataprof.check`.

use std::io::Write;
use std::path::Path;

use dataprof::{
    EngineType, HttpSourceIdentity, ProfileReport, Profiler, QualityPolicy, ReportDelta,
    SourceIdentity, StopCondition,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn independent_sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

fn report() -> ProfileReport {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(b"id\n1\n2\n").unwrap();
    Profiler::new().analyze_file(file.path()).unwrap()
}

fn document(report: &ProfileReport) -> Value {
    serde_json::to_value(report).unwrap()
}

fn expected_mtime_utc(path: &Path) -> String {
    let modified = std::fs::metadata(path).unwrap().modified().unwrap();
    let utc: chrono::DateTime<chrono::Utc> = modified.into();
    utc.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

#[cfg(feature = "parquet")]
fn write_sample_parquet(path: &Path) -> Vec<u8> {
    use std::sync::Arc;

    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    std::fs::write(path, &buffer).unwrap();
    buffer
}

#[test]
fn a_recorded_version_round_trips_through_both_documents() {
    let mut report = report();
    report.source_identity = Some(SourceIdentity::with_version("snapshot 42 "));
    let mut wrong = Vec::new();

    let canonical = document(&report);
    if canonical["source_identity"] != json!({"version": "snapshot 42 "}) {
        wrong.push(format!("to_json: {}", canonical["source_identity"]));
    }
    let restored: ProfileReport = serde_json::from_value(canonical).unwrap();
    if restored.source_identity != report.source_identity {
        wrong.push(format!("reloaded: {:?}", restored.source_identity));
    }
    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    if summary["source_identity"] != json!({"version": "snapshot 42 "}) {
        wrong.push(format!("summary: {}", summary["source_identity"]));
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_recorded_http_identity_round_trips_through_both_documents() {
    let mut report = report();
    let mut identity = SourceIdentity::with_http(HttpSourceIdentity::new(
        Some("\"etag-v1\"".to_string()),
        Some("Wed, 21 Oct 2015 07:28:00 GMT".to_string()),
        true,
    ));
    identity.version = Some("release-7".to_string());
    report.source_identity = Some(identity);

    let expected = json!({
        "version": "release-7",
        "http": {
            "etag": "\"etag-v1\"",
            "last_modified": "Wed, 21 Oct 2015 07:28:00 GMT",
            "pinned": true,
        }
    });
    let mut wrong = Vec::new();

    let canonical = document(&report);
    if canonical["source_identity"] != expected {
        wrong.push(format!("canonical: {}", canonical["source_identity"]));
    }
    let restored: ProfileReport = serde_json::from_value(canonical).unwrap();
    if restored.source_identity != report.source_identity {
        wrong.push(format!("reloaded: {:?}", restored.source_identity));
    }
    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    if summary["source_identity"] != expected {
        wrong.push(format!("summary: {}", summary["source_identity"]));
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A report with no identity recorded (such as a local file with content
/// digest disabled) serializes without the `source_identity` field.
#[test]
fn a_report_without_an_identity_serializes_without_the_field() {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(b"id\n1\n2\n").unwrap();
    let report = Profiler::new()
        .content_digest(false)
        .analyze_file(file.path())
        .unwrap();
    assert_eq!(report.source_identity, None);
    assert!(document(&report).get("source_identity").is_none());
    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    assert!(summary.get("source_identity").is_none());
}

#[test]
fn a_malformed_identity_fails_to_decode() {
    let report = report();
    let mut decoded = Vec::new();
    for value in [
        Value::Null,
        json!("snapshot-42"),
        json!({"version": null}),
        json!({"version": 42}),
        json!({"http": null}),
        json!({"http": "etag"}),
        json!({"http": {}}),
        json!({"http": {"pinned": null}}),
        json!({"http": {"pinned": "true"}}),
        json!({"http": {"pinned": true, "etag": null}}),
        json!({"http": {"pinned": true, "etag": 123}}),
        json!({"http": {"pinned": true, "last_modified": null}}),
        json!({"http": {"pinned": true, "last_modified": 123}}),
        json!({"content_sha256": null}),
        json!({"content_sha256": 123}),
        json!({"content_sha256": "ab"}),
        json!({"content_sha256": "A".repeat(64)}),
        json!({"content_sha256": format!("{}g", "0".repeat(63))}),
    ] {
        let mut document = document(&report);
        document["source_identity"] = value.clone();
        if serde_json::from_value::<ProfileReport>(document).is_ok() {
            decoded.push(value);
        }
    }
    assert!(decoded.is_empty(), "decoded: {decoded:?}");
}

/// A later release may add other kinds of identity; this reader keeps the
/// ones it knows and reads one holding none of them as recording nothing it
/// can name, without failing.
#[test]
fn unknown_identity_members_are_ignored() {
    let report = report();
    let mut document = document(&report);
    document["source_identity"] = json!({"version": "v7", "future_kind": "ab"});
    let restored: ProfileReport = serde_json::from_value(document.clone()).unwrap();
    assert_eq!(
        restored.source_identity,
        Some(SourceIdentity::with_version("v7"))
    );

    document["source_identity"] = json!({
        "http": {
            "etag": "\"v1\"",
            "pinned": true,
            "future_validator": "abc"
        }
    });
    let restored: ProfileReport = serde_json::from_value(document.clone()).unwrap();
    assert_eq!(
        restored.source_identity,
        Some(SourceIdentity::with_http(HttpSourceIdentity::new(
            Some("\"v1\"".to_string()),
            None,
            true,
        )))
    );

    document["source_identity"] = json!({"future_kind": "ab"});
    let restored: ProfileReport = serde_json::from_value(document).unwrap();
    assert_eq!(restored.source_identity, Some(SourceIdentity::default()));
}

#[test]
fn local_file_routes_record_modified_at_and_non_file_routes_record_none() {
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("sample.csv");
    std::fs::write(&csv_path, "id,name\n1,Alice\n2,Bob\n").unwrap();
    let json_path = dir.path().join("sample.json");
    std::fs::write(
        &json_path,
        r#"[{"id":1,"name":"Alice"},{"id":2,"name":"Bob"}]"#,
    )
    .unwrap();
    let jsonl_path = dir.path().join("sample.jsonl");
    std::fs::write(
        &jsonl_path,
        "{\"id\":1,\"name\":\"Alice\"}\n{\"id\":2,\"name\":\"Bob\"}\n",
    )
    .unwrap();

    let csv_mtime = expected_mtime_utc(&csv_path);
    let json_mtime = expected_mtime_utc(&json_path);
    let jsonl_mtime = expected_mtime_utc(&jsonl_path);

    let mut file_routes: Vec<(&str, ProfileReport, String)> = vec![
        (
            "csv direct",
            dataprof_csv::analyze_csv_file(&csv_path, &dataprof_csv::CsvParserConfig::default())
                .unwrap(),
            csv_mtime.clone(),
        ),
        (
            "csv auto",
            Profiler::new().analyze_file(&csv_path).unwrap(),
            csv_mtime.clone(),
        ),
        (
            "csv incremental",
            Profiler::new()
                .engine(EngineType::Incremental)
                .analyze_file(&csv_path)
                .unwrap(),
            csv_mtime.clone(),
        ),
        (
            "json direct",
            dataprof_json::analyze_json_file(
                &json_path,
                &dataprof_json::JsonParserConfig::default(),
            )
            .unwrap(),
            json_mtime.clone(),
        ),
        (
            "json profiler",
            Profiler::new().analyze_file(&json_path).unwrap(),
            json_mtime,
        ),
        (
            "jsonl profiler",
            Profiler::new().analyze_file(&jsonl_path).unwrap(),
            jsonl_mtime,
        ),
    ];

    #[cfg(feature = "arrow")]
    file_routes.push((
        "csv columnar",
        Profiler::new()
            .engine(EngineType::Columnar)
            .analyze_file(&csv_path)
            .unwrap(),
        csv_mtime,
    ));

    #[cfg(feature = "parquet")]
    let _parquet_bytes = {
        let parquet_path = dir.path().join("sample.parquet");
        let bytes = write_sample_parquet(&parquet_path);
        let parquet_mtime = expected_mtime_utc(&parquet_path);
        file_routes.push((
            "parquet direct",
            dataprof::analyze_parquet_with_config(
                &parquet_path,
                &dataprof::ParquetConfig::default(),
            )
            .unwrap(),
            parquet_mtime.clone(),
        ));
        file_routes.push((
            "parquet profiler",
            Profiler::new().analyze_file(&parquet_path).unwrap(),
            parquet_mtime,
        ));
        bytes
    };

    let mut wrong = Vec::new();
    for (route, report, expected) in file_routes {
        if report.data_source.modified_at() != Some(expected.as_str()) {
            wrong.push(format!(
                "{route} modified_at: got {:?}, expected Some({expected:?})",
                report.data_source.modified_at()
            ));
        }
        if route.starts_with("parquet") {
            if report.source_identity.is_some() {
                wrong.push(format!(
                    "{route} source_identity: got {:?}, expected None",
                    report.source_identity
                ));
            }
        } else if report
            .source_identity
            .as_ref()
            .and_then(|id| id.http.as_ref())
            .is_some()
        {
            wrong.push(format!(
                "{route} unexpected http identity: {:?}",
                report.source_identity
            ));
        }
        let doc = document(&report);
        if doc["data_source"]["modified_at"] != json!(expected) {
            wrong.push(format!(
                "{route} json data_source.modified_at: got {}, expected {expected:?}",
                doc["data_source"]["modified_at"]
            ));
        }
        let reloaded: ProfileReport = serde_json::from_value(doc).unwrap();
        if reloaded.data_source.modified_at() != Some(expected.as_str()) {
            wrong.push(format!(
                "{route} reloaded modified_at: got {:?}, expected Some({expected:?})",
                reloaded.data_source.modified_at()
            ));
        }
    }

    // Non-file routes must not fabricate `modified_at` or `http` identity.
    #[cfg(feature = "parquet")]
    {
        let bytes_report = dataprof::analyze_parquet_bytes(
            _parquet_bytes.into(),
            "sample_bytes",
            &dataprof::ParquetConfig::default(),
            None,
            &dataprof::SemanticHints::default(),
        )
        .unwrap();
        if bytes_report.data_source.modified_at().is_some() {
            wrong.push(format!(
                "parquet bytes modified_at: {:?}",
                bytes_report.data_source.modified_at()
            ));
        }
        if bytes_report.source_identity.is_some() {
            wrong.push(format!(
                "parquet bytes source_identity: {:?}",
                bytes_report.source_identity
            ));
        }
        let doc = document(&bytes_report);
        if doc["data_source"].get("modified_at").is_some() {
            wrong.push(format!(
                "parquet bytes json modified_at: {}",
                doc["data_source"]
            ));
        }
    }

    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn changed_mtime_or_http_validator_does_not_move_compare_or_baseline_gate() {
    let dir = tempfile::tempdir().unwrap();
    let path_a = dir.path().join("a.csv");
    let path_b = dir.path().join("b.csv");
    let csv = "id,amount\n1,10\n2,20\n3,30\n";
    std::fs::write(&path_a, csv).unwrap();
    std::fs::write(&path_b, csv).unwrap();

    let mut report_a = Profiler::new().analyze_file(&path_a).unwrap();
    let mut report_b = Profiler::new().analyze_file(&path_b).unwrap();

    // Force distinct modified_at and distinct HTTP validators on identical data.
    if let dataprof::DataSource::File { modified_at, .. } = &mut report_a.data_source {
        *modified_at = Some("2025-01-01T00:00:00Z".to_string());
    }
    if let dataprof::DataSource::File { modified_at, .. } = &mut report_b.data_source {
        *modified_at = Some("2026-12-01T12:34:56Z".to_string());
    }
    let mut id_a = SourceIdentity::with_http(HttpSourceIdentity::new(
        Some("\"etag-a\"".to_string()),
        Some("Mon, 01 Jan 2025 00:00:00 GMT".to_string()),
        true,
    ));
    id_a.content_sha256 = Some("a".repeat(64));
    let mut id_b = SourceIdentity::with_http(HttpSourceIdentity::new(
        Some("\"etag-b\"".to_string()),
        Some("Tue, 01 Dec 2026 12:34:56 GMT".to_string()),
        false,
    ));
    id_b.content_sha256 = Some("b".repeat(64));
    report_a.source_identity = Some(id_a);
    report_b.source_identity = Some(id_b);

    let delta = ReportDelta::between(&report_a, &report_b);
    let delta_json = serde_json::to_value(&delta).unwrap();
    let mut wrong = Vec::new();
    if delta_json["quality_score"]["abs"] != json!(0.0) {
        wrong.push(format!(
            "delta quality_score.abs: {}",
            delta_json["quality_score"]["abs"]
        ));
    }
    if delta_json["schema"]["added"] != json!([]) || delta_json["schema"]["removed"] != json!([]) {
        wrong.push(format!("delta schema: {}", delta_json["schema"]));
    }
    if delta_json["metric_semantics"]["comparable"] != json!(true) {
        wrong.push(format!(
            "delta metric_semantics: {}",
            delta_json["metric_semantics"]
        ));
    }
    for (name, change) in delta_json["dimensions"].as_object().unwrap() {
        if !change["a"].is_null() && change["abs"] != json!(0.0) {
            wrong.push(format!("delta dimension {name}: {}", change["abs"]));
        }
    }
    if delta_json["reports"]["a"]["source_identity"]["http"]["etag"] != json!("\"etag-a\"") {
        wrong.push(format!(
            "delta reports.a.source_identity: {}",
            delta_json["reports"]["a"]["source_identity"]
        ));
    }
    if delta_json["reports"]["b"]["source_identity"]["http"]["etag"] != json!("\"etag-b\"") {
        wrong.push(format!(
            "delta reports.b.source_identity: {}",
            delta_json["reports"]["b"]["source_identity"]
        ));
    }

    let gate = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_row_count_drop(0.0)
        .forbid_removed_columns()
        .forbid_added_columns()
        .evaluate_against(&report_b, &dataprof::ReportSide::from_report(&report_a))
        .unwrap();
    if gate.verdict != dataprof::Verdict::Pass {
        wrong.push(format!("baseline gate verdict: {:?}", gate.verdict));
    }
    if gate.source_identity != report_b.source_identity {
        wrong.push(format!("gate source_identity: {:?}", gate.source_identity));
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn local_file_routes_record_content_sha256_and_withhold_when_stopped_or_disabled() {
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("data.csv");
    let csv_bytes = b"id,name,score\n1,Alice,10.5\n2,Bob,20.0\n3,Carol,30.25\n";
    std::fs::write(&csv_path, csv_bytes).unwrap();
    let json_path = dir.path().join("data.json");
    let json_bytes = br#"[{"id":1,"name":"Alice"},{"id":2,"name":"Bob"},{"id":3,"name":"Carol"}]"#;
    std::fs::write(&json_path, json_bytes).unwrap();
    let jsonl_path = dir.path().join("data.jsonl");
    let jsonl_bytes = b"{\"id\":1,\"name\":\"Alice\"}\n{\"id\":2,\"name\":\"Bob\"}\n{\"id\":3,\"name\":\"Carol\"}\n";
    std::fs::write(&jsonl_path, jsonl_bytes).unwrap();
    // Fault partway through a JSON array in Skip mode leaves remainder unread.
    let fault_json_path = dir.path().join("fault.json");
    std::fs::write(&fault_json_path, br#"[{"id":1}, bad, {"id":3}]"#).unwrap();

    let csv_sha = independent_sha256(csv_bytes);
    let json_sha = independent_sha256(json_bytes);
    let jsonl_sha = independent_sha256(jsonl_bytes);

    let mut cases: Vec<(&str, ProfileReport, Option<String>)> = vec![
        (
            "csv direct",
            dataprof_csv::analyze_csv_file(&csv_path, &dataprof_csv::CsvParserConfig::default())
                .unwrap(),
            Some(csv_sha.clone()),
        ),
        (
            "csv direct disabled",
            dataprof_csv::analyze_csv_file(
                &csv_path,
                &dataprof_csv::CsvParserConfig::default().with_content_digest(false),
            )
            .unwrap(),
            None,
        ),
        (
            "csv direct max_rows",
            dataprof_csv::analyze_csv_file(
                &csv_path,
                &dataprof_csv::CsvParserConfig::default().max_rows(Some(1)),
            )
            .unwrap(),
            None,
        ),
        (
            "csv auto",
            Profiler::new().analyze_file(&csv_path).unwrap(),
            Some(csv_sha.clone()),
        ),
        (
            "csv incremental",
            Profiler::new()
                .engine(EngineType::Incremental)
                .analyze_file(&csv_path)
                .unwrap(),
            Some(csv_sha.clone()),
        ),
        (
            "csv incremental disabled",
            Profiler::new()
                .engine(EngineType::Incremental)
                .content_digest(false)
                .analyze_file(&csv_path)
                .unwrap(),
            None,
        ),
        (
            // The engine's own setting stays on; the CSV configuration's
            // opt-out alone must still withhold the digest.
            "csv incremental engine, csv config disabled",
            dataprof_engines::streaming::IncrementalProfiler::new()
                .csv_config(dataprof_csv::CsvParserConfig::default().with_content_digest(false))
                .analyze_file(&csv_path)
                .unwrap(),
            None,
        ),
        (
            "csv incremental max_rows",
            Profiler::new()
                .engine(EngineType::Incremental)
                .stop_when(StopCondition::MaxRows(1))
                .analyze_file(&csv_path)
                .unwrap(),
            None,
        ),
        (
            "csv incremental max_bytes",
            Profiler::new()
                .engine(EngineType::Incremental)
                .stop_when(StopCondition::MaxBytes(18))
                .analyze_file(&csv_path)
                .unwrap(),
            None,
        ),
        (
            "json direct",
            dataprof_json::analyze_json_file(
                &json_path,
                &dataprof_json::JsonParserConfig::default(),
            )
            .unwrap(),
            Some(json_sha.clone()),
        ),
        (
            "json profiler",
            Profiler::new().analyze_file(&json_path).unwrap(),
            Some(json_sha.clone()),
        ),
        (
            "json disabled",
            Profiler::new()
                .content_digest(false)
                .analyze_file(&json_path)
                .unwrap(),
            None,
        ),
        (
            "json max_rows",
            Profiler::new()
                .stop_when(StopCondition::MaxRows(1))
                .analyze_file(&json_path)
                .unwrap(),
            None,
        ),
        (
            "json fault unread remainder",
            Profiler::new().analyze_file(&fault_json_path).unwrap(),
            None,
        ),
        (
            "jsonl profiler",
            Profiler::new().analyze_file(&jsonl_path).unwrap(),
            Some(jsonl_sha.clone()),
        ),
        (
            "jsonl max_rows",
            Profiler::new()
                .stop_when(StopCondition::MaxRows(1))
                .analyze_file(&jsonl_path)
                .unwrap(),
            None,
        ),
        (
            "analyze_source file",
            Profiler::new()
                .analyze_source(&dataprof::DataSource::File {
                    path: csv_path.display().to_string(),
                    format: dataprof::FileFormat::Csv,
                    size_bytes: csv_bytes.len() as u64,
                    modified_at: None,
                    parquet_metadata: None,
                    csv_metadata: None,
                })
                .unwrap(),
            Some(csv_sha.clone()),
        ),
    ];

    #[cfg(feature = "arrow")]
    {
        cases.push((
            "csv columnar",
            Profiler::new()
                .engine(EngineType::Columnar)
                .analyze_file(&csv_path)
                .unwrap(),
            Some(csv_sha.clone()),
        ));
        cases.push((
            "csv columnar disabled",
            Profiler::new()
                .engine(EngineType::Columnar)
                .content_digest(false)
                .analyze_file(&csv_path)
                .unwrap(),
            None,
        ));
        cases.push((
            "csv columnar engine, csv config disabled",
            dataprof_parquet::ArrowProfiler::new()
                .csv_config(dataprof_csv::CsvParserConfig::default().with_content_digest(false))
                .analyze_csv_file(&csv_path)
                .unwrap(),
            None,
        ));
        cases.push((
            "csv columnar max_rows",
            Profiler::new()
                .engine(EngineType::Columnar)
                .stop_when(StopCondition::MaxRows(1))
                .analyze_file(&csv_path)
                .unwrap(),
            None,
        ));
    }

    let mut wrong = Vec::new();
    for (route, report, expected) in cases {
        let got = report
            .source_identity
            .as_ref()
            .and_then(|id| id.content_sha256.clone());
        if got != expected {
            wrong.push((
                route,
                "report.source_identity.content_sha256",
                format!("got {got:?}, expected {expected:?}"),
            ));
        }
        let doc = document(&report);
        let json_got = doc
            .get("source_identity")
            .and_then(|id| id.get("content_sha256"))
            .and_then(Value::as_str)
            .map(str::to_string);
        if json_got != expected {
            wrong.push((
                route,
                "json.source_identity.content_sha256",
                format!("got {json_got:?}, expected {expected:?}"),
            ));
        }
        let reloaded: ProfileReport = serde_json::from_value(doc).unwrap();
        let reloaded_got = reloaded
            .source_identity
            .as_ref()
            .and_then(|id| id.content_sha256.clone());
        if reloaded_got != expected {
            wrong.push((
                route,
                "reloaded.source_identity.content_sha256",
                format!("got {reloaded_got:?}, expected {expected:?}"),
            ));
        }
        let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        let summary_got = summary
            .get("source_identity")
            .and_then(|id| id.get("content_sha256"))
            .and_then(Value::as_str)
            .map(str::to_string);
        if summary_got != expected {
            wrong.push((
                route,
                "summary.source_identity.content_sha256",
                format!("got {summary_got:?}, expected {expected:?}"),
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[cfg(feature = "parquet")]
#[test]
fn parquet_content_digest_is_opt_in_and_hashes_raw_on_disk_bytes() {
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::{Compression, GzipLevel};
    use parquet::file::properties::WriterProperties;

    let dir = tempfile::tempdir().unwrap();
    let pq_path = dir.path().join("gzip_compressed.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("city", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(StringArray::from(vec![
                Some("Rome"),
                Some("Milan"),
                None,
                Some("Turin"),
            ])),
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::GZIP(GzipLevel::default()))
        .build();
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    std::fs::write(&pq_path, &buffer).unwrap();

    let expected_sha = independent_sha256(&buffer);
    let mut wrong = Vec::new();

    for (route, report, expected) in [
        (
            "parquet default",
            Profiler::new().analyze_file(&pq_path).unwrap(),
            None,
        ),
        (
            "parquet direct default",
            dataprof::analyze_parquet_with_config(&pq_path, &dataprof::ParquetConfig::default())
                .unwrap(),
            None,
        ),
        (
            "parquet opt-in",
            Profiler::new()
                .content_digest(true)
                .analyze_file(&pq_path)
                .unwrap(),
            Some(expected_sha.clone()),
        ),
        (
            "parquet direct opt-in",
            dataprof::analyze_parquet_with_config(
                &pq_path,
                &dataprof::ParquetConfig::default().with_content_digest(true),
            )
            .unwrap(),
            Some(expected_sha.clone()),
        ),
        (
            "parquet opt-in projected + sampled",
            Profiler::new()
                .columns(vec!["id".to_string()])
                .stop_when(StopCondition::MaxRows(2))
                .content_digest(true)
                .analyze_file(&pq_path)
                .unwrap(),
            Some(expected_sha.clone()),
        ),
    ] {
        let got = report
            .source_identity
            .as_ref()
            .and_then(|id| id.content_sha256.clone());
        if got != expected {
            wrong.push((
                route,
                "content_sha256",
                format!("got {got:?}, expected {expected:?}"),
            ));
        }
    }

    // In-memory Parquet bytes stay absent even with content_digest(true).
    #[cfg(feature = "parquet")]
    {
        let bytes_report = dataprof::analyze_parquet_bytes(
            buffer.into(),
            "mem_pq",
            &dataprof::ParquetConfig::default().with_content_digest(true),
            None,
            &dataprof::SemanticHints::default(),
        )
        .unwrap();
        if bytes_report.source_identity.is_some() {
            wrong.push((
                "parquet bytes",
                "source_identity",
                format!("got {:?}", bytes_report.source_identity),
            ));
        }
    }

    // If the file changes size/mtime during the hash read, no digest is emitted.
    let mut_path = dir.path().join("mutated.parquet");
    std::fs::copy(&pq_path, &mut_path).unwrap();
    let meta = std::fs::metadata(&mut_path).unwrap();
    let changed = dataprof_core::content_digest::hash_file_if_unchanged_with_hook(
        &mut_path,
        meta.len(),
        meta.modified().ok(),
        || {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&mut_path)
                .unwrap();
            f.write_all(b"tail").unwrap();
            f.flush().unwrap();
        },
    )
    .unwrap();
    if changed.is_some() {
        wrong.push((
            "parquet mutated mid-read",
            "hash_file_if_unchanged",
            format!("got {changed:?}, expected None"),
        ));
    }

    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn rust_profiler_source_version_records_and_validates() {
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("ver.csv");
    let csv_bytes = b"id\n1\n2\n";
    std::fs::write(&csv_path, csv_bytes).unwrap();
    let expected_sha = independent_sha256(csv_bytes);

    let report = Profiler::new()
        .source_version("release-2026-12 ")
        .analyze_file(&csv_path)
        .unwrap();
    let id = report
        .source_identity
        .as_ref()
        .expect("source_identity should be set");
    assert_eq!(id.version.as_deref(), Some("release-2026-12 "));
    assert_eq!(id.content_sha256.as_deref(), Some(expected_sha.as_str()));

    for empty in ["", "   \t\n"] {
        let err = Profiler::new()
            .source_version(empty)
            .analyze_file(dir.path().join("missing_should_fail_before_open.csv"))
            .unwrap_err();
        assert!(
            matches!(
                err,
                dataprof::DataProfilerError::InvalidConfiguration { .. }
            ),
            "expected InvalidConfiguration for {empty:?}, got {err:?}"
        );
    }
}

#[test]
fn arrow_c_stream_batch_all_and_legacy_batch_zero_both_load() {
    let base = report();
    let mut wrong = Vec::new();
    for (batch_id, expected_label) in [
        ("all", "arrow_c_stream[arrow_stream]-batch:all"),
        ("0", "arrow_c_stream[arrow_stream]-batch:0"),
    ] {
        let mut doc = document(&base);
        doc["data_source"] = json!({
            "type": "stream",
            "topic": "arrow_stream",
            "batch_id": batch_id,
            "source_system": "arrow_c_stream",
            "format": "arrow",
        });
        let loaded: ProfileReport = serde_json::from_value(doc).unwrap();
        let label = loaded.data_source.identifier();
        if label != expected_label {
            wrong.push((batch_id, label, expected_label.to_string()));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
