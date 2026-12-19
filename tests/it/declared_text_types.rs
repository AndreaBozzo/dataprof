//! A column its source declares as text is typed numeric only when every value
//! is a number (#1551). Input that declares no types keeps the 80% rule.

use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, RecordBatch, StringArray};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use dataprof::{
    AnalysisOptions, ColumnProfile, DataProfilerError, DataType, IsoQualityConfig,
    MetricsCalculator, MetricsRequest, Profiler, QualityDimension,
};
use dataprof_core::NativeType;
use dataprof_metrics::analyze_declared_column;
use parquet::arrow::ArrowWriter;
use tempfile::NamedTempFile;

/// The issue's column: numeric identifiers and a few that are not.
fn identifiers() -> Vec<String> {
    let mut values: Vec<String> = (0..1000).map(|i| (30_000_000 + i).to_string()).collect();
    values.extend((0..9).map(|i| format!("PMC123{i}")));
    values.push("n/a-x".to_string());
    values
}

/// Two batches, so a value that is not a number may come after a first batch
/// of numbers alone.
fn batches(name: &str, values: &[String], encoding: &ArrowDataType) -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![Field::new(name, encoding.clone(), true)]));
    values
        .chunks(values.len().div_ceil(2))
        .map(|chunk| {
            let text: ArrayRef = Arc::new(StringArray::from_iter_values(chunk));
            let column = arrow::compute::cast(&text, encoding).unwrap();
            RecordBatch::try_new(schema.clone(), vec![column]).unwrap()
        })
        .collect()
}

fn only_column(report: dataprof::ProfileReport) -> ColumnProfile {
    report.column_profiles.into_iter().next().unwrap()
}

/// The column over every route that carries a declared text type.
fn declared(name: &str, values: &[String]) -> Vec<(String, ColumnProfile)> {
    let dictionary = ArrowDataType::Dictionary(
        Box::new(ArrowDataType::Int32),
        Box::new(ArrowDataType::Utf8),
    );
    let mut found = Vec::new();
    for encoding in [
        ArrowDataType::Utf8,
        ArrowDataType::LargeUtf8,
        ArrowDataType::Utf8View,
        dictionary,
    ] {
        let batches = batches(name, values, &encoding);
        let schema = batches[0].schema();

        let file = NamedTempFile::with_suffix(".parquet").unwrap();
        let mut writer =
            ArrowWriter::try_new(file.reopen().unwrap(), schema.clone(), None).unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        writer.close().unwrap();
        let report = Profiler::new().analyze_file(file.path()).unwrap();
        found.push((format!("parquet {encoding}"), only_column(report)));

        let source = batches.into_iter().map(Ok::<_, DataProfilerError>);
        let report = Profiler::new()
            .analyze_batches(schema, source, "t")
            .unwrap();
        found.push((format!("batches {encoding}"), only_column(report)));
    }
    let options = AnalysisOptions::default();
    let text = NativeType::new(NativeType::POSTGRESQL, "TEXT");
    let column = analyze_declared_column(name, values, &options, Some(text));
    found.push(("postgresql TEXT".to_string(), column));
    found
}

fn assert_typed(values: &[String], expected: DataType, invalid: Option<usize>) {
    let wrong: Vec<String> = declared("v", values)
        .into_iter()
        .filter(|(_, c)| c.data_type != expected || c.invalid_count != invalid)
        .map(|(route, c)| format!("{route}: {:?}, invalid {:?}", c.data_type, c.invalid_count))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| v.to_string()).collect()
}

#[test]
fn one_value_that_is_not_a_number_keeps_declared_text_as_text() {
    assert_typed(&identifiers(), DataType::String, None);
    let mut one = vec!["12".to_string(); 99];
    one.push("x".to_string());
    assert_typed(&one, DataType::String, None);
}

/// Guards against over-correction: #647 types numbers stored as text.
#[test]
fn declared_text_of_numbers_alone_is_still_numeric() {
    assert_typed(&strings(&["1", "2", "", "N/A"]), DataType::Integer, Some(0));
    assert_typed(&strings(&["1", "2.5", "3"]), DataType::Float, Some(0));
    // A non-finite token is a number written out, and unusable.
    assert_typed(&strings(&["1", "2", "inf"]), DataType::Float, Some(1));
}

/// Guards against over-correction: CSV declares nothing, and neither does a
/// pandas `object` column.
#[test]
fn undeclared_text_keeps_the_share_rule() {
    let values = identifiers();
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    write!(file, "v\n{}\n", values.join("\n")).unwrap();
    let csv = only_column(Profiler::new().analyze_file(file.path()).unwrap());
    let options = AnalysisOptions::default();
    let object = NativeType::new(NativeType::PANDAS, "object");
    let object = analyze_declared_column("v", &values, &options, Some(object));
    for column in [csv, object] {
        assert_eq!(
            column.data_type,
            DataType::Float,
            "{:?}",
            column.native_type
        );
        assert_eq!(column.invalid_count, Some(10));
    }
}

/// `delivery_time` names a date, and a text column so named is scored against
/// dates unless it is mostly numbers: staying text must not take a column of
/// minutes from 99 to 0.
#[test]
fn a_date_named_column_of_numbers_keeps_its_consistency() {
    let mut values = vec!["45".to_string(); 99];
    values.push("pending".to_string());
    let expected = Some(99.0);

    let batches = batches("delivery_time", &values, &ArrowDataType::Utf8);
    let schema = batches[0].schema();
    assert_eq!(batches[0].column(0).as_string::<i32>().value(0), "45");
    let source = batches.into_iter().map(Ok::<_, DataProfilerError>);
    let report = Profiler::new()
        .analyze_batches(schema, source, "t")
        .unwrap();
    assert_eq!(report.column_profiles[0].data_type, DataType::String);
    let scanned = report.quality.as_ref().unwrap().scores();
    assert_eq!(scanned.dimension_scores["consistency"], expected, "scanned");

    let retained = MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
        .calculate(
            &HashMap::from([("delivery_time".to_string(), values)]),
            &report.column_profiles,
            MetricsRequest::default().with_dimensions(Some(&[QualityDimension::Consistency])),
        )
        .unwrap()
        .metrics;
    let consistency = retained.consistency.unwrap().data_type_consistency;
    assert_eq!(Some(consistency), expected, "retained values");
}
