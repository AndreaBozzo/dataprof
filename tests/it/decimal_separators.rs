//! Only numbers are checked for mixed decimal separators (#1552).
//!
//! Through 0.15 every value was, so a column of sentences holding `.` and `,`
//! scored 0 on consistency. A gate against a report that checked every value
//! leaves the score drop rules undecided only when that report counted a
//! separator failure, or did not record what is behind its score.
//!
//! `python/tests/test_decimal_separators.py` is the Python twin.

use std::collections::HashMap;
use std::io::Write;

use dataprof::{
    CheckStatus, ConsistencyMetrics, CsvParserConfig, IsoQualityConfig, MetricsCalculator,
    MetricsRequest, NotEvaluated, ProfileReport, Profiler, QualityDimension, QualityPolicy,
    ReportSide, analyze_column, analyze_csv_file,
};
use serde_json::Value;
use tempfile::NamedTempFile;

const COL: &str = "v";

/// Text with the punctuation of prose, and no number.
const TEXT: [&str; 8] = [
    "Good value, fast shipping.",
    "It broke, sadly.",
    "Fine",
    "Arrived late.",
    "Small, but solid",
    "12 High St., Flat 4",
    "41.9,12.5",
    "v1.5",
];

/// A timestamp's fraction is no decimal number, even beside one.
const TIMESTAMPS: [&str; 3] = ["2024-01-15T10:30:00.5", "2024-01-15T10:30:00,5", "1,5"];

/// A name, the column's values, and the `(checked, failing)` counts of its
/// separator entry, which is absent when nothing fails.
type Case = (&'static str, Vec<&'static str>, Option<(usize, usize)>);

fn cases() -> Vec<Case> {
    vec![
        ("text", TEXT.to_vec(), None),
        ("timestamps", TIMESTAMPS.to_vec(), None),
        ("both", vec!["1.234,56", "2.345,67"], Some((2, 2))),
        ("minority", vec!["1,5", "3.5", "4.5"], Some((3, 1))),
        ("negative", vec!["-1,5", "-3.5", "+4.5"], Some((3, 1))),
        (
            "apostrophe",
            vec!["1'234.5", "2'345.5", "7,5"],
            Some((3, 1)),
        ),
        (
            "numbers in text",
            vec!["1.234,56", "Fine, thanks.", "Good.", "Bad, again"],
            Some((1, 1)),
        ),
    ]
}

fn file(suffix: &str, body: &str) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    file.write_all(body.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

fn csv(values: &[&str]) -> String {
    let cells: Vec<String> = values.iter().map(|v| format!("\"{v}\"\n")).collect();
    format!("{COL}\n{}", cells.concat())
}

fn jsonl(values: &[&str]) -> String {
    values
        .iter()
        .map(|v| format!("{}\n", serde_json::json!({ COL: v })))
        .collect()
}

fn routes(values: &[&str]) -> Vec<(&'static str, ProfileReport)> {
    let csv_file = file(".csv", &csv(values));
    let jsonl_file = file(".jsonl", &jsonl(values));
    let records: Vec<Value> = values
        .iter()
        .map(|v| serde_json::json!({ COL: v }))
        .collect();
    let json_file = file(".json", &Value::from(records).to_string());
    let config = CsvParserConfig::default();
    vec![
        (
            "auto",
            Profiler::new().analyze_file(csv_file.path()).unwrap(),
        ),
        ("csv", analyze_csv_file(csv_file.path(), &config).unwrap()),
        (
            "json",
            Profiler::new().analyze_file(json_file.path()).unwrap(),
        ),
        (
            "jsonl",
            Profiler::new().analyze_file(jsonl_file.path()).unwrap(),
        ),
    ]
}

/// The consistency metrics of every route, and of the retained values, which
/// are counted without a scan tally.
fn consistency(values: &[&str]) -> Vec<(&'static str, ConsistencyMetrics)> {
    let mut found: Vec<_> = routes(values)
        .into_iter()
        .map(|(route, report)| (route, report.quality.unwrap().metrics.consistency.unwrap()))
        .collect();
    let values: Vec<String> = values.iter().map(|v| v.to_string()).collect();
    let profile = analyze_column(COL, &values);
    let retained = MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
        .calculate(
            &HashMap::from([(COL.to_string(), values)]),
            &[profile],
            MetricsRequest::default().with_dimensions(Some(&[QualityDimension::Consistency])),
        )
        .unwrap()
        .metrics;
    found.push(("retained values", retained.consistency.unwrap()));
    found
}

#[test]
fn only_numbers_are_checked_on_every_route() {
    let mut wrong = Vec::new();
    for (case, values, expected) in cases() {
        for (route, metrics) in consistency(&values) {
            let found = metrics
                .contributions
                .as_ref()
                .unwrap()
                .iter()
                .find(|entry| entry.component == "mixed_decimal_separators")
                .map(|entry| (entry.checked, entry.failing));
            let violations = metrics.format_violations;
            if found != expected || violations != expected.map_or(0, |(_, failing)| failing) {
                wrong.push(format!(
                    "{case} / {route}: {found:?}, format_violations {violations}, \
                     expected {expected:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn text_scores_full_consistency() {
    for (route, report) in routes(&TEXT) {
        let scores = report.quality.as_ref().unwrap().scores();
        assert_eq!(
            scores.dimension_scores["consistency"],
            Some(100.0),
            "{route}"
        );
    }
}

fn profile(values: &[&str]) -> ProfileReport {
    Profiler::new()
        .analyze_file(file(".csv", &csv(values)).path())
        .unwrap()
}

/// The report as 0.15 wrote it: without the definition, its consistency entry
/// edited by `edit`.
fn legacy(values: &[&str], edit: impl FnOnce(&mut Value)) -> ReportSide {
    let mut document = serde_json::to_value(profile(values)).unwrap();
    let removed = document["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("decimal_separator_values");
    assert_eq!(removed, Some(Value::from("numbers")));
    edit(&mut document["quality"]["metrics"]["consistency"]);
    let report: ProfileReport = serde_json::from_value(document).unwrap();
    ReportSide::from_report(&report)
}

/// Whether each of the consistency and overall drop rules was left undecided
/// by this definition.
fn undecided(values: &[&str], baseline: &ReportSide) -> Vec<bool> {
    let result = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
        .evaluate_against(&profile(values), baseline)
        .unwrap();
    result
        .checks
        .iter()
        .map(|check| match check.not_evaluated() {
            Some(NotEvaluated::DefinitionNotComparable { definition, .. }) => {
                assert_eq!(definition.to_string(), "decimal_separator_values");
                true
            }
            other => {
                assert!(other.is_none(), "{other:?}");
                assert_eq!(check.status, CheckStatus::Passed);
                false
            }
        })
        .collect()
}

#[test]
fn an_older_baseline_is_not_comparable_only_when_it_counted_separators() {
    let counted = ["1.234,56", "2.345,67"];
    // No separator failure: the score would be the same now.
    assert_eq!(undecided(&TEXT, &legacy(&TEXT, |_| ())), [false, false]);
    assert_eq!(undecided(&counted, &legacy(&counted, |_| ())), [true, true]);
    // A report that did not record its contributions may have counted some.
    let unrecorded = legacy(&TEXT, |consistency| {
        consistency.as_object_mut().unwrap().remove("contributions");
    });
    assert_eq!(undecided(&TEXT, &unrecorded), [true, true]);
    // Both sides read the same way.
    let current = ReportSide::from_report(&profile(&counted));
    assert_eq!(undecided(&counted, &current), [false, false]);
}
