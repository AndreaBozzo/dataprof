//! Numbers written as one dot group, such as `27.977` (#433).
//!
//! A German or Italian export groups thousands with a dot, so `27.977` is
//! twenty-seven thousand there; dataprof reads it as a decimal, and a column
//! of such values profiled as `float` with statistics a thousandth of the
//! source's, and nothing in the report said so. The profile counts them in
//! `dot_grouped_count`, and the `ambiguous_dot_grouping` finding names a float
//! column whose every number has that form.
//!
//! `python/tests/test_dot_grouping.py` is the Python twin.

use crate::month_name_dates::profile_routes;
use dataprof::{FindingCode, ProfileReport, Profiler, QualityPolicy, analyze_column};

/// Per column: values, `dot_grouped_count`, and whether the finding names it.
const COLUMNS: &[(&str, &[&str], usize, bool)] = &[
    (
        "single",
        &["27.977", "519.779", "1.205", "3.400", "12.990", "8.001"],
        6,
        true,
    ),
    (
        "signed",
        &["-1.500", "+27.977", "999.999", "-4.250", "1.001", "2.002"],
        6,
        true,
    ),
    // The thousands reading shows in one value with two groups, which is
    // text; the other values are still read as decimals.
    (
        "with_groups",
        &[
            "27.977",
            "47.385.107",
            "519.779",
            "1.205",
            "3.400",
            "12.990",
        ],
        5,
        true,
    ),
    (
        "other_places",
        &["1.5", "27.977", "12.25", "3.400", "8.001", "2.002"],
        4,
        false,
    ),
    (
        "leading_zero",
        &["0.500", "1.500", "2.250", "3.400", "8.001", "2.002"],
        5,
        false,
    ),
    (
        "four_digits",
        &["1234.567", "27.977", "519.779", "3.400", "8.001", "2.002"],
        5,
        false,
    ),
    (
        "two_places",
        &["27.97", "51.97", "1.20", "3.40", "8.01", "2.02"],
        0,
        false,
    ),
    // A grouped export writes a value under a thousand without a dot, so this
    // is not reported either: the rule needs every number.
    (
        "small_integer",
        &["850", "27.977", "519.779", "3.400", "8.001", "2.002"],
        5,
        false,
    ),
];

fn named(report: &ProfileReport, name: &str) -> bool {
    report.findings().findings.iter().any(|finding| {
        finding.code == FindingCode::AmbiguousDotGrouping && finding.column.as_deref() == Some(name)
    })
}

#[test]
fn every_route_counts_dot_groups_and_names_the_same_columns() {
    let columns: Vec<_> = COLUMNS
        .iter()
        .map(|&(name, values, ..)| (name, values))
        .collect();
    let mut wrong = Vec::new();
    for (route, report) in profile_routes(&columns, Profiler::new) {
        let report = match report {
            Ok(report) => report,
            Err(error) => {
                wrong.push(format!("[{route}]: {error}"));
                continue;
            }
        };
        let document = serde_json::to_value(&report).unwrap();
        let restored: ProfileReport = serde_json::from_value(document).unwrap();
        for &(name, _, count, reported) in COLUMNS {
            let column = report
                .column_profiles
                .iter()
                .find(|column| column.name == name)
                .unwrap();
            if column.dot_grouped_count != Some(count) {
                wrong.push(format!(
                    "[{route}] {name}: dot_grouped_count {:?}",
                    column.dot_grouped_count
                ));
            }
            if named(&report, name) != reported {
                wrong.push(format!("[{route}] {name}: finding {}", !reported));
            }
            if named(&restored, name) != reported {
                wrong.push(format!("[{route}] {name}: finding read back {}", !reported));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The database connectors profile a column through `analyze_column`.
#[test]
fn column_analysis_counts_them_too() {
    let mut wrong = Vec::new();
    for &(name, values, count, _) in COLUMNS {
        let values: Vec<String> = values.iter().map(|v| v.to_string()).collect();
        let profile = analyze_column(name, &values);
        if profile.dot_grouped_count != Some(count) {
            wrong.push(format!("{name}: {:?}", profile.dot_grouped_count));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A report written before the count existed lists the rule as unrecorded
/// for its float columns, never as clean.
#[test]
fn a_report_without_the_count_is_unrecorded() {
    let columns: Vec<_> = COLUMNS[..1]
        .iter()
        .map(|&(name, values, ..)| (name, values))
        .collect();
    let (_, report) = profile_routes(&columns, Profiler::new).remove(0);
    let mut document = serde_json::to_value(report.unwrap()).unwrap();
    document["column_profiles"][0]
        .as_object_mut()
        .unwrap()
        .remove("dot_grouped_count")
        .expect("written");
    let old: ProfileReport = serde_json::from_value(document).unwrap();
    let findings = serde_json::to_value(old.findings()).unwrap();
    assert!(
        !named(&old, "single"),
        "an unrecorded count is not a finding"
    );
    let unevaluated = findings["not_evaluated"]
        .as_array()
        .unwrap()
        .iter()
        .find(|rule| rule["code"] == "ambiguous_dot_grouping")
        .unwrap_or_else(|| panic!("{findings}"));
    assert_eq!(unevaluated["reason"], "unrecorded", "{unevaluated}");
}

#[test]
fn forbid_findings_fails_on_it() {
    let columns: Vec<_> = COLUMNS[..1]
        .iter()
        .map(|&(name, values, ..)| (name, values))
        .collect();
    let (_, report) = profile_routes(&columns, Profiler::new).remove(0);
    let result = QualityPolicy::new()
        .forbid_findings([FindingCode::AmbiguousDotGrouping])
        .evaluate(&report.unwrap())
        .unwrap();
    let check = serde_json::to_value(&result.checks[0]).unwrap();
    assert_eq!(check["status"], "failed", "{check}");
}
