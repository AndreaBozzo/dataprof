//! Dates with a one-digit day, month or hour (#815).
//!
//! US and spreadsheet exports write `1/2/2024` and `1/5/2024 8:30`. The date
//! reader and validation always took them, but type inference wanted two
//! digits, so a column of them was all date values and still typed as text:
//! no date statistics, no `max_date_age`, and a `temporal_columns` hint on one
//! was refused. Both inferrers share the grammar, so every engine and input
//! format has to type the same values as dates and read the same dates.
//!
//! `python/tests/test_single_digit_dates.py` is the Python twin; it covers
//! the in-memory routes.

use std::io::Write;

use dataprof::{
    ColumnStats, DataType, EngineType, NaiveDate, ProfileReport, Profiler, QualityPolicy,
    analyze_column,
};
use serde_json::Value;
use tempfile::NamedTempFile;

/// Per column: two values, and the dates they fall on (oldest, newest). Each
/// case moves one part of the grammar: a slash date in each order (the
/// month-first one decided by its second value, which parses only that way),
/// the dashed, dotted, ISO and year-first dates, and a one-digit hour after a
/// slash and a dotted date.
const CASES: [(&str, [&str; 2], &str, &str); 8] = [
    (
        "day_first",
        ["31/5/2026", "1/6/2026"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "month_first",
        ["5/31/2026", "6/1/2026"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "dashed",
        ["31-5-2026", "1-6-2026"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "dotted",
        ["31.5.2026", "1.6.2026"],
        "2026-05-31",
        "2026-06-01",
    ),
    ("iso", ["2026-5-31", "2026-6-1"], "2026-05-31", "2026-06-01"),
    (
        "year_slash",
        ["2026/5/31", "2026/6/1"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "received_at",
        ["5/31/2026 8:30", "6/1/2026 18:05"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "dotted_time",
        ["31.5.2026 7:00", "1.6.2026 9:15:30"],
        "2026-05-31",
        "2026-06-01",
    ),
];

fn fixture(suffix: &str, text: &str) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    file.write_all(text.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

fn csv_text() -> String {
    let header: Vec<&str> = CASES.iter().map(|(name, ..)| *name).collect();
    let rows: Vec<String> = (0..2)
        .map(|row| {
            CASES
                .iter()
                .map(|(_, values, _, _)| values[row])
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect();
    format!("{}\n{}\n", header.join(","), rows.join("\n"))
}

fn records() -> Vec<String> {
    (0..2)
        .map(|row| {
            let fields: Vec<String> = CASES
                .iter()
                .map(|(name, values, _, _)| format!("\"{name}\": \"{}\"", values[row]))
                .collect();
            format!("{{{}}}", fields.join(", "))
        })
        .collect()
}

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

/// The same values through every file route, with `received_at` declared
/// temporal.
fn reports() -> Vec<(String, ProfileReport)> {
    let profiler = || {
        Profiler::new()
            .reference_date(day("2026-06-01"))
            .temporal_columns(vec!["received_at".to_string()])
    };
    let csv = fixture(".csv", &csv_text());
    let mut reports = Vec::new();
    for engine in [
        EngineType::Auto,
        EngineType::Incremental,
        EngineType::Columnar,
    ] {
        let report = profiler()
            .engine(engine)
            .analyze_file(csv.path())
            .unwrap_or_else(|e| panic!("[csv {engine:?}] {e}"));
        reports.push((format!("csv {engine:?}"), report));
    }
    let records = records();
    for (label, file) in [
        (
            "json",
            fixture(".json", &format!("[{}]", records.join(","))),
        ),
        ("jsonl", fixture(".jsonl", &(records.join("\n") + "\n"))),
    ] {
        let report = profiler()
            .analyze_file(file.path())
            .unwrap_or_else(|e| panic!("[{label}] {e}"));
        reports.push((label.to_string(), report));
    }
    #[cfg(feature = "async-streaming")]
    {
        use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};
        let source = BytesSource::new(
            bytes::Bytes::from(csv_text()),
            AsyncSourceInfo::new("upload", FileFormat::Csv),
        );
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let report = rt.block_on(profiler().profile_stream(source)).unwrap();
        reports.push(("async csv bytes".to_string(), report));
    }
    reports
}

/// Every route types each column as a date, reads the same dates, and decides
/// `max_date_age` and `max_date_gap` on them. Timeliness finds no invalid
/// date, consistency stays full, and each column's fingerprint is the same on
/// every route.
#[test]
fn single_digit_dates_are_dates_on_every_route() {
    let mut wrong = Vec::new();
    let mut fingerprints: Vec<(String, String, Option<String>)> = Vec::new();
    for (route, report) in reports() {
        for (name, _, oldest, newest) in CASES {
            let Some(profile) = report.column_profiles.iter().find(|p| p.name == name) else {
                wrong.push(format!("[{route}] {name}: not profiled"));
                continue;
            };
            fingerprints.push((route.clone(), name.to_string(), profile.fingerprint.clone()));
            if profile.data_type != DataType::Date {
                wrong.push(format!("[{route}] {name}: typed {:?}", profile.data_type));
                continue;
            }
            match &profile.stats {
                ColumnStats::DateTime(stats)
                    if (stats.min_datetime.as_str(), stats.max_datetime.as_str())
                        == (oldest, newest) => {}
                ColumnStats::DateTime(stats) => wrong.push(format!(
                    "[{route}] {name}: dates {} to {}",
                    stats.min_datetime, stats.max_datetime
                )),
                other => wrong.push(format!("[{route}] {name}: stats {other:?}")),
            }
            let result = QualityPolicy::new()
                .max_date_age(name, 0)
                .max_date_gap(name, 1)
                .evaluate(&report)
                .unwrap();
            let checks: Vec<(Value, Value)> = result
                .checks
                .iter()
                .map(|check| {
                    let check = serde_json::to_value(check).unwrap();
                    (check["status"].clone(), check["observed"].clone())
                })
                .collect();
            let expected = vec![
                (Value::from("passed"), Value::from(0)),
                (Value::from("passed"), Value::from(1)),
            ];
            if checks != expected {
                wrong.push(format!("[{route}] {name}: checks {checks:?}"));
            }
        }
        let quality = report.quality.as_ref().map(|quality| &quality.metrics);
        let consistency = quality
            .and_then(|metrics| metrics.consistency.as_ref())
            .map(|metrics| metrics.data_type_consistency);
        if consistency != Some(100.0) {
            wrong.push(format!("[{route}] data_type_consistency {consistency:?}"));
        }
        let timeliness = quality.and_then(|metrics| metrics.timeliness.as_ref());
        let counts = timeliness.map(|t| (t.date_values_checked, t.invalid_date_values));
        if !counts.is_some_and(|(checked, invalid)| checked >= 2 && invalid == 0) {
            wrong.push(format!(
                "[{route}] timeliness (checked, invalid) {counts:?}"
            ));
        }
    }
    for (name, ..) in CASES {
        let seen: Vec<_> = fingerprints
            .iter()
            .filter(|(_, column, _)| column == name)
            .collect();
        if seen
            .iter()
            .any(|(_, _, print)| print.is_none() || *print != seen[0].2)
        {
            wrong.push(format!("{name}: fingerprints {seen:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The database connectors profile a column through `analyze_column`, which
/// types it with the other inferrer.
#[test]
fn column_analysis_types_them_as_dates() {
    let wrong: Vec<String> = CASES
        .iter()
        .filter_map(|(name, values, _, _)| {
            let values: Vec<String> = values.iter().map(|value| value.to_string()).collect();
            let profile = analyze_column(name, &values);
            (profile.data_type != DataType::Date)
                .then(|| format!("{name}: typed {:?}", profile.data_type))
        })
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Forms just past the grammar stay text, so no date column counts every
/// value invalid: a two-digit year, a three-digit day, a one-digit minute,
/// and a one-digit hour on an ISO date.
#[test]
fn forms_past_the_grammar_are_not_dates() {
    for values in [
        ["1/2/24", "3/4/24"],
        ["123/1/2026", "124/1/2026"],
        ["1/5/2026 8:3", "1/6/2026 9:4"],
        ["2026-06-01 8:30", "2026-06-02 9:30"],
    ] {
        let csv = fixture(".csv", &format!("t\n{}\n{}\n", values[0], values[1]));
        for engine in [EngineType::Incremental, EngineType::Columnar] {
            let report = Profiler::new()
                .engine(engine)
                .analyze_file(csv.path())
                .unwrap();
            assert_eq!(
                report.column_profiles[0].data_type,
                DataType::String,
                "[{engine:?}] {values:?}"
            );
        }
    }
}

/// The canonical encoding reads a value by its lexical class, and the dotted
/// `5.1.2024` was text before `single_digit_dates` and a date after. A
/// fingerprint recorded under another `date_forms` is therefore not compared:
/// `forbid_value_changes` names the definition, and `compare()` leaves the
/// change unknown, where it would have failed the unchanged column.
#[test]
fn fingerprints_under_another_date_grammar_are_not_compared() {
    let csv = fixture(".csv", "d\n5.1.2024\n6.1.2024\n");
    let report = Profiler::new().analyze_file(csv.path()).unwrap();
    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    let policy = QualityPolicy::new().forbid_value_changes(["d"]);
    let mut wrong = Vec::new();
    for (forms, status, definition) in [
        ("month_name_dates", "passed", Value::Null),
        (
            "single_digit_dates",
            "not_evaluated",
            Value::from("date_forms"),
        ),
        (
            "minute_datetimes",
            "not_evaluated",
            Value::from("date_forms"),
        ),
    ] {
        let mut summary = summary.clone();
        summary["metric_semantics"]["date_forms"] = Value::from(forms);
        let baseline = dataprof::ReportSide::from_summary_json(&summary.to_string()).unwrap();
        let result = policy.evaluate_against(&report, &baseline).unwrap();
        let check = serde_json::to_value(&result.checks[0]).unwrap();
        if check["status"] != status || check["definition"] != definition {
            wrong.push(format!("{forms}: {check}"));
        }
        let delta = dataprof::ReportDelta::between_sides(
            &baseline,
            &dataprof::ReportSide::from_report(&report),
        );
        let changed = delta.columns[0].fingerprint_changed;
        if changed != (forms == "month_name_dates").then_some(false) {
            wrong.push(format!("{forms}: fingerprint_changed {changed:?}"));
        }
    }
    // Two documents that record no grammar: each is unknown, so not the same.
    let mut unrecorded = summary.clone();
    unrecorded["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("date_forms");
    let side = dataprof::ReportSide::from_summary_json(&unrecorded.to_string()).unwrap();
    let changed = dataprof::ReportDelta::between_sides(&side, &side).columns[0].fingerprint_changed;
    if changed.is_some() {
        wrong.push(format!("both unrecorded: fingerprint_changed {changed:?}"));
    }
    // The gate on a stored report as the current side names the grammar too.
    let mut stored: Value = serde_json::to_value(&report).unwrap();
    stored["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("date_forms");
    let stored: ProfileReport = serde_json::from_value(stored).unwrap();
    let result = policy
        .evaluate_against(&stored, &dataprof::ReportSide::from_report(&stored))
        .unwrap();
    let check = serde_json::to_value(&result.checks[0]).unwrap();
    if check["status"] != "not_evaluated" || check["definition"] != "date_forms" {
        wrong.push(format!("both unrecorded, gate: {check}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
