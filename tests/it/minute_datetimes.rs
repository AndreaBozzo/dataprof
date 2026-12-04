//! Datetimes without seconds, other date forms with a time, and short UTC
//! offsets (#815).
//!
//! Spreadsheet and form exports write `05/11/2026 18:28`, PostgreSQL writes a
//! `timestamptz` as `2026-11-05 18:28:00+00`. The date grammar took a time
//! only with seconds, only after ISO and slash dates, and an offset only in
//! the RFC 3339 form, so these columns were typed as text: `max_date_age` on
//! them was not evaluated, and a `temporal_columns` hint on one was refused.
//! Both inferrers share the grammar, so every engine and input format has to
//! type the same values as dates and read the same UTC dates from them.
//!
//! `python/tests/test_minute_datetimes.py` is the Python twin; it covers the
//! in-memory routes and the hint.

use std::io::Write;

use dataprof::{
    ColumnStats, DataType, EngineType, NaiveDate, ProfileReport, Profiler, QualityPolicy,
    analyze_column,
};
use serde_json::Value;
use tempfile::NamedTempFile;

/// Per column: two values, and the UTC dates they fall on (oldest, newest).
/// Each case moves one part of the grammar: minutes after a `T` and after a
/// space, a slash date in each order (the month-first one decided by the
/// minutes-only value alone), the dashed, dotted and year-first dates with a
/// time, an hour-only offset carrying `01:00` back across midnight, and a
/// basic offset on a minutes-only time carrying the evening forward.
const CASES: [(&str, [&str; 2], &str, &str); 9] = [
    (
        "iso_t",
        ["2026-05-31T12:00", "2026-06-01T12:00"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "received_at",
        ["2026-05-31 12:00", "2026-06-01 12:00"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "day_first",
        ["31/05/2026 12:00", "01/06/2026 12:00"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "month_first",
        ["05/31/2026 12:00", "06/01/2026 12:00"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "dashed",
        ["31-05-2026 12:00", "01-06-2026 12:00:00"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "dotted",
        ["31.05.2026 12:00", "01.06.2026 12:00"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "year_slash",
        ["2026/05/31 12:00", "2026/06/01 12:00:30"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "hour_offset",
        ["2026-06-01 01:00:00+02", "2026-06-01 12:00:00+00"],
        "2026-05-31",
        "2026-06-01",
    ),
    (
        "basic_offset",
        ["2026-05-31T12:00+0000", "2026-05-31T20:00-0500"],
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
/// temporal as the replayed feed declares it.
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

/// Every route types each column as a date, reads the UTC dates the offsets
/// give, and decides `max_date_age` and `max_date_gap` on them. Timeliness
/// finds no invalid date, the date-named column scores full consistency, and
/// each column's fingerprint is the same on every route.
#[test]
fn minute_datetimes_are_dates_on_every_route() {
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

/// A slash datetime whose order no value decides is read day first, and its
/// fingerprint takes the month-first reading the column could still turn to.
/// That reading must parse a minutes-only value too.
#[test]
fn an_undecided_slash_column_without_seconds_is_read_day_first() {
    let csv = fixture(".csv", "t\n01/05/2026 12:00\n02/05/2026 08:30\n");
    let mut prints = Vec::new();
    for engine in [
        EngineType::Auto,
        EngineType::Incremental,
        EngineType::Columnar,
    ] {
        let report = Profiler::new()
            .engine(engine)
            .analyze_file(csv.path())
            .unwrap_or_else(|e| panic!("[{engine:?}] {e}"));
        let profile = &report.column_profiles[0];
        assert_eq!(profile.data_type, DataType::Date, "[{engine:?}]");
        let ColumnStats::DateTime(stats) = &profile.stats else {
            panic!("[{engine:?}] stats {:?}", profile.stats);
        };
        assert_eq!(
            (stats.min_datetime.as_str(), stats.max_datetime.as_str()),
            ("2026-05-01", "2026-05-02"),
            "[{engine:?}]"
        );
        prints.push(profile.fingerprint.clone());
    }
    assert!(prints[0].is_some() && prints.iter().all(|print| *print == prints[0]));
}

/// Forms just past the grammar stay text, so no date column counts every
/// value invalid: an offset hour of 24, a fraction without seconds, an offset
/// on a dotted date, a one-digit hour.
#[test]
fn forms_past_the_grammar_are_not_dates() {
    for values in [
        ["2026-06-01 12:00+24", "2026-06-02 12:00+24"],
        ["2026-06-01T12:00.5", "2026-06-02T12:00.5"],
        ["01.06.2026 12:00Z", "02.06.2026 12:00Z"],
        ["01/06/2026 8:30", "02/06/2026 9:30"],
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
