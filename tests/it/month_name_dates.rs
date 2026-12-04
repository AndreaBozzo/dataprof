//! Month-name dates and look-alikes across the Rust input routes (#815).

use std::collections::{BTreeMap, HashMap};
use std::io::Write;

use dataprof::{
    ColumnStats, DataProfilerError, DataType, EngineType, Locale, NaiveDate, ProfileReport,
    Profiler, QualityPolicy, analyze_column,
};
use tempfile::NamedTempFile;

const REFERENCE: &str = "2024-12-31";
const DATES: &[(&str, &[&str], &str, &str)] = &[
    (
        "en_first",
        &["15 Jan 2024", "16 JANUARY 2024"],
        "2024-01-15",
        "2024-01-16",
    ),
    (
        "en_last",
        &["Sept 5, 2024", "September 6 2024"],
        "2024-09-05",
        "2024-09-06",
    ),
    (
        "spreadsheet",
        &["1-jUn-2024", "2-June-2024"],
        "2024-06-01",
        "2024-06-02",
    ),
    (
        "it",
        &["15 gennaio 2024", "16 GEN. 2024"],
        "2024-01-15",
        "2024-01-16",
    ),
    (
        "de",
        &["15. März 2024", "16 MÄRZ 2024"],
        "2024-03-15",
        "2024-03-16",
    ),
    (
        "de_abbr",
        &["1. Okt. 2024", "2 okt 2024"],
        "2024-10-01",
        "2024-10-02",
    ),
    (
        "fr_feb",
        &["28 février 2024", "29 FÉVR. 2024"],
        "2024-02-28",
        "2024-02-29",
    ),
    (
        "fr_aug",
        &["5 AOÛT 2024", "6 août 2024"],
        "2024-08-05",
        "2024-08-06",
    ),
    (
        "fr_dec",
        &["1 DÉCEMBRE 2024", "2 déc 2024"],
        "2024-12-01",
        "2024-12-02",
    ),
    (
        "same_format",
        &["May 5, 2024", "6. Mai 2024"],
        "2024-05-05",
        "2024-05-06",
    ),
];

const TEXT: &[(&str, &[&str])] = &[
    ("bad_name", &["15 Janx 2024", "16 Janx 2024"]),
    ("month_no_day", &["Jan 2024", "September 2024"]),
    ("year_month", &["2024-09", "2025-01"]),
    ("weekday", &["Mon, 15 Jan 2024", "Tue, 16 Jan 2024"]),
    ("clock", &["15 Jan 2024 10:30", "Jan 16, 2024T10:30"]),
    ("short_year", &["15 Jan 24", "Jan 16, 24"]),
    ("prose", &["May 5 people", "March 2024 report"]),
    ("embedded", &["on 15 Jan 2024", "15 Jan 2024 shipped"]),
];

fn fixture(suffix: &str, bytes: &[u8]) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    file.write_all(bytes).unwrap();
    file.flush().unwrap();
    file
}

fn day(value: &str) -> NaiveDate {
    NaiveDate::parse_from_str(value, "%Y-%m-%d").unwrap()
}

pub(super) fn profile_routes(
    columns: &[(&str, &[&str])],
    profiler: impl Fn() -> Profiler,
) -> Vec<(String, Result<ProfileReport, DataProfilerError>)> {
    let mut csv = csv::Writer::from_writer(Vec::new());
    csv.write_record(columns.iter().map(|(name, _)| name))
        .unwrap();
    let mut records = Vec::new();
    for row in 0..columns[0].1.len() {
        csv.write_record(columns.iter().map(|(_, values)| values[row]))
            .unwrap();
        records.push(
            columns
                .iter()
                .map(|(name, values)| (*name, values[row]))
                .collect::<BTreeMap<_, _>>(),
        );
    }
    let csv_bytes = csv.into_inner().unwrap();
    let csv = fixture(".csv", &csv_bytes);
    let json = fixture(".json", &serde_json::to_vec(&records).unwrap());
    let jsonl: String = records
        .iter()
        .map(|record| serde_json::to_string(record).unwrap() + "\n")
        .collect();
    let jsonl = fixture(".jsonl", jsonl.as_bytes());
    let mut reports = Vec::new();
    for engine in [
        EngineType::Auto,
        EngineType::Incremental,
        EngineType::Columnar,
    ] {
        reports.push((
            format!("csv {engine:?}"),
            profiler().engine(engine).analyze_file(csv.path()),
        ));
    }
    for (name, file) in [("json", json), ("jsonl", jsonl)] {
        reports.push((name.to_owned(), profiler().analyze_file(file.path())));
    }
    #[cfg(feature = "async-streaming")]
    {
        use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};
        let source = BytesSource::new(
            bytes::Bytes::from(csv_bytes),
            AsyncSourceInfo::new("upload", FileFormat::Csv),
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        reports.push((
            "async csv bytes".to_owned(),
            runtime.block_on(profiler().profile_stream(source)),
        ));
    }
    reports
}

#[test]
fn month_name_dates_are_dates_on_every_route() {
    let mut wrong = Vec::new();
    let columns: Vec<_> = DATES
        .iter()
        .map(|&(name, values, ..)| (name, values))
        .collect();
    let mut fingerprints = HashMap::new();
    // The German, French and English columns use the Italian locale too.
    for (route, report) in profile_routes(&columns, || {
        Profiler::new()
            .locale(Locale::It)
            .reference_date(day(REFERENCE))
    }) {
        let Ok(report) = report else {
            wrong.push(format!("[{route}]: {report:?}"));
            continue;
        };
        for &(name, _, first, last) in DATES {
            let Some(column) = report
                .column_profiles
                .iter()
                .find(|column| column.name == name)
            else {
                wrong.push(format!("[{route}] {name}: missing"));
                continue;
            };
            if column.data_type != DataType::Date
                || column.invalid_count != Some(0)
                || !matches!(&column.stats, ColumnStats::DateTime(stats)
                    if stats.min_datetime == first && stats.max_datetime == last)
            {
                wrong.push(format!("[{route}] {name}: {column:?}"));
            }
            let age = (day(REFERENCE) - day(last)).num_days();
            let checks = QualityPolicy::new()
                .max_date_age(name, age as u32)
                .evaluate(&report)
                .unwrap();
            let check = serde_json::to_value(&checks.checks[0]).unwrap();
            if check["status"] != "passed" || check["observed"] != age {
                wrong.push(format!("[{route}] {name}: {check}"));
            }
            let expected = fingerprints
                .entry(name)
                .or_insert_with(|| column.fingerprint.clone());
            if column.fingerprint.is_none() || column.fingerprint != *expected {
                wrong.push(format!(
                    "[{route}] {name}: fingerprint {:?}, expected {expected:?}",
                    column.fingerprint
                ));
            }
        }
        let quality = &report.quality.as_ref().unwrap().metrics;
        let c = quality.consistency.as_ref().unwrap();
        if (c.data_type_consistency, c.format_violations) != (100.0, 0) {
            wrong.push(format!("[{route}]: consistency {c:?}"));
        }
        match quality.timeliness.as_ref() {
            Some(t) if t.date_values_checked == DATES.len() * 2 && t.invalid_date_values == 0 => {}
            other => wrong.push(format!("[{route}]: timeliness {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn month_name_look_alikes_stay_text_on_every_route() {
    let mut wrong = Vec::new();
    for (route, report) in profile_routes(TEXT, Profiler::new) {
        let Ok(report) = report else {
            wrong.push(format!("[{route}]: {report:?}"));
            continue;
        };
        for column in &report.column_profiles {
            if column.data_type != DataType::String
                || !column.type_homogeneity.is_some_and(|forms| forms.date == 0)
            {
                wrong.push(format!("[{route}] {}: {column:?}", column.name));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn analyze_column_uses_the_same_month_name_grammar() {
    let mut wrong = Vec::new();
    let cases = DATES
        .iter()
        .map(|&(name, values, ..)| (name, values, DataType::Date))
        .chain(
            TEXT.iter()
                .map(|&(name, values)| (name, values, DataType::String)),
        );
    for (name, values, expected) in cases {
        let values = values.iter().map(|v| v.to_string()).collect::<Vec<_>>();
        let column = analyze_column(name, &values);
        if column.data_type != expected {
            wrong.push(format!(
                "{name}: {:?}, expected {expected:?}",
                column.data_type
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn impossible_month_name_dates_and_mixed_formats_are_reported() {
    let columns: &[(&str, &[&str])] = &[
        (
            "invalid",
            &["28 Feb 2024", "29 févr. 2024", "31 Feb 2024", "30 Feb 2024"],
        ),
        (
            "mixed",
            &["2024-01-15", "2024-01-16", "2024-01-17", "18 Jan 2024"],
        ),
    ];
    let mut wrong = Vec::new();
    for (route, report) in profile_routes(columns, Profiler::new) {
        let Ok(report) = report else {
            wrong.push(format!("[{route}]: {report:?}"));
            continue;
        };
        for column in &report.column_profiles {
            let invalid = usize::from(column.name == "invalid") * 2;
            if column.data_type != DataType::Date || column.invalid_count != Some(invalid) {
                wrong.push(format!("[{route}] {}: {column:?}", column.name));
            }
        }
        let c = report
            .quality
            .as_ref()
            .unwrap()
            .metrics
            .consistency
            .as_ref()
            .unwrap();
        let contributions = c.contributions.as_deref().unwrap();
        for (column, component, count) in [
            ("invalid", "invalid_dates", 2),
            ("mixed", "mixed_date_formats", 1),
        ] {
            let found = contributions
                .iter()
                .find(|c| c.column.as_deref() == Some(column) && c.component == component);
            if found.map(|c| c.failing) != Some(count) {
                wrong.push(format!("[{route}] {column}: {component} {found:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
