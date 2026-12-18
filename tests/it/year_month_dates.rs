//! Year-month dates across the Rust input routes (#815).
use crate::month_name_dates::profile_routes;
use dataprof::{ColumnStats, DataType, NaiveDate, Profiler, QualityPolicy, analyze_column};

const REFERENCE: &str = "2026-09-04";
const DATES: &[(&str, &[&str])] = &[
    ("Date", &["2026-08", "2026-09"]),
    ("slash", &["2026/08", "2026/09"]),
    ("month_first", &["08/2026", "09/2026"]),
    ("dash", &["08-2026", "09-2026"]),
    ("en", &["Aug-2026", "Sep-2026"]),
    ("it", &["AGOSTO 2026", "settembre 2026"]),
    ("de", &["August 2026", "September 2026"]),
    ("fr", &["août 2026", "septembre 2026"]),
];
const TEXT: &[(&str, &[&str])] = &[
    ("short", &["2026-9", "9/2026"]),
    ("span", &["2019-20", "2026-13"]),
    ("zero", &["00/2026", "2026-00"]),
    ("extra", &["2026-09-", "09/2026/"]),
    ("year", &["12026-09", "+2026-09"]),
    ("name", &["Sepp 2026", "Sep 26"]),
];

fn day(value: &str) -> NaiveDate {
    NaiveDate::parse_from_str(value, "%Y-%m-%d").unwrap()
}

#[test]
fn year_month_dates_are_dates_on_every_route() {
    let mut wrong = Vec::new();
    let (first, last) = ("2026-08-01", "2026-09-01");
    let mut fingerprint = None;
    for (route, report) in profile_routes(DATES, || Profiler::new().reference_date(day(REFERENCE)))
    {
        let Ok(report) = report else {
            wrong.push(format!("[{route}]: {report:?}"));
            continue;
        };
        let doc = serde_json::to_value(&report).unwrap();
        if doc["metric_semantics"]["date_forms"] != "year_month_dates" {
            wrong.push(format!("{route}: {}", doc["metric_semantics"]));
        }
        for &(name, _) in DATES {
            let Some(column) = report
                .column_profiles
                .iter()
                .find(|column| column.name == name)
            else {
                wrong.push(format!("[{route}] {name}: missing"));
                continue;
            };
            if column.data_type != DataType::Date
                || !column.type_homogeneity.is_some_and(|forms| forms.date == 2)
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
            let expected = fingerprint.get_or_insert_with(|| column.fingerprint.clone());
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
fn year_month_look_alikes_stay_text_on_every_route() {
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
fn analyze_column_uses_the_same_year_month_grammar() {
    let mut wrong = Vec::new();
    let cases = DATES
        .iter()
        .map(|&(name, values)| (name, values, DataType::Date))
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
