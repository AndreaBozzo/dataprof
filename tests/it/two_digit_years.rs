//! Calendar readings and consistency across Rust routes (#815).
use crate::month_name_dates::profile_routes;
use dataprof::{
    ColumnStats, DataType, NaiveDate, Profiler, QualityPolicy, SlashDateOrder, analyze_column,
};

const DATES: &[(&str, &[&str])] = &[
    ("pivot", &["01/01/68", "01/01/69"]),
    ("slash", &["1/1/68", "1/1/69"]),
    ("dash", &["01-01-68", "01-01-69"]),
    ("dot", &["01.01.68", "01.01.69"]),
    ("en", &["Jan 1, 68", "1-Jan-69"]),
    ("it", &["1 gennaio 68", "1 gennaio 69"]),
    ("de", &["1. Januar 68", "1. Januar 69"]),
    ("fr", &["1 janvier 68", "1 janvier 69"]),
    ("iso", &["2068-01-01", "1969-01-01"]),
];
const TEXT: &[(&str, &[&str])] = &[
    ("codes", &["13/2/5", "13/02/026"]),
    ("version", &["1.10.12", "4-12-10"]),
    ("partial", &["09/26", "Sep 26"]),
    ("invalid", &["29/02/23", "31/02/24"]),
    ("extra", &["15.01.24.", "Mon 15 Jan 24"]),
];

#[test]
fn pivot_on_every_route() {
    let mut wrong = Vec::new();
    for (route, result) in profile_routes(DATES, || {
        Profiler::new().reference_date(NaiveDate::from_ymd_opt(2068, 1, 4).unwrap())
    }) {
        let Ok(report) = result else {
            wrong.push(format!("{route} {result:?}"));
            continue;
        };
        let doc = serde_json::to_value(&report).unwrap();
        if doc["metric_semantics"]["date_forms"] != "two_digit_years" {
            wrong.push(route.clone());
        }
        let fingerprint = &report.column_profiles[0].fingerprint;
        for &(name, _) in DATES {
            let Some(col) = report.column_profiles.iter().find(|c| c.name == name) else {
                wrong.push(format!("{route} {name} missing"));
                continue;
            };
            let order =
                matches!(name, "pivot" | "slash").then_some(SlashDateOrder::AssumedDayFirst);
            if col.data_type != DataType::Date
                || col.invalid_count != Some(0)
                || !col.type_homogeneity.is_some_and(|h| h.date == 2)
                || fingerprint.is_none()
                || &col.fingerprint != fingerprint
                || !matches!(&col.stats, ColumnStats::DateTime(s)
                    if s.min_datetime == "1969-01-01"
                    && s.max_datetime == "2068-01-01"
                    && s.slash_date_order == order)
            {
                wrong.push(format!("{route} {name} {col:?}"));
            }
            let checks = QualityPolicy::new()
                .max_date_age(name, 3)
                .evaluate(&report)
                .unwrap();
            let check = serde_json::to_value(&checks.checks[0]).unwrap();
            if check["status"] != "passed" || check["observed"] != 3 {
                wrong.push(format!("{route} {name} {check}"));
            }
        }
        let quality = &report.quality.as_ref().unwrap().metrics;
        if !quality
            .timeliness
            .as_ref()
            .is_some_and(|t| t.date_values_checked == 2 * DATES.len() && t.invalid_date_values == 0)
        {
            wrong.push(format!("{route} {:?}", quality.timeliness));
        }
    }
    for (route, result) in profile_routes(TEXT, Profiler::new) {
        let Ok(report) = result else {
            wrong.push(format!("{route} {result:?}"));
            continue;
        };
        for col in &report.column_profiles {
            if col.data_type != DataType::String
                || !col.type_homogeneity.is_some_and(|h| h.date == 0)
            {
                wrong.push(format!("{route} {col:?}"));
            }
        }
    }
    for (cases, expected) in [(DATES, DataType::Date), (TEXT, DataType::String)] {
        for &(name, values) in cases {
            let values = values.iter().map(|s| s.to_string()).collect::<Vec<_>>();
            let col = analyze_column(name, &values);
            if col.data_type != expected {
                wrong.push(format!("analyze_column {name} {col:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn mixed_orders_and_year_widths_count_each_cell_once() {
    let mut wrong = Vec::new();
    for (route, result) in profile_routes(
        &[
            ("mixed", &["13/02/26", "02/13/26", "14/03/26"]),
            ("width", &["15/01/24", "15/01/2024", "16/01/24"]),
            ("both", &["13/02/26", "14/02/26", "02/13/2026"]),
        ],
        Profiler::new,
    ) {
        let Ok(report) = result else {
            wrong.push(format!("{route} {result:?}"));
            continue;
        };
        let c = report.quality.unwrap().metrics.consistency.unwrap();
        for name in ["mixed", "width", "both"] {
            let rule = c
                .contributions
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .find(|entry| {
                    entry.column.as_deref() == Some(name) && entry.component == "mixed_date_formats"
                });
            if !rule.is_some_and(|entry| (entry.checked, entry.failing) == (3, 1)) {
                wrong.push(format!("{route} {name} {rule:?}"));
            }
        }
        if c.format_violations != 3 {
            wrong.push(format!("{route} {c:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
