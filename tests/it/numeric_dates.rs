//! Ambiguous numeric dates across inferred input routes (#815).
use crate::month_name_dates::profile_routes;
use dataprof::{DataType, FindingCode, NumericDateForm, Profiler, QualityPolicy, analyze_column};

#[test]
fn shared_forms_survive_round_trip() {
    use NumericDateForm::*;
    type Case = (
        &'static str,
        &'static [&'static str],
        usize,
        Option<NumericDateForm>,
    );
    let cases: &[Case] = &[
        ("day", &["20240115", "20240229"], 2, Some(CompactDate)),
        (
            "stamp",
            &["20261201003000", "20261228213000"],
            2,
            Some(CompactDate),
        ),
        (
            "fraction",
            &["20261201033000.125", "20240229235959.123456789"],
            2,
            Some(CompactDate),
        ),
        (
            "mixed",
            &["20240115", "20261201033000.1"],
            2,
            Some(CompactDate),
        ),
        (
            "seconds",
            &["1705312200", "1705398600"],
            2,
            Some(EpochSeconds),
        ),
        (
            "milliseconds",
            &["946684800000", "4102444799999"],
            2,
            Some(EpochMilliseconds),
        ),
        (
            "microseconds",
            &["946684800000000", "4102444799999999"],
            2,
            Some(EpochMicroseconds),
        ),
        (
            "nanoseconds",
            &["946684800000000000", "4102444799999999999"],
            2,
            Some(EpochNanoseconds),
        ),
        ("short", &["2024011", "2024011"], 0, None),
        ("bad_day", &["20240231", "17991231"], 0, None),
        ("quantity", &["20240115", "42"], 1, None),
        ("outside", &["1705312200", "4102444800"], 1, None),
        ("sign", &["-1705312200", "+1705312200"], 0, None),
        ("scales", &["1705312200", "1705312200000"], 2, None),
    ];
    let columns: Vec<_> = cases
        .iter()
        .map(|&(name, values, ..)| (name, values))
        .collect();
    let mut wrong = Vec::new();
    for (name, values, count, form) in cases {
        let values: Vec<_> = values.iter().map(|s| s.to_string()).collect();
        let col = analyze_column(name, &values);
        if (col.numeric_date_count, col.numeric_date_form) != (Some(*count), *form) {
            wrong.push(format!(
                "analyze_column {name}: {:?} {:?}",
                col.numeric_date_count, col.numeric_date_form
            ));
        }
    }
    for (route, result) in profile_routes(&columns, Profiler::new) {
        let Ok(report) = result else {
            wrong.push(format!("{route}: {result:?}"));
            continue;
        };
        let restored = serde_json::from_value(serde_json::to_value(&report).unwrap()).unwrap();
        for version in [&report, &restored] {
            let findings = version.findings();
            for &(name, _, count, form) in cases {
                let col = version
                    .column_profiles
                    .iter()
                    .find(|c| c.name == name)
                    .unwrap();
                let finding = findings.findings.iter().find(|f| {
                    f.code == FindingCode::NumericDates && f.column.as_deref() == Some(name)
                });
                let evidence = finding.map(|f| serde_json::to_value(&f.evidence).unwrap());
                if (col.numeric_date_count, col.numeric_date_form) != (Some(count), form)
                    || (form == Some(CompactDate) && col.data_type != DataType::String)
                    || evidence.as_ref().and_then(|e| e["form"].as_str()) != form.map(|f| f.name())
                    || evidence.as_ref().is_some_and(|e| {
                        e["numeric_date_count"] != count || e["numeric_count"] != count
                    })
                {
                    wrong.push(format!(
                        "{route} {name}: {:?} {:?} {evidence:?}",
                        col.data_type, col.numeric_date_count
                    ));
                }
            }
        }
        let result = QualityPolicy::new()
            .forbid_findings([FindingCode::NumericDates])
            .evaluate(&report)
            .unwrap();
        if serde_json::to_value(&result.checks[0]).unwrap()["status"] != "failed" {
            wrong.push(format!("{route}: gate"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
