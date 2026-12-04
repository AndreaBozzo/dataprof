//! The date parser fast paths keep every raw date count. Python twin: test_raw_date_forms.py.
use crate::common::profiling_routes;
use dataprof_runtime::StreamingStatistics;
use std::collections::BTreeMap;

#[test]
fn every_accepted_date_form_keeps_its_count_on_every_route() {
    let forms: BTreeMap<String, Vec<String>> =
        serde_json::from_str(include_str!("../fixtures/raw_date_forms.json")).unwrap();
    let mut stats = StreamingStatistics::new();
    for value in forms.values().flatten() {
        stats.update(value);
    }
    assert_eq!(stats.date_match_count(), forms["valid"].len());
    let mut wrong = Vec::new();
    for valid in &forms["valid"] {
        for component in ["invalid_dates", "type_mismatch"] {
            for invalid in &forms[component] {
                let mut values = vec![valid.clone(); 20];
                values.push(invalid.clone());
                for (route, report) in profiling_routes::reports(&values) {
                    let failing: Vec<_> = report
                        .quality
                        .as_ref()
                        .and_then(|q| q.metrics.consistency.as_ref())
                        .and_then(|m| m.contributions.as_deref())
                        .unwrap_or_default()
                        .iter()
                        .filter(|entry| entry.failing > 0)
                        .map(|entry| (entry.component.as_str(), entry.failing))
                        .collect();
                    if failing != [(component, 1)] {
                        wrong.push(format!(
                            "[{route}] {valid:?}/{invalid:?}: failures={failing:?}, expected {component}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
