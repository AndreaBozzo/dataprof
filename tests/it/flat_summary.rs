//! Integration guards for the single flat-summary decoder (#1246).

use dataprof::{
    FindingCode, FindingPolicy, FindingsInput, NotEvaluatedReason, ProfileReport, Profiler,
    ReportDelta, ReportSide,
};
use dataprof_runtime::flat_summary::FlatSummary;
use serde_json::{Value, json};

const LEGACY_0_11: &str = include_str!("../fixtures/legacy_0_11_non_ascii.summary.json");
const STRUCT_0_14_1: &str =
    include_str!("../fixtures/release_baselines/struct-0.14.1.flat.report.json");

fn rich_csv_report() -> ProfileReport {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rich.csv");
    std::fs::write(
        &path,
        "id,amount,created,updated,email,flag,city\n\
         1,10.50,2024-01-01,2024-01-02,a@example.com,true,Roma\n\
         2,20.50,2024-01-03,2024-01-04,b@example.com,false,Milano\n\
         3,30.50,2024-01-05,2024-01-06,c@example.com,true,Napoli\n",
    )
    .unwrap();
    Profiler::new()
        .positive_columns(vec!["amount".to_string()])
        .identifier_columns(vec!["id".to_string()])
        .temporal_pairs(vec![("created".to_string(), "updated".to_string())])
        .unique_keys(vec![vec!["id".to_string(), "city".to_string()]])
        .source_version("v1")
        .analyze_file(&path)
        .unwrap()
}

fn minimal_pre_0_10() -> Value {
    json!({
        "source": "old.csv",
        "columns": [
            {
                "name": "a",
                "data_type": "integer",
                "total_count": 5,
                "null_count": 0
            }
        ],
        "execution": {
            "rows_processed": 5
        }
    })
}

fn mutate_at(doc: &mut Value, path: &[&str], op: &str) -> bool {
    let Some((last, parents)) = path.split_last() else {
        return false;
    };
    let mut cur = doc;
    for seg in parents {
        if let Ok(idx) = seg.parse::<usize>() {
            match cur.get_mut(idx) {
                Some(next) => cur = next,
                None => return false,
            }
        } else {
            match cur.get_mut(*seg) {
                Some(next) => cur = next,
                None => return false,
            }
        }
    }
    let Some(obj) = cur.as_object_mut() else {
        return false;
    };
    match op {
        "drop" => {
            obj.remove(*last);
        }
        "null" => {
            obj.insert((*last).to_string(), Value::Null);
        }
        "wrong_type" => {
            // Pick a value guaranteed to have a different JSON kind than the field.
            let replacement = match obj.get(*last) {
                Some(Value::String(_)) => json!(12345),
                Some(Value::Number(_)) => json!("not-a-number"),
                Some(Value::Bool(_)) => json!("not-a-bool"),
                Some(Value::Array(_)) => json!({"not": "a-list"}),
                Some(Value::Object(_)) => json!(["not", "an", "object"]),
                _ => json!({"unexpected": [1, 2, 3]}),
            };
            obj.insert((*last).to_string(), replacement);
        }
        _ => unreachable!(),
    }
    true
}

/// Every reader (FlatSummary, ReportSide, FindingsInput) must agree on whether
/// a flat summary is readable across current and older shapes when any known
/// field is dropped, set to null, or given a wrong type.
#[test]
fn all_readers_agree_across_field_mutation_matrix() {
    let report = rich_csv_report();
    let current: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    let legacy: Value = serde_json::from_str(LEGACY_0_11).unwrap();
    let v014: Value = serde_json::from_str(STRUCT_0_14_1).unwrap();
    let pre010 = minimal_pre_0_10();

    let shapes: [(&str, &Value); 4] = [
        ("current", &current),
        ("legacy_0_11", &legacy),
        ("struct_0_14_1", &v014),
        ("pre_0_10", &pre010),
    ];

    let fields: &[&[&str]] = &[
        &["schema_version"],
        &["source"],
        &["source_type"],
        &["source_format"],
        &["columns_declared"],
        &["execution"],
        &["execution", "engine"],
        &["execution", "recovery_events"],
        &["execution", "rows_processed"],
        &["execution", "columns_detected"],
        &["execution", "scan_time_ms"],
        &["execution", "source_exhausted"],
        &["execution", "truncation_reason"],
        &["execution", "bytes_consumed"],
        &["execution", "throughput_rows_sec"],
        &["execution", "memory_peak_mb"],
        &["execution", "error_count"],
        &["execution", "ragged_row_count"],
        &["execution", "unterminated_quote"],
        &["execution", "nested_records"],
        &["execution", "sampling_applied"],
        &["execution", "sampling_ratio"],
        &["execution", "sampled_row_ranges"],
        &["columns"],
        &["columns", "0", "name"],
        &["columns", "0", "data_type"],
        &["columns", "0", "total_count"],
        &["columns", "0", "null_count"],
        &["columns", "0", "fingerprint"],
        &["columns", "0", "null_percentage"],
        &["columns", "0", "unique_count"],
        &["columns", "0", "unique_count_is_approximate"],
        &["columns", "0", "uniqueness_ratio"],
        &["columns", "0", "invalid_count"],
        &["columns", "0", "type_homogeneity"],
        &["columns", "0", "locale_number_count"],
        &["columns", "0", "zero_padded_count"],
        &["columns", "0", "numeric_date_count"],
        &["columns", "0", "numeric_date_form"],
        &["columns", "0", "pattern_values_checked"],
        &["columns", "0", "native_type"],
        &["columns", "0", "stats"],
        &["columns", "0", "patterns"],
        &["quality"],
        &["quality", "overall_score"],
        &["quality", "assessed_dimensions"],
        &["quality", "dimension_scores"],
        &["quality", "low_sample_warning"],
        &["quality", "exact_dimensions"],
        &["quality", "sampled_dimensions"],
        &["quality", "diagnostic_sampled_dimensions"],
        &["quality", "score_bounds"],
        &["quality", "columns_without_value_checks"],
        &["quality", "score_weights"],
        &["quality", "completeness"],
        &["quality", "consistency"],
        &["quality", "uniqueness"],
        &["quality", "accuracy"],
        &["quality", "timeliness"],
        &["quality", "validity"],
        &["quality", "precision"],
        &["quality_status"],
        &["semantic_hint_bindings"],
        &["metric_semantics"],
        &["struct_parent_null_columns"],
        &["analysis_settings"],
        &["composite_keys"],
        &["generator"],
        &["source_identity"],
        &["csv_metadata"],
    ];

    let live_side = ReportSide::from_report(&report);
    let policy = FindingPolicy::new();

    for (shape_name, base) in shapes {
        // Two refusals agree as well, so the unmodified shape must load.
        let text = base.to_string();
        FlatSummary::from_json(&text).unwrap_or_else(|e| panic!("{shape_name}: {e}"));
        ReportSide::from_summary_json(&text).unwrap_or_else(|e| panic!("{shape_name}: {e}"));
        for field in fields {
            for op in ["drop", "null", "wrong_type"] {
                let mut mutated = base.clone();
                if !mutate_at(&mut mutated, field, op) {
                    continue;
                }
                let text = mutated.to_string();
                let flat_res = FlatSummary::from_json(&text);
                let side_res = ReportSide::from_summary_json(&text);

                assert_eq!(
                    flat_res.is_ok(),
                    side_res.is_ok(),
                    "reader disagreement on {shape_name} {field:?} ({op}): flat={:?} side={:?}",
                    flat_res.as_ref().err(),
                    side_res.as_ref().err()
                );

                if let (Ok(flat), Ok(side)) = (flat_res, side_res) {
                    let counts = [
                        ["columns", "0", "total_count"],
                        ["columns", "0", "null_count"],
                    ];
                    let input = FindingsInput::try_from(&flat);
                    if counts.iter().any(|count| count[..] == **field) {
                        // Readable, but the findings rules need the count.
                        assert!(input.is_err(), "{shape_name} {field:?} ({op})");
                        continue;
                    }
                    let input = input.unwrap();
                    policy.evaluate_input(&input).unwrap_or_else(|e| {
                        panic!("findings failed on {shape_name} {field:?} ({op}): {e}")
                    });
                    let _ = ReportDelta::between_sides(&side, &live_side);
                }
            }
        }
    }
}

/// Issue #1246 comment (2026-11-14): findings() on a CSV summary without
/// `csv_metadata` lists `delimiter_ambiguous` and `header_not_split` as
/// `unrecorded`, matching the native report; a pre-0.14 summary without
/// `source_format` keeps its existing behaviour.
#[test]
fn csv_summary_without_metadata_marks_delimiter_findings_unrecorded() {
    let report = rich_csv_report();
    let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    summary.as_object_mut().unwrap().remove("csv_metadata");

    let flat = FlatSummary::from_json(&summary.to_string()).unwrap();
    let result = FindingPolicy::new()
        .evaluate_input(&FindingsInput::try_from(&flat).unwrap())
        .unwrap();

    for code in [FindingCode::DelimiterAmbiguous, FindingCode::HeaderNotSplit] {
        assert!(
            result
                .not_evaluated
                .iter()
                .any(|entry| entry.code == code && entry.reason == NotEvaluatedReason::Unrecorded),
            "expected {code} to be unrecorded when source_format is csv and csv_metadata is absent; got {:?}",
            result.not_evaluated
        );
    }

    // Compare against the native report stripped of csv_metadata.
    let mut canonical = serde_json::to_value(&report).unwrap();
    canonical["data_source"]
        .as_object_mut()
        .unwrap()
        .remove("csv_metadata");
    let native_stripped: ProfileReport = serde_json::from_value(canonical).unwrap();
    let native_result = FindingPolicy::new().evaluate(&native_stripped).unwrap();
    for code in [FindingCode::DelimiterAmbiguous, FindingCode::HeaderNotSplit] {
        assert!(
            native_result
                .not_evaluated
                .iter()
                .any(|entry| entry.code == code && entry.reason == NotEvaluatedReason::Unrecorded),
            "native baseline should also mark {code} unrecorded"
        );
    }

    // Older summary without source_format keeps existing behaviour (neither listed).
    summary.as_object_mut().unwrap().remove("source_format");
    let older = FlatSummary::from_json(&summary.to_string()).unwrap();
    let older_result = FindingPolicy::new()
        .evaluate_input(&FindingsInput::try_from(&older).unwrap())
        .unwrap();
    for code in [FindingCode::DelimiterAmbiguous, FindingCode::HeaderNotSplit] {
        assert!(
            !older_result
                .not_evaluated
                .iter()
                .any(|entry| entry.code == code),
            "older summary without source_format must not list {code}; got {:?}",
            older_result.not_evaluated
        );
    }
}

/// Issue #1246 comment (2026-11-12): a JSON list in place of an object is
/// refused for `generator` and other structs, in both flat and canonical
/// documents.
#[test]
fn json_list_in_place_of_struct_is_refused_in_flat_and_canonical_reports() {
    let report = rich_csv_report();
    let base_flat: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    let base_canonical: Value = serde_json::to_value(&report).unwrap();

    // Tuple/positional JSON array matching ReportGenerator's fields would
    // previously deserialize via serde_json's SeqAccess fallback.
    let list_cases: &[(&[&str], Value)] = &[
        (&["generator"], json!(["0.15.1", null, false])),
        (&["source_identity"], json!(["v1", null, null])),
        (&["csv_metadata"], json!([",", null, null])),
        (&["metric_semantics"], json!([])),
        (
            &["analysis_settings"],
            json!(["none", {"selection": "all"}]),
        ),
        (
            &["quality", "score_weights"],
            json!([0.25, 0.2, 0.15, 0.15, 0.1, 0.1, 0.05]),
        ),
        (
            &["quality", "completeness"],
            json!([0.0, 100.0, [], 10, null]),
        ),
        (&["columns", "0", "type_homogeneity"], json!([3, 0, 0, 0])),
    ];

    for (path, array_val) in list_cases {
        let mut flat = base_flat.clone();
        if let Some((last, parents)) = path.split_last() {
            let mut cur = &mut flat;
            for seg in parents {
                if let Ok(idx) = seg.parse::<usize>() {
                    cur = &mut cur[idx];
                } else {
                    cur = &mut cur[*seg];
                }
            }
            cur.as_object_mut()
                .unwrap()
                .insert((*last).to_string(), array_val.clone());
        }
        assert!(
            FlatSummary::from_json(&flat.to_string()).is_err(),
            "flat summary accepted JSON list for {path:?}"
        );
        assert!(
            ReportSide::from_summary_json(&flat.to_string()).is_err(),
            "ReportSide accepted JSON list for {path:?}"
        );
    }

    // Canonical ProfileReport shares object-only struct decoding.
    let canonical_cases: &[(&[&str], Value)] = &[
        (&["generator"], json!(["0.15.1", null, false])),
        (&["source_identity"], json!(["v1", null, null])),
        (&["metric_semantics"], json!([])),
        (
            &["analysis_settings"],
            json!(["none", {"selection": "all"}]),
        ),
        (
            &["quality", "metrics", "score_weights"],
            json!([0.25, 0.2, 0.15, 0.15, 0.1, 0.1, 0.05]),
        ),
    ];
    for (path, array_val) in canonical_cases {
        let mut canon = base_canonical.clone();
        if let Some((last, parents)) = path.split_last() {
            let mut cur = &mut canon;
            for seg in parents {
                cur = &mut cur[*seg];
            }
            cur.as_object_mut()
                .unwrap()
                .insert((*last).to_string(), array_val.clone());
        }
        assert!(
            serde_json::from_str::<ProfileReport>(&canon.to_string()).is_err(),
            "canonical ProfileReport accepted JSON list for {path:?}"
        );
    }
}

/// Issue #1246 comment (2026-11-24): omitting `rule_violating_values` while
/// `rule_values_checked > 0`, or omitting `invalid_date_values` while
/// `date_values_checked > 0`, must fail rather than read back as 0.
#[test]
fn omitted_violation_counters_with_positive_checked_are_refused() {
    let report = rich_csv_report();
    let base_flat: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    let base_canon: Value = serde_json::to_value(&report).unwrap();

    // 1. Accuracy: rule_values_checked > 0, rule_violating_values omitted or null -> Err
    for op in ["drop", "null"] {
        let mut flat = base_flat.clone();
        let acc = flat["quality"]["accuracy"].as_object_mut().unwrap();
        acc.insert("rule_values_checked".to_string(), json!(3));
        if op == "drop" {
            acc.remove("rule_violating_values");
        } else {
            acc.insert("rule_violating_values".to_string(), Value::Null);
        }
        assert!(
            FlatSummary::from_json(&flat.to_string()).is_err(),
            "flat summary must refuse {op} rule_violating_values when rule_values_checked > 0"
        );

        let mut canon = base_canon.clone();
        let c_acc = canon["quality"]["metrics"]["accuracy"]
            .as_object_mut()
            .unwrap();
        c_acc.insert("rule_values_checked".to_string(), json!(3));
        if op == "drop" {
            c_acc.remove("rule_violating_values");
        } else {
            c_acc.insert("rule_violating_values".to_string(), Value::Null);
        }
        assert!(
            serde_json::from_str::<ProfileReport>(&canon.to_string()).is_err(),
            "canonical report must refuse {op} rule_violating_values when rule_values_checked > 0"
        );
    }

    // Accuracy legacy case: rule_values_checked == 0 and rule_violating_values omitted -> Ok
    {
        let mut flat = base_flat.clone();
        let acc = flat["quality"]["accuracy"].as_object_mut().unwrap();
        acc.insert("rule_values_checked".to_string(), json!(0));
        acc.remove("rule_violating_values");
        let decoded = FlatSummary::from_json(&flat.to_string()).unwrap();
        assert_eq!(
            decoded
                .quality
                .unwrap()
                .accuracy
                .unwrap()
                .rule_violating_values,
            0
        );
    }

    // 2. Timeliness: date_values_checked > 0, invalid_date_values omitted or null -> Err
    for op in ["drop", "null"] {
        let mut flat = base_flat.clone();
        let tim = flat["quality"]["timeliness"].as_object_mut().unwrap();
        tim.insert("date_values_checked".to_string(), json!(6));
        if op == "drop" {
            tim.remove("invalid_date_values");
        } else {
            tim.insert("invalid_date_values".to_string(), Value::Null);
        }
        assert!(
            FlatSummary::from_json(&flat.to_string()).is_err(),
            "flat summary must refuse {op} invalid_date_values when date_values_checked > 0"
        );

        let mut canon = base_canon.clone();
        let c_tim = canon["quality"]["metrics"]["timeliness"]
            .as_object_mut()
            .unwrap();
        c_tim.insert("date_values_checked".to_string(), json!(6));
        if op == "drop" {
            c_tim.remove("invalid_date_values");
        } else {
            c_tim.insert("invalid_date_values".to_string(), Value::Null);
        }
        assert!(
            serde_json::from_str::<ProfileReport>(&canon.to_string()).is_err(),
            "canonical report must refuse {op} invalid_date_values when date_values_checked > 0"
        );
    }

    // Timeliness legacy case: date_values_checked == 0 and invalid_date_values omitted -> Ok
    {
        let mut flat = base_flat.clone();
        let tim = flat["quality"]["timeliness"].as_object_mut().unwrap();
        tim.insert("date_values_checked".to_string(), json!(0));
        tim.remove("invalid_date_values");
        let decoded = FlatSummary::from_json(&flat.to_string()).unwrap();
        assert_eq!(
            decoded
                .quality
                .unwrap()
                .timeliness
                .unwrap()
                .invalid_date_values,
            0
        );
    }
}

fn nested_list(levels: usize) -> String {
    format!("{}{}", "[".repeat(levels), "]".repeat(levels))
}

#[test]
fn an_unknown_field_loads_however_deeply_it_is_nested() {
    let report = rich_csv_report();
    for text in [
        report.summary_json().unwrap(),
        serde_json::to_string(&report).unwrap(),
    ] {
        let deep = format!("{{\"added_later\":{},{}", nested_list(100), &text[1..]);
        if text.contains("\"data_source\"") {
            let loaded: ProfileReport = serde_json::from_str(&deep).unwrap();
            assert_eq!(
                serde_json::to_value(&loaded).unwrap(),
                serde_json::to_value(&report).unwrap()
            );
        } else {
            FlatSummary::from_json(&deep).unwrap();
            ReportSide::from_summary_json(&deep).unwrap();
        }
    }
}

#[test]
fn a_sampled_row_range_with_a_third_bound_is_refused() {
    let report = rich_csv_report();
    let mut flat: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    let mut native = serde_json::to_value(&report).unwrap();
    for (ranges, accepted) in [(json!([[0, 10]]), true), (json!([[0, 10, 20]]), false)] {
        flat["execution"]["sampled_row_ranges"] = ranges.clone();
        native["execution"]["sampled_row_ranges"] = ranges.clone();
        assert_eq!(
            FlatSummary::from_json(&flat.to_string()).is_ok(),
            accepted,
            "flat {ranges}"
        );
        assert_eq!(
            serde_json::from_value::<ProfileReport>(native.clone()).is_ok(),
            accepted,
            "native {ranges}"
        );
    }
}

#[test]
fn the_last_of_a_repeated_key_wins() {
    let report = rich_csv_report();
    let flat = report.summary_json().unwrap();
    let repeated = |text: &str, key: &str, first: &str| {
        let at = format!("\"{key}\":");
        assert!(text.contains(&at), "{key}");
        text.replace(&at, &format!("\"{key}\":{first},{at}"))
    };

    // The score map, the exact extremes and a derived struct's own field.
    let mut text = repeated(&flat, "completeness", "1.5");
    text = repeated(&text, "rows_processed", "7");
    text = repeated(&text, "missing_values_ratio", "9");
    let written = ReportSide::from_summary_json(&flat).unwrap();
    let against_written = |text: &str| {
        let side = ReportSide::from_summary_json(text).unwrap();
        serde_json::to_value(ReportDelta::between_sides(&written, &side)).unwrap()
    };
    assert_eq!(against_written(&text), against_written(&flat));

    let delta = |min: &str| {
        let mut summary: Value = serde_json::from_str(&flat).unwrap();
        summary["columns"][1]["stats"]["exact"] = json!({"min": "10.5", "max": "30.5"});
        let text = summary
            .to_string()
            .replace("\"min\":\"10.5\"", &format!("\"min\":\"10.5\"{min}"));
        let side = ReportSide::from_summary_json(&text).unwrap();
        serde_json::to_string(&ReportDelta::between_sides(&side, &side)).unwrap()
    };
    assert_ne!(delta(""), delta(",\"min\":null"));

    let native = serde_json::to_string(&report).unwrap();
    let loaded: ProfileReport =
        serde_json::from_str(&repeated(&native, "rows_processed", "7")).unwrap();
    assert_eq!(
        serde_json::to_value(&loaded).unwrap(),
        serde_json::to_value(&report).unwrap()
    );
}

#[test]
fn a_contribution_without_a_component_name_is_refused() {
    let report = rich_csv_report();
    let base: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    let mut checked = 0;
    for block in [
        "completeness",
        "consistency",
        "uniqueness",
        "accuracy",
        "timeliness",
        "validity",
        "precision",
    ] {
        let mut summary = base.clone();
        let Some(entry) = summary["quality"][block]
            .get_mut("contributions")
            .and_then(|entries| entries.get_mut(0))
        else {
            continue;
        };
        checked += 1;
        entry["component"] = json!("added_later");
        FlatSummary::from_json(&summary.to_string()).unwrap();
        summary["quality"][block]["contributions"][0]["component"] = json!("");
        let error = FlatSummary::from_json(&summary.to_string())
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("quality.{block}.contributions[0].component")),
            "{error}"
        );
    }
    assert!(checked >= 6, "only {checked} blocks recorded contributions");
}
