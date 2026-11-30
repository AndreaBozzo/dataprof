use chrono::NaiveDate;
use dataprof::{
    CheckCode, CheckStatus, ProfileReport, Profiler, QualityContribution, QualityDimension,
    QualityMetrics, QualityPolicy, Verdict,
};
use dataprof_core::serde_helpers::rounded_2;
use serde_json::{Value, json};
use std::io::Write;
use tempfile::NamedTempFile;

fn coverage_scale(entry: &Value) -> f64 {
    let Some(sampled) = entry["coverage"].get("sampled") else {
        return 1.0;
    };
    let sample_size = sampled["sample_size"].as_u64().unwrap() as usize;
    let population = sampled["population"].as_u64().unwrap() as usize;
    if sample_size == 0 || sample_size >= population {
        1.0
    } else {
        population as f64 / sample_size as f64
    }
}

fn any_scaled_scored(entries: &[Value]) -> bool {
    entries
        .iter()
        .any(|e| e["scored"].as_bool() == Some(true) && coverage_scale(e) > 1.0)
}

fn sum_scored(entries: &[Value], component: &str) -> (usize, usize) {
    entries
        .iter()
        .filter(|e| {
            e["scored"].as_bool() == Some(true) && e["component"].as_str() == Some(component)
        })
        .fold((0usize, 0usize), |(checked, failing), e| {
            (
                checked + e["checked"].as_u64().unwrap() as usize,
                failing + e["failing"].as_u64().unwrap() as usize,
            )
        })
}

fn sum_scored_weighted(entries: &[Value], component: &str) -> (f64, f64) {
    entries
        .iter()
        .filter(|e| {
            e["scored"].as_bool() == Some(true) && e["component"].as_str() == Some(component)
        })
        .fold((0.0, 0.0), |(checked, failing), e| {
            let scale = coverage_scale(e);
            (
                checked + e["checked"].as_u64().unwrap() as f64 * scale,
                failing + e["failing"].as_u64().unwrap() as f64 * scale,
            )
        })
}

/// Rebuild one dimension score purely from its serialized JSON `contributions` array
/// (with no `column_profiles`).
fn recompute_dimension_score(dimension: &str, entries: &[Value]) -> Option<f64> {
    if any_scaled_scored(entries) {
        match dimension {
            "accuracy" => {
                let (out_checked, out_failing) = sum_scored_weighted(entries, "outliers");
                let (range_checked, range_failing) = sum_scored_weighted(entries, "range_rule");
                let (sign_checked, sign_failing) = sum_scored_weighted(entries, "sign_rule");
                let rule_checked = range_checked + sign_checked;
                let rule_failing = range_failing + sign_failing;
                if out_checked == 0.0 && rule_checked == 0.0 {
                    return None;
                }
                let outlier_share = if out_checked > 0.0 {
                    out_failing / out_checked
                } else {
                    0.0
                };
                let rule_share = if rule_checked > 0.0 {
                    rule_failing / rule_checked
                } else {
                    0.0
                };
                return Some((100.0 - 100.0 * (outlier_share + rule_share)).clamp(0.0, 100.0));
            }
            "timeliness" => {
                let (stale_checked, stale_failing) = sum_scored_weighted(entries, "stale_dates");
                let (future_checked, future_failing) = sum_scored_weighted(entries, "future_dates");
                let (invalid_checked, invalid_failing) =
                    sum_scored_weighted(entries, "invalid_dates");
                let (order_checked, order_failing) = sum_scored_weighted(entries, "ordering");
                let date_checked = future_checked.max(invalid_checked);
                if date_checked == 0.0 {
                    return None;
                }
                let stale_share = if stale_checked > 0.0 {
                    stale_failing / stale_checked
                } else {
                    0.0
                };
                let value_share = (future_failing + invalid_failing) / date_checked;
                let order_share = if order_checked > 0.0 {
                    order_failing / order_checked
                } else {
                    0.0
                };
                return Some(
                    (100.0 - 100.0 * (stale_share + value_share + order_share)).clamp(0.0, 100.0),
                );
            }
            "validity" => {
                let (checked, failing) = sum_scored_weighted(entries, "pattern_mismatch");
                return if checked == 0.0 {
                    None
                } else {
                    Some((100.0 - 100.0 * (failing / checked)).clamp(0.0, 100.0))
                };
            }
            _ => {}
        }
    }
    match dimension {
        "completeness" => {
            let (cell_checked, cell_failing) = sum_scored(entries, "null_cells");
            if cell_checked == 0 {
                return None;
            }
            let cell_score =
                (100.0 - cell_failing as f64 / cell_checked as f64 * 100.0).clamp(0.0, 100.0);
            let (row_checked, row_failing) = sum_scored(entries, "incomplete_rows");
            if row_checked == 0 {
                Some(cell_score)
            } else {
                let row_score = ((row_checked.saturating_sub(row_failing)) as f64
                    / row_checked as f64
                    * 100.0)
                    .clamp(0.0, 100.0);
                Some(((cell_score + row_score) / 2.0).clamp(0.0, 100.0))
            }
        }
        "consistency" => {
            let (values_checked, type_failing) = sum_scored(entries, "type_mismatch");
            if values_checked == 0 {
                return None;
            }
            let type_score = (values_checked.saturating_sub(type_failing)) as f64
                / values_checked as f64
                * 100.0;
            let fmt_failing = sum_scored(entries, "mixed_date_formats").1
                + sum_scored(entries, "mixed_decimal_separators").1
                + sum_scored(entries, "invalid_dates").1;
            let enc_failing = sum_scored(entries, "encoding_artifacts").1;
            let violation_ratio = (fmt_failing + enc_failing) as f64 / values_checked as f64;
            Some((type_score - violation_ratio * 100.0).clamp(0.0, 100.0))
        }
        "uniqueness" => {
            let (dup_checked, dup_failing) = sum_scored(entries, "duplicate_rows");
            let (key_checked, key_failing) = sum_scored(entries, "key_duplicates");
            let mut components = Vec::new();
            if dup_checked > 0 {
                components.push((1.0 - dup_failing as f64 / dup_checked as f64) * 100.0);
            }
            if key_checked > 0 {
                components.push(
                    (key_checked.saturating_sub(key_failing)) as f64 / key_checked as f64 * 100.0,
                );
            }
            if components.is_empty() {
                None
            } else {
                Some((components.iter().sum::<f64>() / components.len() as f64).clamp(0.0, 100.0))
            }
        }
        "accuracy" => {
            let (out_checked, out_failing) = sum_scored(entries, "outliers");
            let (range_checked, range_failing) = sum_scored(entries, "range_rule");
            let (sign_checked, sign_failing) = sum_scored(entries, "sign_rule");
            let rule_checked = range_checked + sign_checked;
            let rule_failing = range_failing + sign_failing;
            if out_checked == 0 && rule_checked == 0 {
                return None;
            }
            let outlier_ratio = if out_checked > 0 {
                out_failing as f64 / out_checked as f64 * 100.0
            } else {
                0.0
            };
            let rule_ratio = if rule_checked > 0 {
                rule_failing as f64 / rule_checked as f64
            } else {
                0.0
            };
            Some((100.0 - outlier_ratio - rule_ratio * 100.0).clamp(0.0, 100.0))
        }
        "timeliness" => {
            let (stale_checked, stale_failing) = sum_scored(entries, "stale_dates");
            let (future_checked, future_failing) = sum_scored(entries, "future_dates");
            let (invalid_checked, invalid_failing) = sum_scored(entries, "invalid_dates");
            let (order_checked, order_failing) = sum_scored(entries, "ordering");
            let date_checked = future_checked.max(invalid_checked);
            if date_checked == 0 {
                return None;
            }
            let stale_ratio = if stale_checked > 0 {
                stale_failing as f64 / stale_checked as f64 * 100.0
            } else {
                0.0
            };
            let value_ratio = (future_failing + invalid_failing) as f64 / date_checked as f64;
            let order_ratio = if order_checked > 0 {
                order_failing as f64 / order_checked as f64
            } else {
                0.0
            };
            Some((100.0 - stale_ratio - (value_ratio + order_ratio) * 100.0).clamp(0.0, 100.0))
        }
        "validity" => {
            let (checked, failing) = sum_scored(entries, "pattern_mismatch");
            if checked == 0 {
                None
            } else {
                Some(
                    ((checked.saturating_sub(failing)) as f64 / checked as f64 * 100.0)
                        .clamp(0.0, 100.0),
                )
            }
        }
        "precision" => {
            let (checked, failing) = sum_scored(entries, "decimal_scale");
            if checked == 0 {
                None
            } else {
                Some(
                    ((checked.saturating_sub(failing)) as f64 / checked as f64 * 100.0)
                        .clamp(0.0, 100.0),
                )
            }
        }
        other => panic!("unknown dimension {other}"),
    }
}

fn write_csv(contents: &str) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

#[test]
fn recompute_scores_from_serialized_contributions_across_all_dimensions() {
    // Exercises all 7 dimensions and all 17 components, including:
    // - overlapping range_rule + positive_columns on `age` (sign_rule must be scored: false)
    // - standalone positive_columns on `amount` (sign_rule must be scored: true)
    // - mixed_date_formats, mixed_decimal_separators, encoding_artifacts, type_mismatch
    // - duplicate_rows and declared key_duplicates
    // - stale_dates, future_dates, invalid_dates, ordering
    // - pattern_mismatch (email) and decimal_scale (price)
    let csv = concat!(
        "id,age,amount,price,email,start_date,end_date,mixed_dates,sep_col,note\n",
        "1,25,10,1.25,a@example.com,2024-01-10,2024-01-20,2024-01-01,1.5,clean\n",
        "2,30,12,2.50,b@example.com,2024-02-10,2024-02-20,2024-02-01,2.5,clean\n",
        "3,35,14,3.75,c@example.com,2024-03-10,2024-03-20,2024-03-01,3.5,clean\n",
        "4,40,16,4.10,d@example.com,2024-04-10,2024-04-20,2024-04-01,4.5,clean\n",
        "5,45,18,5.20,e@example.com,2024-05-10,2024-05-20,2024-05-01,5.5,clean\n",
        "6,-5,-9,6.123,f@example.com,2010-01-01,2010-01-05,15/06/2024,\"1,5\",bad\u{FFFD}text\n",
        "7,200,99999,7.30,not-an-email,2029-01-01,2028-01-01,2024-07-01,6.5,clean\n",
        "8,28,11,8.40,g@example.com,not-a-date,2024-08-20,2024-08-01,7.5,clean\n",
        "8,28,11,8.40,g@example.com,not-a-date,2024-08-20,2024-08-01,7.5,clean\n",
        "9,,13,9.50,h@example.com,2024-09-10,2024-09-20,2024-09-01,8.5,12345\n",
    );
    let file = write_csv(csv);
    let report = Profiler::new()
        .identifier_columns(vec!["id".to_string()])
        .positive_columns(vec!["age".to_string(), "amount".to_string()])
        .temporal_columns(vec!["start_date".to_string(), "end_date".to_string()])
        .temporal_pairs(vec![("start_date".to_string(), "end_date".to_string())])
        .reference_date(NaiveDate::from_ymd_opt(2026, 6, 10).unwrap())
        .analyze_file(file.path())
        .unwrap();

    let json_text = serde_json::to_string(&report).unwrap();
    let doc: Value = serde_json::from_str(&json_text).unwrap();
    let metrics = &doc["quality"]["metrics"];
    let scores = &doc["quality"]["scores"]["dimension_scores"];

    for dim in QualityDimension::all() {
        let name = dim.to_string();
        let entries = metrics[&name]["contributions"]
            .as_array()
            .unwrap_or_else(|| panic!("missing contributions for {name}"));
        assert!(!entries.is_empty(), "empty contributions for {name}");
        let recomputed = recompute_dimension_score(&name, entries).map(rounded_2);
        let reported = scores[&name].as_f64();
        assert_eq!(
            recomputed, reported,
            "recomputed score disagreed for {name}: recomputed={recomputed:?} reported={reported:?}\nentries={entries:?}"
        );
    }
    assert_eq!(scores["precision"], Value::Null);
    assert!(
        metrics["precision"]["contributions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["scored"] == json!(false))
    );

    // Verify all 17 components were emitted.
    let all_components: Vec<(&str, &str)> = QualityDimension::all()
        .iter()
        .flat_map(|dim| {
            let name = dim.to_string();
            metrics[&name]["contributions"]
                .as_array()
                .unwrap()
                .iter()
                .map(move |e| (name.clone(), e["component"].as_str().unwrap().to_string()))
                .collect::<Vec<_>>()
        })
        .map(|(d, c)| {
            (
                Box::leak(d.into_boxed_str()) as &str,
                Box::leak(c.into_boxed_str()) as &str,
            )
        })
        .collect();
    for expected in [
        ("completeness", "null_cells"),
        ("completeness", "incomplete_rows"),
        ("consistency", "type_mismatch"),
        ("consistency", "mixed_date_formats"),
        ("consistency", "mixed_decimal_separators"),
        ("consistency", "encoding_artifacts"),
        ("consistency", "invalid_dates"),
        ("uniqueness", "duplicate_rows"),
        ("uniqueness", "key_duplicates"),
        ("accuracy", "outliers"),
        ("accuracy", "range_rule"),
        ("accuracy", "sign_rule"),
        ("timeliness", "stale_dates"),
        ("timeliness", "future_dates"),
        ("timeliness", "ordering"),
        ("validity", "pattern_mismatch"),
        ("precision", "decimal_scale"),
    ] {
        assert!(
            all_components.contains(&expected),
            "expected component {expected:?} not found"
        );
    }

    // Overlapping `age` has both range_rule (scored: true) and sign_rule (scored: false),
    // while `amount` has sign_rule (scored: true).
    let accuracy_entries = metrics["accuracy"]["contributions"].as_array().unwrap();
    let age_range = accuracy_entries
        .iter()
        .find(|e| e["column"] == "age" && e["component"] == "range_rule")
        .unwrap();
    let age_sign = accuracy_entries
        .iter()
        .find(|e| e["column"] == "age" && e["component"] == "sign_rule")
        .unwrap();
    let amount_sign = accuracy_entries
        .iter()
        .find(|e| e["column"] == "amount" && e["component"] == "sign_rule")
        .unwrap();
    assert_eq!(age_range["scored"], json!(true));
    assert_eq!(age_sign["scored"], json!(false));
    assert_eq!(amount_sign["scored"], json!(true));

    // Column order preserved for null_cells.
    let expected_columns: Vec<&str> = report
        .column_profiles
        .iter()
        .map(|p| p.name.as_str())
        .collect();
    let null_cell_columns: Vec<&str> = metrics["completeness"]["contributions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["component"] == "null_cells")
        .map(|e| e["column"].as_str().unwrap())
        .collect();
    assert_eq!(null_cell_columns, expected_columns);

    // Summary JSON carries identical contributions on every dimension (including uniqueness).
    let summary_doc: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    for dim in QualityDimension::all() {
        let name = dim.to_string();
        assert_eq!(
            summary_doc["quality"][&name]["contributions"],
            doc["quality"]["metrics"][&name]["contributions"],
            "summary_json contributions differed for {name}"
        );
    }

    // Round-trip preserves contributions and scores identically.
    let reloaded: ProfileReport = serde_json::from_str(&json_text).unwrap();
    let reloaded_doc: Value = serde_json::to_value(&reloaded).unwrap();
    for dim in QualityDimension::all() {
        let name = dim.to_string();
        assert_eq!(
            reloaded_doc["quality"]["metrics"][&name]["contributions"],
            doc["quality"]["metrics"][&name]["contributions"],
            "round-trip altered contributions for {name}"
        );
    }
    assert_eq!(reloaded_doc["quality"]["scores"], doc["quality"]["scores"]);
}

#[test]
fn legacy_report_without_contributions_loads_as_none_and_explicit_null_is_rejected() {
    let csv = "id,age,email,hire_date,price\n1,25,a@example.com,2024-01-01,1.25\n2,30,b@example.com,2024-02-01,2.50\n3,35,c@example.com,2024-03-01,3.75\n4,40,d@example.com,2024-04-01,4.10\n";
    let file = write_csv(csv);
    let report = Profiler::new()
        .identifier_columns(vec!["id".to_string()])
        .reference_date(NaiveDate::from_ymd_opt(2026, 6, 10).unwrap())
        .analyze_file(file.path())
        .unwrap();

    let mut legacy = serde_json::to_value(&report).unwrap();
    for dim in QualityDimension::all() {
        let name = dim.to_string();
        legacy["quality"]["metrics"][&name]
            .as_object_mut()
            .unwrap()
            .remove("contributions");
    }
    // Pre-contributions reports scored precision as well; drop saved scores so
    // the legacy fallback scores every metric block as its release did.
    legacy["quality"].as_object_mut().unwrap().remove("scores");

    let restored: ProfileReport = serde_json::from_value(legacy.clone()).unwrap();
    let restored_quality = restored.quality.as_ref().unwrap();
    for dim in QualityDimension::all() {
        assert!(
            restored_quality
                .metrics
                .dimension_contributions(dim)
                .is_none(),
            "legacy report should load {dim} contributions as None"
        );
    }
    assert_eq!(
        restored_quality.scores().dimension_scores["precision"],
        Some(100.0)
    );
    let reserialized = serde_json::to_value(&restored).unwrap();
    for dim in QualityDimension::all() {
        let name = dim.to_string();
        assert!(
            reserialized["quality"]["metrics"][&name]
                .as_object()
                .unwrap()
                .get("contributions")
                .is_none(),
            "re-serialized legacy report must keep {name}.contributions absent"
        );
    }

    // Explicit `contributions: null` must be rejected on every dimension.
    for dim in QualityDimension::all() {
        let name = dim.to_string();
        let mut with_null = legacy.clone();
        with_null["quality"]["metrics"][&name]["contributions"] = Value::Null;
        assert!(
            serde_json::from_value::<ProfileReport>(with_null).is_err(),
            "explicit null contributions on {name} must be rejected"
        );
    }
}

#[test]
fn gate_failure_messages_name_top_three_failing_contributions_without_changing_verdict() {
    let mut csv = String::from("id,hire_date,col_a,col_b,col_c,col_d\n");
    for i in 1..=15 {
        let a = if i <= 12 { "" } else { "x" }; // 12/15 = 80% null
        let b = if i <= 9 { "" } else { "y" }; // 9/15 = 60% null
        let c = if i <= 6 { "" } else { "z" }; // 6/15 = 40% null
        let d = if i <= 3 { "" } else { "w" }; // 3/15 = 20% null
        csv.push_str(&format!("{i},2015-01-{i:02},{a},{b},{c},{d}\n"));
    }
    let file = write_csv(&csv);
    let report = Profiler::new()
        .temporal_columns(vec!["hire_date".to_string()])
        .reference_date(NaiveDate::from_ymd_opt(2026, 6, 10).unwrap())
        .analyze_file(file.path())
        .unwrap();

    // min_dimension_score on timeliness: matches design example verbatim.
    let dim_result = QualityPolicy::new()
        .min_dimension_score(QualityDimension::Timeliness, 90.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(dim_result.verdict, Verdict::Fail);
    let dim_check = dim_result
        .checks
        .iter()
        .find(|c| c.code == CheckCode::MinDimensionScore)
        .unwrap();
    assert_eq!(dim_check.status, CheckStatus::Failed);
    assert!(
        dim_check
            .message
            .contains("timeliness 0.0: hire_date, 15 of 15 dates older than 5 years"),
        "unexpected gate message: {}",
        dim_check.message
    );

    // min_quality_score: top 3 failing scored contributions, worst share first.
    let overall_result = QualityPolicy::new()
        .min_quality_score(99.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(overall_result.verdict, Verdict::Fail);
    let overall_check = overall_result
        .checks
        .iter()
        .find(|c| c.code == CheckCode::MinQualityScore)
        .unwrap();
    assert_eq!(overall_check.status, CheckStatus::Failed);
    assert!(
        overall_check
            .message
            .contains("timeliness 0.0: hire_date, 15 of 15 dates older than 5 years"),
        "missing worst contribution: {}",
        overall_check.message
    );
    assert!(
        overall_check.message.contains("12 of 15 null cells"),
        "missing col_a contribution: {}",
        overall_check.message
    );
    // col_d (20%) is below incomplete_rows (80%), col_a (80%), col_b (60%) — must not appear.
    assert!(
        !overall_check.message.contains("col_d"),
        "should cap at top 3 contributions: {}",
        overall_check.message
    );

    // Stripping contributions keeps the exact same verdict and falls back cleanly.
    let mut legacy = serde_json::to_value(&report).unwrap();
    for dim in QualityDimension::all() {
        let name = dim.to_string();
        if let Some(obj) = legacy["quality"]["metrics"][&name].as_object_mut() {
            obj.remove("contributions");
        }
    }
    // Pre-contributions reports computed scores from legacy metrics directly.
    legacy["quality"].as_object_mut().unwrap().remove("scores");
    let legacy_report: ProfileReport = serde_json::from_value(legacy).unwrap();
    let legacy_result = QualityPolicy::new()
        .min_dimension_score(QualityDimension::Timeliness, 90.0)
        .evaluate(&legacy_report)
        .unwrap();
    assert_eq!(legacy_result.verdict, Verdict::Fail);
    assert_eq!(
        legacy_result.checks[0].message,
        "this dimension's score is below the required minimum"
    );

    // Passing check does not attach failing contributions.
    let pass_result = QualityPolicy::new()
        .min_quality_score(10.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(pass_result.verdict, Verdict::Pass);
    assert!(!pass_result.checks[0].message.contains("hire_date"));
}

#[test]
fn recompute_sampled_mixed_population_from_contributions_alone() {
    // 40,000 rows mixing a sparse exact numeric column (1,000 non-null, 15% outliers)
    // with a dense sampled numeric column (30,000 non-null, 1% outliers).
    // Without `population` weighting, the sparse column carries 3x its true weight.
    let mut csv = String::with_capacity(40_000 * 16);
    csv.push_str("sparse_amount,dense_amount\n");
    for i in 0..40_000usize {
        if i < 1_000 {
            if i < 150 {
                csv.push_str("99999");
            } else {
                csv.push_str(&(10 + (i % 20)).to_string());
            }
        }
        csv.push(',');
        if i < 30_000 {
            if i % 100 == 0 {
                csv.push_str("99999");
            } else {
                csv.push_str(&(10 + (i % 50)).to_string());
            }
        }
        csv.push('\n');
    }
    let file = write_csv(&csv);
    let report = Profiler::new()
        .reference_date(NaiveDate::from_ymd_opt(2026, 6, 10).unwrap())
        .analyze_file(file.path())
        .expect("profile mixed-population 40k CSV");

    let mut doc = serde_json::to_value(&report).unwrap();
    // Drop `column_profiles` completely so recomputation cannot touch them.
    doc.as_object_mut().unwrap().remove("column_profiles");
    let entries = doc["quality"]["metrics"]["accuracy"]["contributions"]
        .as_array()
        .expect("accuracy contributions array");
    // Outliers are unscored diagnostics (`scored: false`), so `dimension_scores.accuracy` is `null`
    // while `coverage` still records the exact vs sampled populations.
    assert!(doc["quality"]["scores"]["dimension_scores"]["accuracy"].is_null());

    let sparse = entries
        .iter()
        .find(|e| e["column"].as_str() == Some("sparse_amount"))
        .expect("sparse_amount contribution");
    let dense = entries
        .iter()
        .find(|e| e["column"].as_str() == Some("dense_amount"))
        .expect("dense_amount contribution");
    assert_eq!(sparse["scored"], json!(false));
    assert_eq!(dense["scored"], json!(false));
    assert_eq!(sparse["coverage"], json!("complete"));
    assert_eq!(
        dense["coverage"],
        json!({"sampled": {"sample_size": 10_000, "population": 30_000}})
    );

    // Recompute purely from serialized JSON `contributions` (no column_profiles) -> None.
    assert_eq!(recompute_dimension_score("accuracy", entries), None);
    let typed: Vec<QualityContribution> =
        serde_json::from_value(Value::Array(entries.clone())).unwrap();
    assert_eq!(
        QualityMetrics::score_dimension_from_contributions(QualityDimension::Accuracy, &typed),
        None
    );

    // Also verify population-weighted recomputation on scored mixed-population entries directly
    // (using `validity` with one complete sparse column and one sampled dense column).
    let mixed_validity = vec![
        QualityContribution {
            column: Some("sparse_email".to_string()),
            component: "pattern_mismatch".to_string(),
            checked: 1_000,
            failing: 150,
            scored: true,
            rule: Default::default(),
            coverage: dataprof::ContributionCoverage::Complete,
        },
        QualityContribution {
            column: Some("dense_email".to_string()),
            component: "pattern_mismatch".to_string(),
            checked: 10_000,
            failing: 100,
            scored: true,
            rule: Default::default(),
            coverage: dataprof::ContributionCoverage::Sampled {
                sample_size: 10_000,
                population: 30_000,
            },
        },
    ];
    let mixed_json: Vec<Value> = mixed_validity
        .iter()
        .map(|c| serde_json::to_value(c).unwrap())
        .collect();
    let expected_weighted = 100.0 - 100.0 * (150.0 + 300.0) / (1_000.0 + 30_000.0);
    let json_weighted = recompute_dimension_score("validity", &mixed_json).unwrap();
    let typed_weighted = QualityMetrics::score_dimension_from_contributions(
        QualityDimension::Validity,
        &mixed_validity,
    )
    .unwrap();
    assert!((json_weighted - expected_weighted).abs() < 1e-9);
    assert!((typed_weighted - expected_weighted).abs() < 1e-9);
    let unweighted = 100.0 - 100.0 * 250.0 / 11_000.0;
    assert!((unweighted - typed_weighted).abs() > 0.5);

    // Round-trip preserves `population`, and missing `population` is rejected by Serde.
    let raw_json = serde_json::to_string(&report).unwrap();
    let restored: ProfileReport = serde_json::from_str(&raw_json).unwrap();
    assert_eq!(
        serde_json::to_value(&restored).unwrap()["quality"]["metrics"]["accuracy"]["contributions"],
        Value::Array(entries.clone())
    );
    let mut bad_doc = serde_json::to_value(&report).unwrap();
    bad_doc["quality"]["metrics"]["accuracy"]["contributions"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|e| e["column"].as_str() == Some("dense_amount"))
        .unwrap()["coverage"] = json!({"sampled": {"sample_size": 10_000}});
    assert!(
        serde_json::from_value::<ProfileReport>(bad_doc).is_err(),
        "sampled coverage missing population must fail deserialization"
    );
}
