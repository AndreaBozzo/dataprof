use std::collections::HashMap;

use dataprof_core::{
    ColumnStats, DataSource, DataType, FileFormat, QualityScoreWeights, TruncationReason,
};
use dataprof_metrics::{QualityMetrics, UniquenessMetrics};
use serde_json::{Value, json};

use super::*;

/// The source-level half of `NonExhaustiveGuards` (#894): every `pub` type
/// declared in this module carries `#[non_exhaustive]`, and so does every
/// variant with named fields inside a `pub enum`. Reading the source keeps
/// the check independent of the variants and fields the types gain, and
/// covers a type or variant added later without a list to update. The
/// findings module shares the gate's evidence and takes the same rule
/// (#909).
#[test]
fn every_public_type_is_non_exhaustive() {
    assert_non_exhaustive(include_str!("../quality_gate.rs"), 15, 6);
    assert_non_exhaustive(include_str!("../findings.rs"), 10, 2);
}

/// `source` declares at least `types` public types and `variants`
/// variants with named fields, all of them `#[non_exhaustive]`.
fn assert_non_exhaustive(source: &str, types: usize, variants_with_fields: usize) {
    let lines: Vec<&str> = source.lines().collect();
    let marked = |i: usize| {
        lines[..i]
            .iter()
            .rev()
            .map(|l| l.trim())
            .take_while(|l| l.starts_with("#[") || l.starts_with("///"))
            .any(|l| l == "#[non_exhaustive]")
    };
    let identifier = |s: &str| -> String {
        s.chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect()
    };
    let mut declared = Vec::new();
    let mut variants = Vec::new();
    let mut unmarked = Vec::new();
    let mut in_enum: Option<String> = None;
    for (i, line) in lines.iter().enumerate() {
        if let Some(enum_name) = &in_enum {
            if *line == "}" {
                in_enum = None;
            } else if let Some(rest) = line.strip_prefix("    ")
                && rest.starts_with(|c: char| c.is_ascii_uppercase())
                && rest.contains(" {")
            {
                let variant = format!("{enum_name}::{}", identifier(rest));
                if !marked(i) {
                    unmarked.push(variant.clone());
                }
                variants.push(variant);
            }
            continue;
        }
        let Some(rest) = line
            .strip_prefix("pub enum ")
            .or_else(|| line.strip_prefix("pub struct "))
        else {
            continue;
        };
        let name = identifier(rest);
        if !marked(i) {
            unmarked.push(name.clone());
        }
        if line.starts_with("pub enum ") {
            in_enum = Some(name.clone());
        }
        declared.push(name);
    }
    // Guard the premise: the scan found the module's types and the
    // variants with named fields at all.
    assert!(declared.len() >= types, "{declared:?}");
    assert!(variants.len() >= variants_with_fields, "{variants:?}");
    assert!(unmarked.is_empty(), "not #[non_exhaustive]: {unmarked:?}");
}
use crate::ReportAssembler;

fn source() -> DataSource {
    DataSource::File {
        path: "drop.csv".to_string(),
        format: FileFormat::Csv,
        size_bytes: 256,
        modified_at: None,
        parquet_metadata: None,
        csv_metadata: None,
    }
}

fn column(name: &str, total: usize, nulls: usize) -> ColumnProfile {
    ColumnProfile::new(name, DataType::String, total, nulls)
}

/// Two columns: `id` clean, `note` one-fifth null.
fn sample_data() -> HashMap<String, Vec<String>> {
    let ids = (1..=5).map(|n| n.to_string()).collect::<Vec<_>>();
    let notes = vec!["a", "b", "c", "d", ""]
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
    HashMap::from([("id".to_string(), ids), ("note".to_string(), notes)])
}

fn complete_report() -> ProfileReport {
    ReportAssembler::new(source(), ExecutionMetadata::new(5, 2, 10))
        .columns(vec![column("id", 5, 0), column("note", 5, 1)])
        .with_quality_data(sample_data())
        .build()
}

#[test]
fn ambiguous_slash_order_only_covers_the_same_year_width() {
    let report = |format: &str| {
        let mut report = complete_report();
        let col = &mut report.column_profiles[0];
        col.data_type = DataType::Date;
        col.date_formats = Some(BTreeMap::from([(format.into(), 5)]));
        report
    };
    let base = ReportSide::from_report(&report("NN/NN/YYYY"));
    let policy = QualityPolicy::new().forbid_date_format_changes(["id"]);
    let mut wrong = vec![];
    for (name, want) in [
        ("MM/DD/YYYY", Verdict::Pass),
        ("DD/MM/YY", Verdict::Fail),
        ("DD/MM/YYYY hh:mm", Verdict::Fail),
    ] {
        let result = policy.evaluate_against(&report(name), &base).unwrap();
        if result.verdict != want {
            wrong.push((name, result.checks));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

fn truncated_report() -> ProfileReport {
    ReportAssembler::new(
        source(),
        ExecutionMetadata::new(5, 2, 10).with_truncation(TruncationReason::MaxRows(5)),
    )
    .columns(vec![column("id", 5, 0), column("note", 5, 1)])
    .with_quality_data(sample_data())
    .build()
}

fn no_quality_report() -> ProfileReport {
    ReportAssembler::new(source(), ExecutionMetadata::new(5, 2, 10))
        .columns(vec![column("id", 5, 0), column("note", 5, 1)])
        .with_quality_data(sample_data())
        .skip_quality()
        .build()
}

#[test]
#[cfg(target_pointer_width = "64")]
fn row_rules_keep_one_row_at_u64_count_boundaries() {
    let mut before = complete_report();
    let mut after = before.clone();
    let rows = usize::MAX;
    let mut wrong = Vec::new();
    for (a, b, limit, code, expected) in [
        (
            rows,
            rows - 1,
            0.0,
            CheckCode::MaxRowCountDrop,
            CheckStatus::Failed,
        ),
        (
            rows - 1,
            rows,
            0.0,
            CheckCode::MaxRowCountGrowth,
            CheckStatus::Failed,
        ),
        (
            rows,
            rows,
            0.0,
            CheckCode::MaxRowCountDrop,
            CheckStatus::Passed,
        ),
        (
            rows,
            rows - 1,
            1e-7,
            CheckCode::MaxRowCountDrop,
            CheckStatus::Passed,
        ),
        (
            1,
            rows,
            1e300,
            CheckCode::MaxRowCountGrowth,
            CheckStatus::Passed,
        ),
        (
            1,
            2,
            f64::from_bits(1),
            CheckCode::MaxRowCountGrowth,
            CheckStatus::Failed,
        ),
    ] {
        before.execution.rows_processed = a;
        after.execution.rows_processed = b;
        let result = QualityPolicy::new()
            .max_row_count_drop(if code == CheckCode::MaxRowCountDrop {
                limit
            } else {
                0.0
            })
            .max_row_count_growth(if code == CheckCode::MaxRowCountGrowth {
                limit
            } else {
                0.0
            })
            .evaluate_against(&after, &ReportSide::from_report(&before))
            .unwrap();
        let got = &result
            .checks
            .iter()
            .find(|check| check.code == code)
            .unwrap()
            .status;
        if *got != expected {
            wrong.push(format!(
                "{code} {a}->{b} at {limit:e}: {got:?}, expected {expected:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn count_comparison_handles_wide_products_and_many_decimal_digits() {
    let max = u128::from(u64::MAX);
    let wide = max * max;
    let cases = [
        (wide, wide, 100.0, true),
        (wide, wide, 99.999_999_999_999_99, false),
        (wide / 2, wide, 50.0, true),
        (wide / 2 + 1, wide, 50.0, false),
        (1, 100, 0.999_999_999_999_999_9, false),
        (1, 100, 1.000_000_000_000_000_2, true),
        (1, 1_000_000_000, 1e-7, true),
        (2, 1_000_000_000, 1e-7, false),
        (1, (max - 1) * (max - 1), 0.0, false),
    ];
    let mut wrong = Vec::new();
    for (difference, baseline, limit, expected) in cases {
        let got = count_change_within_limit(difference, baseline, limit);
        if got != expected {
            wrong.push(format!(
                "{difference}/{baseline} at {limit:e}: {got}, expected {expected}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Every rule on its own leaves a check, whichever side has no columns
/// (#1473). A field added to the policy stops this from compiling until it
/// is listed here.
#[test]
fn every_rule_leaves_a_check_when_there_are_no_columns() {
    let new = QualityPolicy::new;
    let QualityPolicy {
        min_rows: _,
        min_quality_score: _,
        min_dimension_scores: _,
        max_null_percentage: _,
        max_null_percentage_any: _,
        max_null_count: _,
        max_null_count_any: _,
        max_invalid_percentage: _,
        max_invalid_count: _,
        max_duplicate_rows: _,
        unique_columns: _,
        unique_keys: _,
        max_date_age: _,
        max_date_gap: _,
        min_value: _,
        max_value: _,
        column_types: _,
        allowed_values: _,
        require_metrics: _,
        max_quality_score_drop: _,
        max_dimension_score_drops: _,
        max_null_percentage_increase: _,
        max_null_percentage_increase_any: _,
        max_null_count_increase: _,
        max_null_count_increase_any: _,
        forbid_value_changes: _,
        forbid_new_values: _,
        forbid_date_format_changes: _,
        forbid_date_regression: _,
        max_date_lag_increase: _,
        max_unchanged_days: _,
        max_distinct_drop: _,
        max_distinct_drop_any: _,
        max_mean_change: _,
        max_row_count_drop: _,
        max_row_count_growth: _,
        require_columns: _,
        exact_columns: _,
        forbid_removed_columns: _,
        forbid_added_columns: _,
        forbid_findings: _,
        groups: _,
        // Not rules.
        timeliness_clock: _,
        scope: _,
    } = new();
    let policies = [
        new().min_rows(0),
        new().min_quality_score(0.0),
        new().min_dimension_score(QualityDimension::Completeness, 0.0),
        new().max_null_percentage("id", 100.0),
        new().max_null_percentage_any(100.0),
        new().max_null_count("id", 5),
        new().max_null_count_any(5),
        new().max_invalid_percentage("id", 100.0),
        new().max_invalid_count("id", 5),
        new().max_duplicate_rows(5),
        new().unique_columns(["id"]),
        new().unique_keys([["id", "note"]]),
        new().max_date_age("id", 1),
        new().max_date_gap("id", 1),
        new().min_value("id", 0.0),
        new().max_value("id", 9.0),
        new().column_type("id", DataType::String),
        new().allowed_values("id", ["a"]),
        new().require_quality(),
        new().max_quality_score_drop(100.0),
        new().max_dimension_score_drop(QualityDimension::Completeness, 100.0),
        new().max_null_percentage_increase("id", 100.0),
        new().max_null_percentage_increase_any(100.0),
        new().max_null_count_increase("id", 5),
        new().max_null_count_increase_any(5),
        new().forbid_value_changes(["id"]),
        new().forbid_new_values(["id"]),
        new().forbid_date_format_changes(["id"]),
        new().forbid_date_regression(["id"]),
        new().max_date_lag_increase("id", 2),
        new().max_unchanged_days(2),
        new().max_distinct_drop("id", 100.0),
        new().max_distinct_drop_any(100.0),
        new().max_mean_change("id", 100.0),
        new().max_row_count_drop(100.0),
        new().max_row_count_growth(100.0),
        new().require_columns(["id"]),
        new().exact_columns(["id"]),
        new().forbid_removed_columns(),
        new().forbid_added_columns(),
        new().forbid_findings([FindingCode::AllNull]),
        new().groups(GroupPolicy::new(new().min_rows(1))),
        new().groups(GroupPolicy::default().require(["a"])),
        new().groups(GroupPolicy::default().forbid_removed()),
    ];
    let empty = ReportAssembler::new(source(), ExecutionMetadata::new(0, 0, 0)).build();
    let full = complete_report();
    let mut silent = Vec::new();
    for policy in policies {
        for scope in [PolicyScope::FullSource, PolicyScope::Observed] {
            let policy = policy.clone().scope(scope);
            for (report, baseline) in [(&empty, &full), (&full, &empty), (&empty, &empty)] {
                let result = policy
                    .evaluate_against(report, &ReportSide::from_report(baseline))
                    .unwrap();
                if result.checks.is_empty() {
                    silent.push(format!("{policy:?}"));
                }
            }
        }
    }
    assert!(silent.is_empty(), "{}", silent.join("\n"));
}

#[test]
fn first_run_records_every_change_rule_without_deciding_it() {
    let policy = QualityPolicy::new()
        .max_quality_score_drop(1.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 2.0)
        .max_row_count_drop(3.0)
        .max_row_count_growth(4.0)
        .max_null_percentage_increase("note", 5.0)
        .max_null_percentage_increase_any(6.0)
        .max_null_count_increase("note", 7)
        .max_null_count_increase_any(8)
        .forbid_value_changes(["id"])
        .forbid_new_values(["id"])
        .forbid_date_format_changes(["id"])
        .forbid_date_regression(["id"])
        .max_date_lag_increase("id", 2)
        .max_unchanged_days(2)
        .max_distinct_drop("id", 9.0)
        .max_distinct_drop_any(10.0)
        .max_mean_change("id", 11.0)
        .forbid_removed_columns()
        .forbid_added_columns();
    let report = complete_report();
    assert!(matches!(
        policy.evaluate(&report),
        Err(PolicyError::BaselineRequired)
    ));
    let result = policy.evaluate_first_run(&report).unwrap();
    assert_eq!(result.verdict, Verdict::Pass);
    assert_eq!(result.unevaluated().count(), 0);
    assert!(result.baseline_missing);
    assert!(result.baseline.is_none());
    assert_eq!(
        result
            .checks
            .iter()
            .map(|check| (check.code, check.column.as_deref(), check.dimension,))
            .collect::<Vec<_>>(),
        [
            (CheckCode::MaxQualityScoreDrop, None, None),
            (
                CheckCode::MaxDimensionScoreDrop,
                None,
                Some(QualityDimension::Completeness)
            ),
            (CheckCode::MaxRowCountDrop, None, None),
            (CheckCode::MaxRowCountGrowth, None, None),
            (CheckCode::MaxNullPercentageIncrease, Some("note"), None),
            (CheckCode::MaxNullPercentageIncrease, None, None),
            (CheckCode::MaxNullCountIncrease, Some("note"), None),
            (CheckCode::MaxNullCountIncrease, None, None),
            (CheckCode::ForbidValueChanges, Some("id"), None),
            (CheckCode::ForbidNewValues, Some("id"), None),
            (CheckCode::ForbidDateRegression, Some("id"), None),
            (CheckCode::ForbidDateFormatChanges, Some("id"), None),
            (CheckCode::MaxDateLagIncrease, Some("id"), None),
            (CheckCode::MaxUnchangedDays, None, None),
            (CheckCode::MaxDistinctDrop, Some("id"), None),
            (CheckCode::MaxDistinctDrop, None, None),
            (CheckCode::MaxMeanChange, Some("id"), None),
            (CheckCode::ForbidRemovedColumn, None, None),
            (CheckCode::ForbidAddedColumn, None, None),
        ],
    );
    for check in &result.checks {
        assert_eq!(check.status, CheckStatus::NotApplicable);
        assert!(check.observed.is_none() && check.baseline.is_none());
    }
    let json = serde_json::to_value(&result).unwrap();
    assert_eq!(json["baseline_missing"], true);
    assert_eq!(json["checks"][0]["status"], "not_applicable");
    assert!(json.get("baseline").is_none());

    // Change-only policies pass on their first run. Absolute requirements
    // still contribute a violation or an unevaluated check normally.
    let policy = policy.min_rows(6);
    assert_eq!(
        policy.evaluate_first_run(&report).unwrap().verdict,
        Verdict::Fail
    );
    assert_eq!(
        policy
            .evaluate_first_run(&truncated_report())
            .unwrap()
            .verdict,
        Verdict::Inconclusive,
    );
}

/// A report whose uniqueness dimension witnessed `duplicates` duplicate
/// rows, truncated so the evidence behind it is partial.
fn duplicate_report(duplicates: usize, approximate: bool) -> ProfileReport {
    let mut uniqueness = UniquenessMetrics::default();
    uniqueness.duplicate_rows = duplicates;
    uniqueness.rows_checked = 5;
    uniqueness.duplicate_rows_approximate = approximate;
    let mut metrics = QualityMetrics::default();
    metrics.uniqueness = Some(uniqueness);
    ProfileReport::new(
        source(),
        vec![column("id", 5, 0)],
        ExecutionMetadata::new(5, 1, 10).with_truncation(TruncationReason::MaxRows(5)),
        Some(QualityAssessment::exact(metrics)),
    )
}

fn check_for(result: &GateResult, code: CheckCode) -> &Check {
    result
        .checks
        .iter()
        .find(|check| check.code == code)
        .unwrap_or_else(|| panic!("no {code} check in {:?}", result.checks))
}

fn column_check<'a>(result: &'a GateResult, name: &str) -> &'a Check {
    result
        .checks
        .iter()
        .find(|check| check.column.as_deref() == Some(name))
        .unwrap_or_else(|| panic!("no check for column {name}"))
}

/// A report whose quality sample is smaller than the scan: the assembler
/// bifurcates, and the dimensions computed from the reservoir are recorded
/// as sampled while the ones from exact counters are not.
///
/// This is the ordinary large-file shape, not an edge case. It is also the
/// one an execution-metadata-only gate gets wrong: the source *was*
/// exhausted and no row sampler ran, so `source_exhausted` and
/// `sampling_applied` both say the scan covered everything.
fn reservoir_report() -> ProfileReport {
    let mut note = column("note", 100, 20);
    note.patterns = Some(vec![dataprof_core::Pattern::new(
        "Email",
        "",
        3,
        75.0,
        dataprof_core::PatternCategory::Contact,
        0.9,
    )]);
    let data = sample_data();
    let tallies = data
        .iter()
        .map(|(name, values)| {
            (
                name.clone(),
                dataprof_metrics::LexicalTally::from_values(values),
            )
        })
        .collect();
    ReportAssembler::new(source(), ExecutionMetadata::new(100, 2, 10))
        .columns(vec![column("id", 100, 0), note])
        .with_quality_data(data)
        .with_lexical_tallies(tallies)
        .build()
}

#[test]
fn a_reservoir_backed_score_is_decided_on_its_whole_source_interval() {
    let report = reservoir_report();
    assert!(report.execution.source_exhausted);
    assert!(!report.execution.sampling_applied);
    let quality = report.quality.as_ref().expect("quality was computed");
    let sampled = quality
        .sampled_dimensions()
        .expect("a profiling run records its provenance");
    assert!(
        !sampled.is_empty(),
        "the assembler did not bifurcate; this test no longer reaches the \
             case it guards"
    );
    let interval = quality
        .score_bounds()
        .expect("a sampled assessment carries bounds")
        .overall_score
        .expect("every sampled dimension here is bounded");
    assert!(
        interval.lower < interval.upper && interval.upper < 100.0,
        "a five-value sample leaves room on both sides: {interval:?}"
    );
    let decide = |min: f64| {
        let result = QualityPolicy::new()
            .min_quality_score(min)
            .evaluate(&report)
            .unwrap();
        // The scan itself was complete; only the metric's own evidence is
        // not, and a decision on the interval does not pretend otherwise.
        assert_eq!(result.evidence, Evidence::Complete);
        let check = check_for(&result, CheckCode::MinQualityScore).clone();
        assert_eq!(
            check.evidence,
            Evidence::Incomplete {
                reason: EvidenceGap::QualitySampled
            }
        );
        assert_eq!(
            check.bounds.map(|bounds| (bounds.lower, bounds.upper)),
            Some((interval.lower, interval.upper))
        );
        (result.verdict, check)
    };

    let (verdict, _) = decide(interval.lower);
    assert_eq!(verdict, Verdict::Pass);

    let (verdict, check) = decide((interval.lower + interval.upper) / 2.0);
    assert_eq!(verdict, Verdict::Inconclusive);
    assert_eq!(
        check.not_evaluated(),
        Some(&NotEvaluated::EvidenceIncomplete {
            gap: EvidenceGap::QualitySampled
        })
    );

    let (verdict, _) = decide(interval.upper + 0.01);
    assert_eq!(verdict, Verdict::Fail);
}

/// A threshold equal to the value a check shows is met, and a report that
/// was saved and loaded reaches the same verdict (#1085). The live report
/// holds raw scores, the loaded one their two-decimal serialization, so a
/// raw comparison failed `observed 66.67 >= 66.67` live and passed it
/// loaded. Every (report, rule) that goes wrong is collected first.
#[test]
fn a_threshold_at_the_shown_value_passes_live_and_after_a_round_trip() {
    // One value in three missing: completeness and null share are thirds.
    let thirds = ReportAssembler::new(source(), ExecutionMetadata::new(3, 1, 10))
        .columns(vec![column("x", 3, 1)])
        .with_quality_data(HashMap::from([(
            "x".to_string(),
            vec!["1".to_string(), "2".to_string(), String::new()],
        )]))
        .build();
    let mut wrong = Vec::new();
    for (label, report) in [
        ("thirds", thirds),
        ("reservoir", reservoir_report()),
        ("complete", complete_report()),
    ] {
        let loaded: ProfileReport =
            serde_json::from_str(&serde_json::to_string(&report).unwrap()).unwrap();
        let quality = report.quality.as_ref().expect("quality was computed");
        let mut policies = Vec::new();
        // A sampled report's overall rule decides on its interval: the
        // lower-bound case below covers it.
        if quality
            .score_bounds()
            .and_then(|bounds| bounds.overall_score)
            .is_none()
        {
            policies.push((
                "overall".to_string(),
                QualityPolicy::new().min_quality_score(rounded_2(report.quality_score().unwrap())),
            ));
        }
        for (name, score) in &quality.scores().dimension_scores {
            let Some(score) = score else { continue };
            // On a sampled report the full-source rule decides on the
            // interval, so its threshold is the shown lower bound.
            let shown = quality
                .score_bounds()
                .and_then(|bounds| bounds.dimension_scores.get(name).copied().flatten())
                .map_or(*score, |interval| interval.lower);
            let dimension: QualityDimension = name.parse().unwrap();
            policies.push((
                name.clone(),
                QualityPolicy::new().min_dimension_score(dimension, rounded_2(shown)),
            ));
        }
        for column in &report.column_profiles {
            let shown = rounded_2(null_percentage(column).unwrap());
            policies.push((
                format!("null {}", column.name),
                QualityPolicy::new().max_null_percentage(column.name.clone(), shown),
            ));
        }
        if let Some(interval) = quality
            .score_bounds()
            .and_then(|bounds| bounds.overall_score)
        {
            policies.push((
                "overall lower bound".to_string(),
                QualityPolicy::new().min_quality_score(rounded_2(interval.lower)),
            ));
        }
        // A minimum written with more decimals than a check shows is
        // compared as shown: `expected` reads 66.67 for 66.674, so a score
        // shown as 66.67 meets it, as an allowance does for a change.
        if label == "thirds" {
            policies.push((
                "completeness at a third decimal".to_string(),
                QualityPolicy::new().min_dimension_score(QualityDimension::Completeness, 66.674),
            ));
        }
        for (rule, policy) in policies {
            let live = policy.evaluate(&report).unwrap().verdict;
            let reloaded = policy.evaluate(&loaded).unwrap().verdict;
            if live != Verdict::Pass || reloaded != Verdict::Pass {
                wrong.push(format!(
                    "{label} {rule}: live {live:?}, loaded {reloaded:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The interval half of #1085. A bound that rounds up when saved, such as
/// 79.426 shown as 79.43, decided a minimum of 79.43 one way live and the
/// other way loaded: inconclusive then pass at the lower bound, fail then
/// inconclusive at the upper one. The verdict must not change on reload.
#[test]
fn a_bound_that_rounds_up_decides_the_same_live_and_loaded() {
    let mut report = reservoir_report();
    let quality = report.quality.clone().expect("quality was computed");
    let mut bounds = quality
        .score_bounds()
        .expect("a sampled report is bounded")
        .clone();
    let interval = bounds
        .overall_score
        .as_mut()
        .expect("the overall score is bounded");
    // Just below each shown value, so saving rounds both up.
    interval.lower = rounded_2(interval.lower) - 0.004;
    interval.upper = rounded_2(interval.upper) - 0.004;
    let (lower, upper) = (interval.lower, interval.upper);
    assert!(rounded_2(lower) > lower && rounded_2(upper) > upper && lower < upper);
    report.quality = Some(quality.with_score_bounds(Some(bounds)));
    let loaded: ProfileReport =
        serde_json::from_str(&serde_json::to_string(&report).unwrap()).unwrap();

    let mut wrong = Vec::new();
    for (label, min) in [("lower", rounded_2(lower)), ("upper", rounded_2(upper))] {
        let policy = QualityPolicy::new().min_quality_score(min);
        let live = policy.evaluate(&report).unwrap().verdict;
        let reloaded = policy.evaluate(&loaded).unwrap().verdict;
        if live != reloaded {
            wrong.push(format!(
                "min at the shown {label} bound {min}: live {live:?}, loaded {reloaded:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn an_observed_scope_decides_on_the_sampled_score_itself() {
    let report = reservoir_report();
    let score = report.quality_score().unwrap();
    let result = QualityPolicy::new()
        .min_quality_score(score)
        .scope(PolicyScope::Observed)
        .evaluate(&report)
        .unwrap();
    let check = check_for(&result, CheckCode::MinQualityScore);
    assert_eq!(result.verdict, Verdict::Pass);
    assert_eq!(check.bounds, None);
}

#[test]
fn a_sampled_score_without_recorded_bounds_stays_unevaluated() {
    let mut report = reservoir_report();
    let quality = report.quality.take().unwrap();
    report.quality = Some(QualityAssessment::new(quality.metrics, quality.confidence));

    let result = QualityPolicy::new()
        .min_quality_score(1.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(result.verdict, Verdict::Inconclusive);
    assert_eq!(check_for(&result, CheckCode::MinQualityScore).bounds, None);
}

/// Provenance is resolved per component, so a dimension computed from
/// exact counters is still decidable when another one was sampled.
#[test]
fn an_exactly_counted_dimension_survives_another_dimensions_sampling() {
    let report = reservoir_report();
    let sampled = report
        .quality
        .as_ref()
        .expect("quality was computed")
        .sampled_dimensions()
        .expect("a profiling run records its provenance");
    assert!(
        !sampled.iter().any(|label| label == "completeness"),
        "completeness is supposed to come from exact column counters"
    );

    let result = QualityPolicy::new()
        .min_dimension_score(QualityDimension::Completeness, 1.0)
        .min_dimension_score(QualityDimension::Validity, 1.0)
        .evaluate(&report)
        .unwrap();

    assert_eq!(
        result
            .checks
            .iter()
            .find(|check| check.dimension == Some(QualityDimension::Completeness))
            .map(|check| check.evidence),
        Some(Evidence::Complete)
    );
    assert_eq!(
        result
            .checks
            .iter()
            .find(|check| check.dimension == Some(QualityDimension::Validity))
            .map(|check| check.evidence),
        Some(Evidence::Incomplete {
            reason: EvidenceGap::QualitySampled
        })
    );
}

/// A report read back from a document written before dataprof recorded
/// provenance does not say whether its numbers cover every scanned row.
///
/// The compat path used to answer `Exact` for those, which is a claim the
/// document never made: a full-source policy would then rest a verdict on
/// numbers that may have come from a sample. The Python reload path
/// reports the same gap, so the two agree on legacy input.
#[test]
fn a_legacy_document_without_recorded_coverage_is_not_read_as_a_full_scan() {
    let document = serde_json::to_value(complete_report()).expect("serializes");
    let mut legacy = document.clone();
    // Pre-0.10 documents carried the metrics flat, with no confidence.
    legacy["quality"] = document["quality"]["metrics"].clone();
    let report: ProfileReport = serde_json::from_value(legacy).expect("legacy document loads");

    assert_eq!(
        report
            .quality
            .as_ref()
            .expect("the metrics survived")
            .sampled_dimensions(),
        None
    );

    let result = QualityPolicy::new()
        .min_quality_score(1.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(result.verdict, Verdict::Inconclusive);
    let check = check_for(&result, CheckCode::MinQualityScore);
    assert_eq!(
        check.evidence,
        Evidence::Incomplete {
            reason: EvidenceGap::CoverageUnrecorded
        }
    );

    // Asked about what the metrics measured, the same report is decidable.
    let observed = QualityPolicy::new()
        .min_quality_score(1.0)
        .scope(PolicyScope::Observed)
        .evaluate(&report)
        .unwrap();
    assert_eq!(observed.verdict, Verdict::Pass);
}

/// Weights say what reaches the aggregate, not what was measured.
///
/// The overall score renormalizes over the assessed dimensions, so a
/// sampled dimension the weights exclude cannot move it, and reporting the
/// aggregate as sampled because of one would withhold a verdict the number
/// does not depend on. The excluded dimension keeps its own provenance.
#[test]
fn a_zero_weighted_sampled_dimension_does_not_taint_the_overall_score() {
    let mut report = reservoir_report();
    let quality = report.quality.as_mut().expect("quality was computed");
    let sampled = quality
        .sampled_dimensions()
        .expect("a profiling run records its provenance");
    assert!(
        sampled.iter().any(|label| label == "validity"),
        "validity is supposed to come from the reservoir"
    );
    // Completeness is computed from exact column counters, so weighting
    // only it leaves an aggregate that no sampled component reaches.
    quality.metrics.score_weights = QualityScoreWeights {
        completeness: 1.0,
        consistency: 0.0,
        uniqueness: 0.0,
        accuracy: 0.0,
        timeliness: 0.0,
        validity: 0.0,
        precision: 0.0,
    };

    let result = QualityPolicy::new()
        .min_quality_score(1.0)
        .min_dimension_score(QualityDimension::Validity, 1.0)
        .evaluate(&report)
        .unwrap();

    // The aggregate no longer depends on the sampled dimension.
    assert_eq!(
        check_for(&result, CheckCode::MinQualityScore).evidence,
        Evidence::Complete
    );
    // The dimension itself still reports where its number came from.
    assert_eq!(
        check_for(&result, CheckCode::MinDimensionScore).evidence,
        Evidence::Incomplete {
            reason: EvidenceGap::QualitySampled
        }
    );
}

/// A dimension excluded from the aggregate by a zero weight is still
/// measured, and a gate reading its score still needs its provenance.
///
/// Confidence used to be downgraded to `NotAssessed` whenever the
/// *weighted* set was empty, which erased the sampling record for every
/// dimension at once.
#[test]
fn zero_weights_do_not_erase_the_sampling_record() {
    let mut report = reservoir_report();
    let quality = report.quality.as_mut().expect("quality was computed");
    quality.metrics.score_weights = QualityScoreWeights {
        completeness: 0.0,
        consistency: 0.0,
        uniqueness: 0.0,
        accuracy: 0.0,
        timeliness: 0.0,
        validity: 0.0,
        precision: 0.0,
    };
    let reassessed = QualityAssessment::new(quality.metrics.clone(), quality.confidence.clone());

    assert!(reassessed.metrics.assessed_dimensions().is_empty());
    assert!(
        reassessed
            .sampled_dimensions()
            .expect("provenance survives")
            .iter()
            .any(|label| label == "validity"),
        "a measured dimension kept no record of coming from a sample"
    );
}

#[test]
fn met_requirements_pass() {
    let result = QualityPolicy::new()
        .min_quality_score(1.0)
        .max_null_percentage_any(50.0)
        .evaluate(&complete_report())
        .unwrap();

    assert_eq!(result.verdict, Verdict::Pass);
    assert!(result.passed());
    assert_eq!(result.violations().count(), 0);
    assert_eq!(result.unevaluated().count(), 0);
}

#[test]
fn violated_requirement_fails() {
    let result = QualityPolicy::new()
        .max_null_percentage("note", 10.0)
        .evaluate(&complete_report())
        .unwrap();

    assert_eq!(result.verdict, Verdict::Fail);
    assert!(!result.passed());
    let violation = result.violations().next().expect("one violation");
    assert_eq!(violation.code, CheckCode::MaxNullPercentage);
    assert_eq!(violation.column.as_deref(), Some("note"));
    assert_eq!(violation.observed, Some(MetricValue::Percentage(20.0)));
    assert_eq!(
        violation.expected,
        Expectation::AtMost {
            value: MetricValue::Percentage(10.0)
        }
    );
}

/// The named limit decides its own column; the wildcard covers the rest.
#[test]
fn named_limit_overrides_the_wildcard() {
    let result = QualityPolicy::new()
        .max_null_percentage("note", 50.0)
        .max_null_percentage_any(0.0)
        .evaluate(&complete_report())
        .unwrap();

    assert_eq!(result.verdict, Verdict::Pass);
    assert_eq!(result.checks.len(), 2);
    assert_eq!(
        column_check(&result, "note").expected,
        Expectation::AtMost {
            value: MetricValue::Percentage(50.0)
        }
    );
    assert_eq!(
        column_check(&result, "id").expected,
        Expectation::AtMost {
            value: MetricValue::Percentage(0.0)
        }
    );
}

/// Thresholds are percentages. A caller who writes the 0..1 ratio instead
/// would otherwise get a gate that silently never fires.
#[test]
fn thresholds_are_on_the_percentage_scale() {
    let result = QualityPolicy::new()
        .min_quality_score(0.9)
        .evaluate(&complete_report())
        .unwrap();
    assert_eq!(result.verdict, Verdict::Pass);

    let err = QualityPolicy::new()
        .min_quality_score(101.0)
        .evaluate(&complete_report())
        .unwrap_err();
    assert_eq!(
        err,
        PolicyError::ThresholdOutOfRange {
            code: CheckCode::MinQualityScore,
            subject: None,
            value: 101.0,
        }
    );
    assert!(
        QualityPolicy::new()
            .max_null_percentage("id", f64::NAN)
            .validate()
            .is_err()
    );
}

#[test]
fn empty_policy_is_rejected_rather_than_passing_everything() {
    assert_eq!(
        QualityPolicy::new()
            .evaluate(&complete_report())
            .unwrap_err(),
        PolicyError::NoRequirements
    );
}

/// A metric that was never analyzed is not zero and not a pass. The check
/// names the recorded reason, so a pipeline can tell a misconfiguration
/// from an incident.
#[test]
fn unanalyzed_quality_is_inconclusive_not_a_pass() {
    let result = QualityPolicy::new()
        .min_quality_score(90.0)
        .evaluate(&no_quality_report())
        .unwrap();

    assert_eq!(result.verdict, Verdict::Inconclusive);
    assert!(!result.passed());
    let check = check_for(&result, CheckCode::MinQualityScore);
    assert_eq!(check.observed, None);
    assert_eq!(
        check.not_evaluated(),
        Some(&NotEvaluated::QualityUnavailable {
            quality_status: "not_requested".to_string(),
        })
    );
}

/// `require_quality` is how a caller says the absence itself is a failure.
#[test]
fn require_quality_turns_absence_into_a_violation() {
    let result = QualityPolicy::new()
        .require_quality()
        .min_quality_score(90.0)
        .evaluate(&no_quality_report())
        .unwrap();

    assert_eq!(result.verdict, Verdict::Fail);
    let required = check_for(&result, CheckCode::RequireMetric);
    assert!(required.is_violation());
    assert_eq!(required.expected, Expectation::Analyzed);
    assert_eq!(required.observed, None);
}

#[test]
fn require_dimension_fails_when_the_dimension_had_nothing_to_assess() {
    let result = QualityPolicy::new()
        .require_dimension(QualityDimension::Timeliness)
        .evaluate(&complete_report())
        .unwrap();

    assert_eq!(result.verdict, Verdict::Fail);
    assert_eq!(
        check_for(&result, CheckCode::RequireMetric).dimension,
        Some(QualityDimension::Timeliness)
    );
}

/// A dimension that was computed but had nothing to assess is reported as
/// such, separately from quality never having been requested.
#[test]
fn unassessed_dimension_is_distinct_from_unrequested_quality() {
    let result = QualityPolicy::new()
        .min_dimension_score(QualityDimension::Timeliness, 90.0)
        .evaluate(&complete_report())
        .unwrap();

    assert_eq!(result.verdict, Verdict::Inconclusive);
    assert_eq!(
        check_for(&result, CheckCode::MinDimensionScore).not_evaluated(),
        Some(&NotEvaluated::NotAssessed)
    );
}

/// A column the report does not profile is not decided either way: the
/// report does not record whether it was projected away or absent.
#[test]
fn unprofiled_column_is_not_evaluated() {
    let result = QualityPolicy::new()
        .max_null_percentage("absent", 0.0)
        .evaluate(&complete_report())
        .unwrap();

    assert_eq!(result.verdict, Verdict::Inconclusive);
    assert_eq!(
        column_check(&result, "absent").not_evaluated(),
        Some(&NotEvaluated::ColumnNotProfiled)
    );
}

/// The whole point of the scope: a ratio measured over a prefix of the
/// source says nothing about the rows that were never read.
#[test]
fn a_ratio_over_a_partial_scan_cannot_pass_a_full_source_policy() {
    let report = truncated_report();
    let result = QualityPolicy::new()
        .max_null_percentage_any(50.0)
        .evaluate(&report)
        .unwrap();

    assert_eq!(result.verdict, Verdict::Inconclusive);
    assert_eq!(
        result.evidence,
        Evidence::Incomplete {
            reason: EvidenceGap::Truncated
        }
    );
    let check = column_check(&result, "note");
    assert_eq!(
        check.not_evaluated(),
        Some(&NotEvaluated::EvidenceIncomplete {
            gap: EvidenceGap::Truncated
        })
    );
    // The number was still read; it is the generalization that is refused.
    assert_eq!(check.observed, Some(MetricValue::Percentage(20.0)));

    // Asked about the rows that were actually read, the same report passes.
    let observed = QualityPolicy::new()
        .max_null_percentage_any(50.0)
        .scope(PolicyScope::Observed)
        .evaluate(&report)
        .unwrap();
    assert_eq!(observed.verdict, Verdict::Pass);
}

/// Duplicates already seen do not stop being duplicates when more rows are
/// read, so a partial scan can still fail a full-source requirement.
#[test]
fn a_witnessed_duplicate_fails_despite_a_partial_scan() {
    let result = QualityPolicy::new()
        .max_duplicate_rows(0)
        .evaluate(&duplicate_report(2, false))
        .unwrap();

    assert_eq!(result.verdict, Verdict::Fail);
    let check = check_for(&result, CheckCode::MaxDuplicateRows);
    assert_eq!(check.observed, Some(MetricValue::Count(2)));
    assert_eq!(
        check.evidence,
        Evidence::Incomplete {
            reason: EvidenceGap::Truncated
        }
    );
}

/// A clean prefix is not a clean source.
#[test]
fn no_duplicate_in_a_partial_scan_is_not_a_pass() {
    let result = QualityPolicy::new()
        .max_duplicate_rows(0)
        .evaluate(&duplicate_report(0, false))
        .unwrap();

    assert_eq!(result.verdict, Verdict::Inconclusive);
    assert_eq!(
        check_for(&result, CheckCode::MaxDuplicateRows).not_evaluated(),
        Some(&NotEvaluated::EvidenceIncomplete {
            gap: EvidenceGap::Truncated
        })
    );
}

/// An estimated count is not a duplicate anyone saw, so it witnesses
/// nothing and settles neither direction.
#[test]
fn an_estimated_duplicate_count_settles_neither_direction() {
    for (count, max) in [(2, 0), (0, 0), (0, 1)] {
        let report = duplicate_report(count, true);
        let policy = QualityPolicy::new().max_duplicate_rows(max);
        let result = policy.evaluate(&report).unwrap();

        assert_eq!(result.verdict, Verdict::Inconclusive);
        let check = check_for(&result, CheckCode::MaxDuplicateRows);
        assert_eq!(check.not_evaluated(), Some(&NotEvaluated::ApproximateCount));
        assert_eq!(
            check.evidence,
            Evidence::Incomplete {
                reason: EvidenceGap::Truncated
            }
        );
        assert_eq!(check.observed, Some(MetricValue::Count(count)));
        // An older report without a recorded limit still names the limit
        // that would count every scanned row exactly (#1292).
        assert_eq!(
            check.message,
            "the duplicate-row count is an estimate, which can neither witness \
                 duplicates above the allowance nor rule them out. Profile again with \
                 duplicate_rows_exact_limit set to at least 5, the rows checked \
                 (CLI: --duplicate-rows-exact-limit 5)."
        );

        let observed = policy
            .scope(PolicyScope::Observed)
            .evaluate(&report)
            .unwrap();
        assert_eq!(observed.verdict, Verdict::Inconclusive);
        let observed_check = check_for(&observed, CheckCode::MaxDuplicateRows);
        assert_eq!(observed_check.status, check.status);
        assert_eq!(observed_check.message, check.message);
    }
}

/// One null in 20,001 rows shows as a 0.00% null percentage, so a zero
/// percentage limit passes it; the count ceiling decides on the count
/// (#1119).
#[test]
fn a_null_count_ceiling_is_decided_on_the_exact_count() {
    let report = ReportAssembler::new(source(), ExecutionMetadata::new(20_001, 2, 10))
        .columns(vec![column("key", 20_001, 1), column("clean", 20_001, 0)])
        .build();

    let percentage = QualityPolicy::new()
        .max_null_percentage("key", 0.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(percentage.verdict, Verdict::Pass);

    let count = QualityPolicy::new()
        .max_null_count("key", 0)
        .max_null_count_any(0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(count.verdict, Verdict::Fail);
    let key = column_check(&count, "key");
    assert_eq!(key.code, CheckCode::MaxNullCount);
    assert_eq!(key.observed, Some(MetricValue::Count(1)));
    assert_eq!(key.status, CheckStatus::Failed);
    assert_eq!(column_check(&count, "clean").status, CheckStatus::Passed);
}

/// Nulls already counted stay counted, so a partial scan that saw more
/// than allowed fails a full-source rule; one that saw no more than
/// allowed decides nothing about the rows it did not read.
#[test]
fn witnessed_nulls_fail_a_partial_scan_and_a_clean_prefix_does_not_pass() {
    let result = QualityPolicy::new()
        .max_null_count_any(0)
        .evaluate(&truncated_report())
        .unwrap();

    assert_eq!(result.verdict, Verdict::Fail);
    assert_eq!(column_check(&result, "note").status, CheckStatus::Failed);
    assert_eq!(
        column_check(&result, "id").not_evaluated(),
        Some(&NotEvaluated::EvidenceIncomplete {
            gap: EvidenceGap::Truncated
        })
    );

    let observed = QualityPolicy::new()
        .max_null_count("note", 1)
        .scope(PolicyScope::Observed)
        .evaluate(&truncated_report())
        .unwrap();
    assert_eq!(observed.verdict, Verdict::Pass);
}

/// A column with no values read has no null percentage, but it has a null
/// count, zero: a full scan of an empty source decides the count rule.
#[test]
fn a_column_with_no_values_read_has_a_null_count_of_zero() {
    let report = ReportAssembler::new(source(), ExecutionMetadata::new(0, 1, 10))
        .columns(vec![column("key", 0, 0)])
        .build();

    let count = QualityPolicy::new()
        .max_null_count("key", 0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(count.verdict, Verdict::Pass);
    assert_eq!(
        column_check(&count, "key").observed,
        Some(MetricValue::Count(0))
    );

    let percentage = QualityPolicy::new()
        .max_null_percentage("key", 0.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(
        column_check(&percentage, "key").not_evaluated(),
        Some(&NotEvaluated::NotAssessed)
    );
}

/// A named column's ceiling replaces the wildcard for that column, and a
/// named column the report did not profile is not read as zero nulls.
#[test]
fn a_named_null_count_overrides_the_wildcard_and_absence_is_unevaluated() {
    let result = QualityPolicy::new()
        .max_null_count("note", 1)
        .max_null_count("absent", 0)
        .max_null_count_any(0)
        .evaluate(&complete_report())
        .unwrap();

    let checks: Vec<_> = result
        .checks
        .iter()
        .map(|check| (check.column.clone().unwrap(), check.expected))
        .collect();
    assert_eq!(
        checks,
        vec![
            (
                "absent".to_string(),
                Expectation::AtMost {
                    value: MetricValue::Count(0)
                }
            ),
            (
                "note".to_string(),
                Expectation::AtMost {
                    value: MetricValue::Count(1)
                }
            ),
            (
                "id".to_string(),
                Expectation::AtMost {
                    value: MetricValue::Count(0)
                }
            ),
        ]
    );
    assert_eq!(
        column_check(&result, "absent").not_evaluated(),
        Some(&NotEvaluated::ColumnNotProfiled)
    );
    assert_eq!(column_check(&result, "note").status, CheckStatus::Passed);
    assert_eq!(result.verdict, Verdict::Inconclusive);
}

/// A conclusive violation outranks an unevaluated requirement: the gate
/// has an answer even though it could not check everything.
#[test]
fn a_violation_outranks_an_unevaluated_check() {
    let result = QualityPolicy::new()
        .max_duplicate_rows(0)
        .min_dimension_score(QualityDimension::Timeliness, 90.0)
        .evaluate(&duplicate_report(2, false))
        .unwrap();

    assert_eq!(result.verdict, Verdict::Fail);
    assert_eq!(result.unevaluated().count(), 1);
}

/// Evaluation order is fixed by the data, not by the order requirements
/// were added, so the same policy always serializes the same document.
#[test]
fn evaluation_order_does_not_depend_on_insertion_order() {
    let report = complete_report();
    let forward = QualityPolicy::new()
        .max_null_percentage("note", 50.0)
        .max_null_percentage("id", 50.0)
        .evaluate(&report)
        .unwrap();
    let reverse = QualityPolicy::new()
        .max_null_percentage("id", 50.0)
        .max_null_percentage("note", 50.0)
        .evaluate(&report)
        .unwrap();

    assert_eq!(forward, reverse);
    let columns: Vec<_> = forward
        .checks
        .iter()
        .map(|check| check.column.clone().unwrap())
        .collect();
    assert_eq!(columns, vec!["id".to_string(), "note".to_string()]);
}

/// The serialized shape is the contract a CI system reads. Percentages
/// carry the report's 2dp convention; counts stay whole.
#[test]
fn result_serializes_into_the_documented_shape() {
    let report = complete_report();
    let result = QualityPolicy::new()
        .max_null_percentage("note", 10.0)
        .evaluate(&report)
        .unwrap();

    assert_eq!(
        serde_json::to_value(&result).unwrap(),
        json!({
            "schema_version": 1,
            "verdict": "fail",
            "scope": "full_source",
            "evidence": {"coverage": "complete"},
            "checks": [{
                "code": "max_null_percentage",
                "column": "note",
                "expected": {"comparison": "at_most", "value": 10.0},
                "observed": 20.0,
                "scope": "full_source",
                "evidence": {"coverage": "complete"},
                "status": "failed",
                "message": "this column's null percentage is above the allowance",
            }],
            // The report's build and source version, written either way.
            "generator": serde_json::to_value(&report.generator).unwrap(),
            "source_identity": null,
        })
    );
}

#[test]
fn an_unevaluated_check_serializes_its_reason() {
    let result = QualityPolicy::new()
        .min_quality_score(90.0)
        .evaluate(&no_quality_report())
        .unwrap();
    let check = &serde_json::to_value(&result).unwrap()["checks"][0];

    assert_eq!(check["status"], Value::String("not_evaluated".to_string()));
    assert_eq!(
        check["reason"],
        Value::String("quality_unavailable".to_string())
    );
    assert_eq!(
        check["quality_status"],
        Value::String("not_requested".to_string())
    );
    assert!(check.get("observed").is_none());
}

#[test]
fn exact_decimal_vs_f64_comparison_handles_wide_and_boundary_values() {
    use std::cmp::Ordering;

    assert_eq!(cmp_decimal_to_f64("0", 0.0), Some(Ordering::Equal));
    assert_eq!(cmp_decimal_to_f64("-0.0", -0.0), Some(Ordering::Equal));
    assert_eq!(
        cmp_decimal_to_f64("9007199254740993", 9_007_199_254_740_992.0),
        Some(Ordering::Greater)
    );
    assert_eq!(
        cmp_decimal_to_f64("9007199254740992", 9_007_199_254_740_992.0),
        Some(Ordering::Equal)
    );
    assert_eq!(
        cmp_decimal_to_f64("-9007199254740993", -9_007_199_254_740_992.0),
        Some(Ordering::Less)
    );
    assert_eq!(
        cmp_decimal_to_f64("1000000000000000.01", 1_000_000_000_000_000.0),
        Some(Ordering::Greater)
    );
    assert_eq!(
        cmp_decimal_to_f64("999999999999999.99", 1_000_000_000_000_000.0),
        Some(Ordering::Less)
    );
    assert_eq!(cmp_decimal_to_f64("0.1", 0.1), Some(Ordering::Equal));
    assert_eq!(cmp_decimal_to_f64("99.99", 99.99), Some(Ordering::Equal));
    assert_eq!(
        cmp_decimal_to_f64("-999.99", -999.99),
        Some(Ordering::Equal)
    );
    assert_eq!(
        cmp_decimal_to_f64("0.000002", 0.000001),
        Some(Ordering::Greater)
    );
    assert_eq!(cmp_decimal_to_f64("-0.00001", 0.0), Some(Ordering::Less));
    assert_eq!(
        cmp_decimal_to_f64("12345678901234567890123456789012345678", 1e37),
        Some(Ordering::Greater)
    );
    assert_eq!(cmp_decimal_to_f64("not-a-number", 0.0), None);
    assert_eq!(cmp_decimal_to_f64("", 0.0), None);
}

fn numeric_report(
    data_type: DataType,
    stats: dataprof_core::NumericStats,
    execution: ExecutionMetadata,
) -> ProfileReport {
    let mut col = ColumnProfile::new("x", data_type, 2, 0);
    col.unique_count = Some(2);
    col.unique_count_is_approximate = Some(false);
    col.invalid_count = Some(0);
    col.stats = ColumnStats::Numeric(stats);
    ReportAssembler::new(source(), execution)
        .columns(vec![col])
        .build()
}

#[test]
fn value_bounds_fail_on_witnessed_violation() {
    let mut stats = dataprof_core::NumericStats::empty();
    stats.min = -999.99;
    stats.max = 425.0;
    let report = numeric_report(DataType::Float, stats, ExecutionMetadata::new(2, 1, 1));
    let res = QualityPolicy::new()
        .min_value("x", 0.0)
        .max_value("x", 100.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Fail);
    assert_eq!(res.checks[0].status, CheckStatus::Failed);
    assert_eq!(res.checks[1].status, CheckStatus::Failed);
}

#[test]
fn value_bounds_compare_exact_strings_past_f64_precision() {
    let mut stats = dataprof_core::NumericStats::empty();
    stats.min = 9_007_199_254_740_992.0;
    stats.max = 9_007_199_254_740_992.0;
    stats.exact = Some(dataprof_core::ExactNumericStats::new(
        "9007199254740992",
        "9007199254740993",
    ));
    let report = numeric_report(DataType::Integer, stats, ExecutionMetadata::new(2, 1, 1));
    let res = QualityPolicy::new()
        .max_value("x", 9_007_199_254_740_992.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Fail);
    assert_eq!(res.checks[0].status, CheckStatus::Failed);
}

#[test]
fn value_bounds_round_float_extremes_at_round_4() {
    let mut stats = dataprof_core::NumericStats::empty();
    stats.min = -0.00001;
    stats.max = 1.0;
    let report = numeric_report(DataType::Float, stats, ExecutionMetadata::new(2, 1, 1));
    let loaded: ProfileReport =
        serde_json::from_str(&serde_json::to_string(&report).unwrap()).unwrap();
    let live_res = QualityPolicy::new()
        .min_value("x", 0.0)
        .evaluate(&report)
        .unwrap();
    let loaded_res = QualityPolicy::new()
        .min_value("x", 0.0)
        .evaluate(&loaded)
        .unwrap();
    assert_eq!(live_res.verdict, Verdict::Pass);
    assert_eq!(live_res, loaded_res);
}

#[test]
fn value_bounds_partial_scan_within_bound_is_evidence_incomplete() {
    let mut stats = dataprof_core::NumericStats::empty();
    stats.min = 10.0;
    stats.max = 50.0;
    let report = numeric_report(
        DataType::Float,
        stats,
        ExecutionMetadata::new(2, 1, 1)
            .with_truncation(dataprof_core::TruncationReason::MaxRows(2)),
    );
    let full = QualityPolicy::new()
        .min_value("x", 0.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(full.verdict, Verdict::Inconclusive);
    assert_eq!(
        full.checks[0].status,
        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
            gap: EvidenceGap::Truncated
        })
    );
    let observed = QualityPolicy::new()
        .scope(PolicyScope::Observed)
        .min_value("x", 0.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(observed.verdict, Verdict::Pass);
}

#[test]
fn column_type_serializes_equals_expectation_and_type_metric_value() {
    let mut report = numeric_report(
        DataType::Float,
        dataprof_core::NumericStats::empty(),
        ExecutionMetadata::new(2, 1, 1),
    );
    report.column_profiles[0].native_type =
        Some(NativeType::new(NativeType::ARROW, "decimal128(12, 2)"));
    let res = QualityPolicy::new()
        .column_type("x", DataType::Float)
        .evaluate(&report)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Pass);
    let doc = serde_json::to_value(&res).unwrap();
    let check = &doc["checks"][0];
    assert_eq!(check["code"], "column_type");
    assert_eq!(
        check["expected"],
        serde_json::json!({"comparison": "is_type", "value": "float"})
    );
    assert_eq!(check["observed"], "float");
    assert!(
        check["message"]
            .as_str()
            .unwrap()
            .contains("inferred as float from arrow decimal128(12, 2)"),
        "{}",
        check["message"]
    );
}

#[test]
fn column_type_pre_015_sampled_classification_is_quality_sampled_under_full_source() {
    let mut report = numeric_report(
        DataType::Integer,
        dataprof_core::NumericStats::empty(),
        ExecutionMetadata::new(20_000, 1, 1),
    );
    report.column_profiles[0].total_count = 20_000;
    let mut homogeneity = dataprof_core::TypeHomogeneity::default();
    homogeneity.numeric = 10_000;
    report.column_profiles[0].type_homogeneity = Some(homogeneity);
    report.metric_semantics = None;

    let full = QualityPolicy::new()
        .column_type("x", DataType::Integer)
        .evaluate(&report)
        .unwrap();
    assert_eq!(full.verdict, Verdict::Inconclusive);
    assert_eq!(
        full.checks[0].status,
        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
            gap: EvidenceGap::QualitySampled
        })
    );

    let observed = QualityPolicy::new()
        .scope(PolicyScope::Observed)
        .column_type("x", DataType::Integer)
        .evaluate(&report)
        .unwrap();
    assert_eq!(observed.verdict, Verdict::Pass);

    // With a declared fixed schema type, even a sampled pre-0.15 classification settles.
    report.column_profiles[0].native_type = Some(NativeType::new(NativeType::ARROW, "int64"));
    let declared = QualityPolicy::new()
        .column_type("x", DataType::Integer)
        .evaluate(&report)
        .unwrap();
    assert_eq!(declared.verdict, Verdict::Pass);
}

/// A report that records neither `value_facts` nor `type_homogeneity`
/// says nothing about which values typed the column, so a complete scan
/// does not settle the type under `full_source` (review of #1454).
#[test]
fn column_type_unrecorded_classification_is_coverage_unrecorded_under_full_source() {
    let mut report = numeric_report(
        DataType::Integer,
        dataprof_core::NumericStats::empty(),
        ExecutionMetadata::new(20_000, 1, 1),
    );
    report.column_profiles[0].total_count = 20_000;
    report.column_profiles[0].type_homogeneity = None;
    report.metric_semantics = None;

    for expected in [DataType::Integer, DataType::Float] {
        let full = QualityPolicy::new()
            .column_type("x", expected.clone())
            .evaluate(&report)
            .unwrap();
        assert_eq!(
            full.checks[0].status,
            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                gap: EvidenceGap::CoverageUnrecorded
            }),
            "{expected:?}: {}",
            full.checks[0].message
        );
    }

    let observed = QualityPolicy::new()
        .scope(PolicyScope::Observed)
        .column_type("x", DataType::Float)
        .evaluate(&report)
        .unwrap();
    assert_eq!(observed.verdict, Verdict::Fail);

    report.column_profiles[0].native_type = Some(NativeType::new(NativeType::ARROW, "int64"));
    let declared = QualityPolicy::new()
        .column_type("x", DataType::Integer)
        .evaluate(&report)
        .unwrap();
    assert_eq!(declared.verdict, Verdict::Pass);
}

/// Expected values from arbitrary-precision decimals, up to the ends of `f64`
/// where the difference overflows.
#[test]
fn relative_change_is_decided_on_exact_decimals() {
    let max = f64::MAX;
    let cases = [
        (0.1, 0.09, 10.0, true),
        (0.1, 0.0899, 10.0, false),
        (-0.1, -0.11, 10.0, true),
        (-0.1, -0.1101, 10.0, false),
        (1.1, 1.21, 10.0, true),
        (3.0, 4.0, 33.333_333_333_333_33, false),
        (3.0, 4.0, 33.333_333_333_333_34, true),
        (max, -max, 200.0, true),
        (max, -max, 199.999_999_999_999_97, false),
        (0.0001, max, max, false),
        (0.0001, 1e300, 1e305, false),
        (0.0001, 1e300, 1e306, true),
        (max, 0.0001, 100.0, true),
        (max, 0.0, 100.0, true),
        (max, 0.0, 99.999_999_999_999_99, false),
        (max, -0.0001, 100.0, false),
        (5.0, 5.0, 0.0, true),
        (5.0, 5.0001, 0.0, false),
        (0.0, 0.0, 0.0, true),
        (0.0, 0.0001, max, false),
    ];
    let mut wrong = Vec::new();
    for (before, after, percent, expected) in cases {
        let got = relative_change_within(before, after, percent);
        if got != expected {
            wrong.push(format!("{before:e} -> {after:e} at {percent:e}: {got}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
