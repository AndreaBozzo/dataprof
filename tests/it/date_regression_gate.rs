//! Baseline date-regression gate, `forbid_date_regression` (#1523).
//!
//! Fails a named date column whenever its newest date (`max_datetime`) moves
//! earlier than the baseline's. Pair with a lag-aware `max_date_age` ceiling to
//! catch both frozen feeds and backward rollbacks inside the lag window.
//!
//! `python/tests/test_date_regression_gate.py` is the Python twin; it covers
//! Rust/Python JSON parity, the `check()` keyword, the CLI flag and policy key,
//! multi-source refusal, and `--promote` rollback protection.

use std::io::Write;

use dataprof::{
    Check, CheckCode, CheckStatus, EngineType, EvidenceGap, GateResult, MetricPack, MetricValue,
    NaiveDate, NotEvaluated, PolicyError, PolicyScope, ProfileReport, Profiler, QualityPolicy,
    ReportSide, SlashDateOrder, StopCondition, TimelinessClockRule, Verdict,
};
use serde_json::{Value, json};

const BASE_DATES: [&str; 3] = ["2025-12-15", "2025-12-16", "2025-12-17"];

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

fn file(suffix: &str, contents: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

fn csv_text(dates: &[&str]) -> String {
    let body: String = dates
        .iter()
        .enumerate()
        .map(|(i, date)| format!("{date},{i}\n"))
        .collect();
    format!("published_at,x\n{body}")
}

fn records(dates: &[&str]) -> Vec<Value> {
    dates
        .iter()
        .enumerate()
        .map(|(i, date)| json!({ "published_at": date, "x": i }))
        .collect()
}

#[cfg(feature = "parquet")]
fn parquet_file(dates: &[&str]) -> tempfile::NamedTempFile {
    use std::sync::Arc;

    use arrow::array::{Date32Array, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("published_at", DataType::Date32, false),
        Field::new("x", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Date32Array::from(
                dates
                    .iter()
                    .map(|date| (day(date) - epoch).num_days() as i32)
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                (0..dates.len() as i64).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let file = tempfile::NamedTempFile::with_suffix(".parquet").unwrap();
    let mut writer = ArrowWriter::try_new(file.reopen().unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    file
}

/// Profile the same dates through every file route.
fn routes(dates: &[&str]) -> Vec<(String, ProfileReport)> {
    let csv = file(".csv", &csv_text(dates));
    let mut reports = Vec::new();
    for engine in [
        EngineType::Auto,
        EngineType::Incremental,
        EngineType::Columnar,
    ] {
        let report = Profiler::new()
            .engine(engine)
            .analyze_file(csv.path())
            .unwrap_or_else(|e| panic!("[{engine:?}] {e}"));
        reports.push((format!("csv {engine:?}"), report));
    }
    let recs = records(dates);
    let jsonl: String = recs.iter().map(|record| format!("{record}\n")).collect();
    let mut files = vec![
        ("json", file(".json", &Value::from(recs).to_string())),
        ("jsonl", file(".jsonl", &jsonl)),
    ];
    #[cfg(feature = "parquet")]
    files.push(("parquet date32", parquet_file(dates)));
    for (label, source) in files {
        let report = Profiler::new()
            .analyze_file(source.path())
            .unwrap_or_else(|e| panic!("[{label}] {e}"));
        reports.push((label.to_string(), report));
    }
    reports
}

fn check_of(result: &GateResult) -> &Check {
    result
        .checks
        .iter()
        .find(|check| check.code == CheckCode::ForbidDateRegression)
        .expect("a forbid_date_regression check")
}

fn status_tag(check: &Check) -> String {
    match &check.status {
        CheckStatus::Passed => "passed".to_string(),
        CheckStatus::Failed => "failed".to_string(),
        CheckStatus::NotApplicable => "not_applicable".to_string(),
        CheckStatus::NotEvaluated(reason) => serde_json::to_value(reason).unwrap()["reason"]
            .as_str()
            .unwrap()
            .to_string(),
        _ => unreachable!(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Outcome {
    Passed,
    Failed,
    EvidenceIncomplete(EvidenceGap),
}

fn outcome_of(check: &Check) -> Outcome {
    match &check.status {
        CheckStatus::Passed => Outcome::Passed,
        CheckStatus::Failed => Outcome::Failed,
        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap, .. }) => {
            Outcome::EvidenceIncomplete(*gap)
        }
        other => panic!("unexpected check status: {other:?}"),
    }
}

fn evaluate(
    current: &ProfileReport,
    baseline: &ReportSide,
    column: &str,
    scope: PolicyScope,
) -> GateResult {
    QualityPolicy::new()
        .forbid_date_regression([column])
        .scope(scope)
        .evaluate_against(current, baseline)
        .unwrap()
}

/// Later and equal newest dates pass; an earlier newest date fails with the
/// negative calendar-day change. Every file route agrees.
#[test]
fn every_route_passes_later_or_equal_and_fails_earlier_with_day_delta() {
    struct RouteCase {
        label: &'static str,
        dates: &'static [&'static str],
        verdict: Verdict,
        status: &'static str,
        observed: &'static str,
        delta: i64,
    }
    let cases = [
        RouteCase {
            label: "later by 5 days",
            dates: &["2025-12-15", "2025-12-22"],
            verdict: Verdict::Pass,
            status: "passed",
            observed: "2025-12-22",
            delta: 5,
        },
        RouteCase {
            label: "equal newest date",
            dates: &["2025-12-10", "2025-12-17"],
            verdict: Verdict::Pass,
            status: "passed",
            observed: "2025-12-17",
            delta: 0,
        },
        RouteCase {
            label: "earlier by 7 days",
            dates: &["2025-12-01", "2025-12-10"],
            verdict: Verdict::Fail,
            status: "failed",
            observed: "2025-12-10",
            delta: -7,
        },
    ];
    let baseline_routes = routes(&BASE_DATES);
    let mut wrong = Vec::new();
    for case in &cases {
        for ((route, base), (curr_route, curr)) in baseline_routes.iter().zip(routes(case.dates)) {
            assert_eq!(route, &curr_route);
            let result = evaluate(
                &curr,
                &ReportSide::from_report(base),
                "published_at",
                PolicyScope::FullSource,
            );
            let check = check_of(&result);
            let doc = serde_json::to_value(check).unwrap();
            let got = (
                result.verdict,
                status_tag(check),
                doc["observed"].clone(),
                doc["baseline"]["observed"].clone(),
                doc["baseline"]["change"].clone(),
                doc["expected"].clone(),
            );
            let want = (
                case.verdict,
                case.status.to_string(),
                json!(case.observed),
                json!("2025-12-17"),
                json!(case.delta),
                json!({ "comparison": "change_at_least", "value": 0 }),
            );
            if got != want {
                wrong.push(format!(
                    "{} [{route}]: got {got:?}, want {want:?}",
                    case.label
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "wrong decisions:\n{}", wrong.join("\n"));
}

/// The rule reads `ColumnStats::DateTime` directly, so it works without the
/// `quality` pack and regardless of `TimelinessClockRule` or differing
/// reference dates.
#[test]
fn works_without_quality_pack_and_ignores_timeliness_clock() {
    let base_csv = file(".csv", &csv_text(&["2026-01-01", "2026-01-10"]));
    let curr_csv = file(".csv", &csv_text(&["2026-01-01", "2026-01-05"]));

    // No quality pack at all: schema + statistics only.
    let packs = vec![MetricPack::Schema, MetricPack::Statistics];
    let base_no_q = Profiler::new()
        .metric_packs(packs.clone())
        .analyze_file(base_csv.path())
        .unwrap();
    let curr_no_q = Profiler::new()
        .metric_packs(packs)
        .analyze_file(curr_csv.path())
        .unwrap();
    assert!(base_no_q.quality.is_none());
    assert!(curr_no_q.quality.is_none());
    let result = evaluate(
        &curr_no_q,
        &ReportSide::from_report(&base_no_q),
        "published_at",
        PolicyScope::FullSource,
    );
    assert_eq!(result.verdict, Verdict::Fail);
    let check = check_of(&result);
    assert_eq!(check.observed, Some(MetricValue::Date(day("2026-01-05"))));
    assert_eq!(
        check.baseline.unwrap().observed,
        Some(MetricValue::Date(day("2026-01-10")))
    );
    assert_eq!(check.baseline.unwrap().change, Some(MetricValue::Days(-5)));

    // Different fixed reference dates under both Fixed and Rolling clock rules.
    let base_fixed = Profiler::new()
        .reference_date(day("2026-01-15"))
        .analyze_file(base_csv.path())
        .unwrap();
    let curr_fixed = Profiler::new()
        .reference_date(day("2026-03-01"))
        .analyze_file(curr_csv.path())
        .unwrap();
    let mut wrong = Vec::new();
    for clock_rule in [TimelinessClockRule::Fixed, TimelinessClockRule::Rolling] {
        let result = QualityPolicy::new()
            .forbid_date_regression(["published_at"])
            .timeliness_clock(clock_rule)
            .evaluate_against(&curr_fixed, &ReportSide::from_report(&base_fixed))
            .unwrap();
        if result.verdict != Verdict::Fail {
            wrong.push(format!("{clock_rule:?}: got {:?}", result.verdict));
        }
    }
    assert!(wrong.is_empty(), "wrong clock outcomes: {wrong:?}");
}

/// Canonical `0.15.0` baselines decide immediately with zero re-baselining;
/// pre-0.15 text-date baselines fail `date_forms` comparability; native date
/// baselines bypass `date_forms`; flat summaries return `NotInBaseline`.
#[test]
fn release_0_15_0_baseline_decides_while_pre_0_15_text_and_flat_summary_are_inconclusive() {
    let fixture_json =
        include_str!("../fixtures/release_baselines/spaced_datetimes.csv.report.json");
    let baseline_0_15_0: ProfileReport = serde_json::from_str(fixture_json).unwrap();
    assert_eq!(
        baseline_0_15_0
            .generator
            .as_ref()
            .map(|g| g.version.as_str()),
        Some("0.15.0")
    );
    let base_side = ReportSide::from_report(&baseline_0_15_0);

    // `logged_at` in the 0.15.0 fixture has max_datetime = 2026-06-03.
    let mut wrong = Vec::new();
    for (label, max_date, expected_verdict, expected_delta) in [
        ("equal", "2026-06-03", Verdict::Pass, 0_i64),
        ("later", "2026-06-10", Verdict::Pass, 7_i64),
        ("earlier", "2026-06-01", Verdict::Fail, -2_i64),
    ] {
        let csv = file(".csv", &format!("logged_at\n2026-06-01\n{max_date}\n"));
        let current = Profiler::new().analyze_file(csv.path()).unwrap();
        let result = evaluate(&current, &base_side, "logged_at", PolicyScope::FullSource);
        let check = check_of(&result);
        if result.verdict != expected_verdict
            || check.baseline.unwrap().change != Some(MetricValue::Days(expected_delta))
        {
            wrong.push(format!(
                "{label}: verdict={:?}, change={:?}",
                result.verdict,
                check.baseline.unwrap().change
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "0.15.0 fixture errors:\n{}",
        wrong.join("\n")
    );

    // Pre-0.15 text-inferred baseline (missing or older `date_forms`) -> DefinitionNotComparable.
    let current_csv = file(".csv", "logged_at\n2026-06-01\n2026-06-10\n");
    let current = Profiler::new().analyze_file(current_csv.path()).unwrap();
    for (label, override_forms) in [
        ("missing date_forms", None),
        ("single_digit_dates", Some(json!("single_digit_dates"))),
    ] {
        let mut doc: Value = serde_json::from_str(fixture_json).unwrap();
        let semantics = doc["metric_semantics"].as_object_mut().unwrap();
        match override_forms {
            None => {
                semantics.remove("date_forms");
            }
            Some(val) => {
                semantics.insert("date_forms".into(), val);
            }
        }
        let legacy: ProfileReport = serde_json::from_value(doc).unwrap();
        let result = evaluate(
            &current,
            &ReportSide::from_report(&legacy),
            "logged_at",
            PolicyScope::FullSource,
        );
        let check = check_of(&result);
        assert_eq!(result.verdict, Verdict::Inconclusive, "{label}");
        assert!(
            matches!(
                check.not_evaluated(),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. })
                    if definition == "date_forms"
            ),
            "{label}: got {:?}",
            check.not_evaluated()
        );
    }

    // Current flat summary baseline carries DateTime stats and decides (#1526);
    // an older flat summary without `stats` returns NotInBaseline.
    let summary_json = baseline_0_15_0.summary_json().unwrap();
    let summary_side = ReportSide::from_summary_json(&summary_json).unwrap();
    let result = evaluate(
        &current,
        &summary_side,
        "logged_at",
        PolicyScope::FullSource,
    );
    assert_eq!(result.verdict, Verdict::Pass);
    assert_eq!(
        check_of(&result).baseline.unwrap().change,
        Some(MetricValue::Days(7))
    );

    let mut legacy_summary: Value = serde_json::from_str(&summary_json).unwrap();
    for column in legacy_summary["columns"].as_array_mut().unwrap() {
        column.as_object_mut().unwrap().remove("stats");
    }
    let legacy_summary_side = ReportSide::from_summary_json(&legacy_summary.to_string()).unwrap();
    let result = evaluate(
        &current,
        &legacy_summary_side,
        "logged_at",
        PolicyScope::FullSource,
    );
    assert_eq!(result.verdict, Verdict::Inconclusive);
    assert_eq!(
        check_of(&result).not_evaluated(),
        Some(&NotEvaluated::NotInBaseline)
    );

    // Native date columns bypass `date_forms` comparison.
    #[cfg(feature = "parquet")]
    {
        let base_pq = parquet_file(&["2026-06-01", "2026-06-03"]);
        let curr_pq = parquet_file(&["2026-06-01", "2026-06-02"]);
        let mut base_doc =
            serde_json::to_value(Profiler::new().analyze_file(base_pq.path()).unwrap()).unwrap();
        base_doc["metric_semantics"]
            .as_object_mut()
            .unwrap()
            .remove("date_forms");
        let legacy_pq: ProfileReport = serde_json::from_value(base_doc).unwrap();
        let curr_report = Profiler::new().analyze_file(curr_pq.path()).unwrap();
        let result = evaluate(
            &curr_report,
            &ReportSide::from_report(&legacy_pq),
            "published_at",
            PolicyScope::FullSource,
        );
        assert_eq!(result.verdict, Verdict::Fail);
        assert_eq!(
            check_of(&result).baseline.unwrap().change,
            Some(MetricValue::Days(-1))
        );
    }
}

/// Asymmetric full-source proof on partial/capped reads and `PolicyScope::Observed`.
#[test]
fn partial_reads_follow_asymmetric_proof_and_observed_scope_decides() {
    let csv_base = file(".csv", &csv_text(&["2026-06-05", "2026-06-01"]));
    let csv_later = file(".csv", &csv_text(&["2026-06-10", "2026-06-02"]));
    let csv_earlier = file(".csv", &csv_text(&["2026-06-03", "2026-06-01"]));

    let full_csv_base = Profiler::new().analyze_file(csv_base.path()).unwrap();
    let cap_csv_base = Profiler::new()
        .stop_when(StopCondition::MaxRows(1))
        .analyze_file(csv_base.path())
        .unwrap();
    let full_csv_earlier = Profiler::new().analyze_file(csv_earlier.path()).unwrap();
    let cap_csv_later = Profiler::new()
        .stop_when(StopCondition::MaxRows(1))
        .analyze_file(csv_later.path())
        .unwrap();
    let cap_csv_earlier = Profiler::new()
        .stop_when(StopCondition::MaxRows(1))
        .analyze_file(csv_earlier.path())
        .unwrap();

    let mut cases: Vec<(&str, &ProfileReport, &ProfileReport, Outcome, Outcome)> = vec![
        (
            "capped CSV current >= complete CSV baseline",
            &cap_csv_later,
            &full_csv_base,
            Outcome::EvidenceIncomplete(EvidenceGap::Truncated),
            Outcome::Passed,
        ),
        (
            "capped CSV current < complete CSV baseline",
            &cap_csv_earlier,
            &full_csv_base,
            Outcome::EvidenceIncomplete(EvidenceGap::Truncated),
            Outcome::Failed,
        ),
        (
            "complete CSV current < capped CSV baseline (unsettled type)",
            &full_csv_earlier,
            &cap_csv_base,
            Outcome::EvidenceIncomplete(EvidenceGap::Truncated),
            Outcome::Failed,
        ),
    ];

    #[cfg(feature = "parquet")]
    let (full_pq_base, cap_pq_base, full_pq_later, full_pq_earlier, cap_pq_later, cap_pq_earlier) = {
        // A capped Parquet read may sample any row across the file, so both
        // rows carry the scenario's date to fix the observed max_datetime.
        let pq_base = parquet_file(&["2026-06-05", "2026-06-05"]);
        let pq_later = parquet_file(&["2026-06-10", "2026-06-10"]);
        let pq_earlier = parquet_file(&["2026-06-03", "2026-06-03"]);
        (
            Profiler::new().analyze_file(pq_base.path()).unwrap(),
            Profiler::new()
                .stop_when(StopCondition::MaxRows(1))
                .analyze_file(pq_base.path())
                .unwrap(),
            Profiler::new().analyze_file(pq_later.path()).unwrap(),
            Profiler::new().analyze_file(pq_earlier.path()).unwrap(),
            Profiler::new()
                .stop_when(StopCondition::MaxRows(1))
                .analyze_file(pq_later.path())
                .unwrap(),
            Profiler::new()
                .stop_when(StopCondition::MaxRows(1))
                .analyze_file(pq_earlier.path())
                .unwrap(),
        )
    };
    #[cfg(feature = "parquet")]
    {
        cases.extend([
            (
                "capped Parquet date32 current >= complete baseline",
                &cap_pq_later,
                &full_pq_base,
                Outcome::Passed,
                Outcome::Passed,
            ),
            (
                "capped Parquet date32 current < complete baseline",
                &cap_pq_earlier,
                &full_pq_base,
                Outcome::EvidenceIncomplete(EvidenceGap::Truncated),
                Outcome::Failed,
            ),
            (
                "complete current < capped Parquet date32 baseline",
                &full_pq_earlier,
                &cap_pq_base,
                Outcome::Failed,
                Outcome::Failed,
            ),
            (
                "complete current >= capped Parquet date32 baseline",
                &full_pq_later,
                &cap_pq_base,
                Outcome::EvidenceIncomplete(EvidenceGap::Truncated),
                Outcome::Passed,
            ),
            (
                "both sides capped Parquet date32 (d_b >= d_a)",
                &cap_pq_later,
                &cap_pq_base,
                Outcome::EvidenceIncomplete(EvidenceGap::Truncated),
                Outcome::Passed,
            ),
            (
                "both sides capped Parquet date32 (d_b < d_a)",
                &cap_pq_earlier,
                &cap_pq_base,
                Outcome::EvidenceIncomplete(EvidenceGap::Truncated),
                Outcome::Failed,
            ),
        ]);
    }

    let mut wrong = Vec::new();
    for (label, current, baseline, full_expected, observed_expected) in cases {
        let base_side = ReportSide::from_report(baseline);
        let full_res = evaluate(current, &base_side, "published_at", PolicyScope::FullSource);
        let obs_res = evaluate(current, &base_side, "published_at", PolicyScope::Observed);
        let full_got = outcome_of(check_of(&full_res));
        let obs_got = outcome_of(check_of(&obs_res));
        if full_got != full_expected {
            wrong.push(format!(
                "{label} [full_source]: got {full_got:?}, want {full_expected:?}"
            ));
        }
        if obs_got != observed_expected {
            wrong.push(format!(
                "{label} [observed]: got {obs_got:?}, want {observed_expected:?}"
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "partial read errors:\n{}",
        wrong.join("\n")
    );
}

/// Unsettled `SlashDateOrder::AssumedDayFirst` and `MonthFirst` on a partial
/// read (sampled date statistics) leave `FullSource` inconclusive while
/// `Observed` decides; settled `DayFirst` decides.
#[test]
fn unsettled_slash_date_order_on_partial_read_is_evidence_incomplete() {
    let base_csv = file(".csv", "published_at\n2026-01-01\n2026-06-01\n");
    let curr_later_csv = file(".csv", "published_at\n2026-01-01\n2026-08-01\n");
    let curr_earlier_csv = file(".csv", "published_at\n2026-01-01\n2026-03-01\n");
    let full_base = Profiler::new().analyze_file(base_csv.path()).unwrap();
    let full_later = Profiler::new().analyze_file(curr_later_csv.path()).unwrap();
    let full_earlier = Profiler::new()
        .analyze_file(curr_earlier_csv.path())
        .unwrap();

    // Synthesize a partial date-statistics report (pre-date_statistics sampled
    // stats, complete scan, full classification on 0.15 `value_facts` so only
    // `slash_date_order` separates settled vs unsettled).
    let make_sampled_order = |report: &ProfileReport, order: SlashDateOrder| -> ProfileReport {
        let mut doc = serde_json::to_value(report).unwrap();
        doc["metric_semantics"]
            .as_object_mut()
            .unwrap()
            .remove("date_statistics");
        let col = &mut doc["column_profiles"][0];
        col["total_count"] = json!(20_000);
        col["null_count"] = json!(0);
        col["type_homogeneity"] = json!({
            "date": 10_000,
            "numeric": 0,
            "text": 0,
            "boolean": 0,
        });
        col["stats"]["DateTime"]["slash_date_order"] = serde_json::to_value(order).unwrap();
        serde_json::from_value(doc).unwrap()
    };

    let mut wrong = Vec::new();
    for (order, settled) in [
        (SlashDateOrder::AssumedDayFirst, false),
        (SlashDateOrder::MonthFirst, false),
        (SlashDateOrder::DayFirst, true),
        (SlashDateOrder::Mixed, true),
    ] {
        // Direction 1: partial current with d_b >= d_a against complete baseline.
        let sampled_later = make_sampled_order(&full_later, order);
        let full_res = evaluate(
            &sampled_later,
            &ReportSide::from_report(&full_base),
            "published_at",
            PolicyScope::FullSource,
        );
        let want_pass = if settled {
            Outcome::Passed
        } else {
            Outcome::EvidenceIncomplete(EvidenceGap::QualitySampled)
        };
        if outcome_of(check_of(&full_res)) != want_pass {
            wrong.push(format!(
                "partial current {order:?} [full_source]: got {:?}, want {want_pass:?}",
                check_of(&full_res).status
            ));
        }
        let obs_res = evaluate(
            &sampled_later,
            &ReportSide::from_report(&full_base),
            "published_at",
            PolicyScope::Observed,
        );
        if outcome_of(check_of(&obs_res)) != Outcome::Passed {
            wrong.push(format!(
                "partial current {order:?} [observed]: got {:?}",
                check_of(&obs_res).status
            ));
        }

        // Direction 2: complete current with d_b < d_a against partial baseline.
        let sampled_base = make_sampled_order(&full_base, order);
        let full_res = evaluate(
            &full_earlier,
            &ReportSide::from_report(&sampled_base),
            "published_at",
            PolicyScope::FullSource,
        );
        let want_fail = if settled {
            Outcome::Failed
        } else {
            Outcome::EvidenceIncomplete(EvidenceGap::QualitySampled)
        };
        if outcome_of(check_of(&full_res)) != want_fail {
            wrong.push(format!(
                "partial baseline {order:?} [full_source]: got {:?}, want {want_fail:?}",
                check_of(&full_res).status
            ));
        }
        let obs_res = evaluate(
            &full_earlier,
            &ReportSide::from_report(&sampled_base),
            "published_at",
            PolicyScope::Observed,
        );
        if outcome_of(check_of(&obs_res)) != Outcome::Failed {
            wrong.push(format!(
                "partial baseline {order:?} [observed]: got {:?}",
                check_of(&obs_res).status
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "slash-order errors:\n{}",
        wrong.join("\n")
    );
}

/// Text-typed columns (`YYYY-MM` #815), format migrations, absent columns,
/// all-null date columns, and malformed `max_datetime` values.
#[test]
fn text_typed_columns_format_migrations_absent_and_malformed_dates() {
    let ym_csv = file(".csv", "published_at,x\n2025-01,1\n2025-02,2\n");
    let iso_csv = file(".csv", "published_at,x\n2025-01-01,1\n2025-02-01,2\n");
    let ym_report = Profiler::new().analyze_file(ym_csv.path()).unwrap();
    let iso_report = Profiler::new().analyze_file(iso_csv.path()).unwrap();

    // Current YYYY-MM (text) against YYYY-MM baseline -> NotAssessed.
    let res = evaluate(
        &ym_report,
        &ReportSide::from_report(&ym_report),
        "published_at",
        PolicyScope::FullSource,
    );
    assert_eq!(res.verdict, Verdict::Inconclusive);
    let check = check_of(&res);
    assert_eq!(check.not_evaluated(), Some(&NotEvaluated::NotAssessed));
    assert!(check.message.contains("not typed as a date"));

    // Format migration: current ISO Date against baseline YYYY-MM text -> NotInBaseline.
    let res = evaluate(
        &iso_report,
        &ReportSide::from_report(&ym_report),
        "published_at",
        PolicyScope::FullSource,
    );
    assert_eq!(res.verdict, Verdict::Inconclusive);
    let check = check_of(&res);
    assert_eq!(check.not_evaluated(), Some(&NotEvaluated::NotInBaseline));
    assert!(check.message.contains("no newest date"));
    assert_eq!(check.observed, Some(MetricValue::Date(day("2025-02-01"))));

    // Missing current column -> ColumnNotProfiled; missing baseline column -> NotInBaseline.
    let extra_csv = file(".csv", "published_at,other\n2025-02-01,2025-02-01\n");
    let extra_report = Profiler::new().analyze_file(extra_csv.path()).unwrap();
    let missing_curr = evaluate(
        &iso_report,
        &ReportSide::from_report(&extra_report),
        "other",
        PolicyScope::FullSource,
    );
    assert_eq!(
        check_of(&missing_curr).not_evaluated(),
        Some(&NotEvaluated::ColumnNotProfiled)
    );
    let missing_base = evaluate(
        &extra_report,
        &ReportSide::from_report(&iso_report),
        "other",
        PolicyScope::FullSource,
    );
    assert_eq!(
        check_of(&missing_base).not_evaluated(),
        Some(&NotEvaluated::NotInBaseline)
    );

    // Malformed max_datetime on current vs baseline.
    let mut bad_doc = serde_json::to_value(&iso_report).unwrap();
    bad_doc["column_profiles"][0]["stats"]["DateTime"]["max_datetime"] = json!("not-a-date");
    let bad_report: ProfileReport = serde_json::from_value(bad_doc).unwrap();

    let bad_curr = evaluate(
        &bad_report,
        &ReportSide::from_report(&iso_report),
        "published_at",
        PolicyScope::FullSource,
    );
    assert_eq!(
        check_of(&bad_curr).not_evaluated(),
        Some(&NotEvaluated::NotAssessed)
    );
    assert!(check_of(&bad_curr).message.contains("YYYY-MM-DD"));

    let bad_base = evaluate(
        &iso_report,
        &ReportSide::from_report(&bad_report),
        "published_at",
        PolicyScope::FullSource,
    );
    assert_eq!(
        check_of(&bad_base).not_evaluated(),
        Some(&NotEvaluated::NotInBaseline)
    );
    assert!(check_of(&bad_base).message.contains("YYYY-MM-DD"));
}

/// Without a baseline, `evaluate` returns `PolicyError::BaselineRequired` and
/// `evaluate_first_run` records `CheckStatus::NotApplicable`.
#[test]
fn first_run_requires_baseline_or_marks_not_applicable() {
    let csv = file(".csv", &csv_text(&BASE_DATES));
    let report = Profiler::new().analyze_file(csv.path()).unwrap();
    let policy = QualityPolicy::new().forbid_date_regression(["published_at"]);

    assert!(matches!(
        policy.evaluate(&report),
        Err(PolicyError::BaselineRequired)
    ));

    let first = policy.evaluate_first_run(&report).unwrap();
    assert_eq!(first.verdict, Verdict::Pass);
    assert!(first.baseline_missing);
    assert!(first.baseline.is_none());
    let check = check_of(&first);
    assert_eq!(check.status, CheckStatus::NotApplicable);
    assert_eq!(
        serde_json::to_value(check).unwrap()["expected"],
        json!({ "comparison": "change_at_least", "value": 0 })
    );
    assert_eq!(check.message, "no baseline was used for this run");
}
