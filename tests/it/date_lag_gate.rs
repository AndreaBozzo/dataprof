//! Baseline-relative date-lag freshness gate, `max_date_lag_increase` (#1533).
//!
//! Fails a named date column when its lag behind the timeliness reference date
//! (`reference_date - max_datetime`) exceeds the baseline's carried lag by more
//! than the configured calendar-day tolerance. Promoting through
//! `ProfileReport::for_promotion` carries the baseline's lag forward while
//! `max_datetime` has not advanced so a frozen feed cannot creep across
//! repeated promoted runs.

use std::io::Write;

use dataprof::{
    Check, CheckCode, CheckStatus, EvidenceGap, GateResult, MetricPack, MetricValue, NaiveDate,
    NotEvaluated, PolicyError, PolicyScope, ProfileReport, Profiler, QualityPolicy, ReportSide,
    SlashDateOrder, StopCondition, Verdict,
};
use serde_json::Value;

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

fn csv_file(dates: &[&str]) -> tempfile::NamedTempFile {
    let mut body = String::from("published_at,x\n");
    for (i, date) in dates.iter().enumerate() {
        body.push_str(&format!("{date},{i}\n"));
    }
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(body.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

fn profile_csv(dates: &[&str], reference_date: &str) -> ProfileReport {
    let file = csv_file(dates);
    Profiler::new()
        .reference_date(day(reference_date))
        .analyze_file(file.path())
        .unwrap()
}

#[cfg(feature = "parquet")]
fn profile_parquet(dates: &[&str], reference_date: &str, max_rows: Option<u64>) -> ProfileReport {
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

    let mut profiler = Profiler::new().reference_date(day(reference_date));
    if let Some(limit) = max_rows {
        profiler = profiler.stop_when(StopCondition::MaxRows(limit));
    }
    profiler.analyze_file(file.path()).unwrap()
}

fn lag_check(result: &GateResult) -> &Check {
    result
        .checks
        .iter()
        .find(|check| check.code == CheckCode::MaxDateLagIncrease)
        .expect("max_date_lag_increase check present")
}

fn roundtrip(report: &ProfileReport) -> ProfileReport {
    serde_json::from_str(&report.to_json().unwrap()).unwrap()
}

#[test]
fn stalled_feed_fails_across_repeated_promoted_runs() {
    let policy = QualityPolicy::new()
        .min_rows(1)
        .max_date_lag_increase("published_at", 2);

    // Day 0 (2026-06-10): newest date 2026-06-07 -> normal publication lag of 3 days.
    let run0 = profile_csv(&["2026-06-05", "2026-06-07"], "2026-06-10");
    assert_eq!(
        run0.date_lag_days
            .as_ref()
            .and_then(|lags| lags.get("published_at")),
        Some(&3)
    );
    let first = policy.evaluate_first_run(&run0).unwrap();
    assert_eq!(first.verdict, Verdict::Pass);
    assert_eq!(lag_check(&first).status, CheckStatus::NotApplicable);
    let mut baseline = roundtrip(&run0);

    // Day 1 (2026-06-11): feed stalls at 2026-06-07 (lag 4, increase +1 <= 2) -> pass and promote.
    let run1 = profile_csv(&["2026-06-05", "2026-06-07"], "2026-06-11");
    let base_side = ReportSide::from_report(&baseline);
    let res1 = policy.evaluate_against(&run1, &base_side).unwrap();
    assert_eq!(res1.verdict, Verdict::Pass);
    let c1 = lag_check(&res1);
    assert_eq!(c1.observed, Some(MetricValue::Days(4)));
    assert_eq!(c1.baseline.unwrap().observed, Some(MetricValue::Days(3)));
    assert_eq!(c1.baseline.unwrap().change, Some(MetricValue::Days(1)));
    baseline = roundtrip(&run1.for_promotion(&base_side));
    // Promoted report carries the original lag (3), not the drifted lag (4).
    assert_eq!(
        baseline
            .date_lag_days
            .as_ref()
            .and_then(|lags| lags.get("published_at")),
        Some(&3)
    );

    // Day 2 (2026-06-12): still stalled at 2026-06-07 (lag 5, increase +2 <= 2) -> pass and promote.
    let run2 = profile_csv(&["2026-06-05", "2026-06-07"], "2026-06-12");
    let base_side = ReportSide::from_report(&baseline);
    let res2 = policy.evaluate_against(&run2, &base_side).unwrap();
    assert_eq!(res2.verdict, Verdict::Pass);
    let c2 = lag_check(&res2);
    assert_eq!(c2.observed, Some(MetricValue::Days(5)));
    assert_eq!(c2.baseline.unwrap().observed, Some(MetricValue::Days(3)));
    assert_eq!(c2.baseline.unwrap().change, Some(MetricValue::Days(2)));
    baseline = roundtrip(&run2.for_promotion(&base_side));
    assert_eq!(
        baseline
            .date_lag_days
            .as_ref()
            .and_then(|lags| lags.get("published_at")),
        Some(&3)
    );

    // Day 3 (2026-06-13): still stalled at 2026-06-07 (lag 6, increase +3 > 2) -> FAIL.
    let run3 = profile_csv(&["2026-06-05", "2026-06-07"], "2026-06-13");
    let base_side = ReportSide::from_report(&baseline);
    let res3 = policy.evaluate_against(&run3, &base_side).unwrap();
    assert_eq!(res3.verdict, Verdict::Fail);
    let c3 = lag_check(&res3);
    assert_eq!(c3.status, CheckStatus::Failed);
    assert_eq!(c3.observed, Some(MetricValue::Days(6)));
    assert_eq!(c3.baseline.unwrap().observed, Some(MetricValue::Days(3)));
    assert_eq!(c3.baseline.unwrap().change, Some(MetricValue::Days(3)));

    // Day 3 recovery: newest date advances to 2026-06-10 (lag 3, increase 0 <= 2) -> PASS
    // and refreshes carried lag on promotion.
    let run3_recovered = profile_csv(&["2026-06-05", "2026-06-10"], "2026-06-13");
    let res3_ok = policy
        .evaluate_against(&run3_recovered, &base_side)
        .unwrap();
    assert_eq!(res3_ok.verdict, Verdict::Pass);
    let promoted = roundtrip(&run3_recovered.for_promotion(&base_side));
    assert_eq!(
        promoted
            .date_lag_days
            .as_ref()
            .and_then(|lags| lags.get("published_at")),
        Some(&3)
    );
}

#[test]
fn stable_publication_lag_passes_without_hand_tuned_max_date_age() {
    let policy = QualityPolicy::new().max_date_lag_increase("published_at", 2);

    // Source always publishes 30 days behind the run date.
    let mut baseline = profile_csv(&["2026-05-01", "2026-05-11"], "2026-06-10");
    assert_eq!(
        baseline
            .date_lag_days
            .as_ref()
            .and_then(|lags| lags.get("published_at")),
        Some(&30)
    );

    for (newest, ref_date) in [
        ("2026-05-12", "2026-06-11"),
        ("2026-05-13", "2026-06-12"),
        ("2026-05-14", "2026-06-13"),
        ("2026-05-14", "2026-06-14"), // 1-day jitter: lag 31 (+1 <= 2)
        ("2026-05-16", "2026-06-15"), // catches back up: lag 30 (0 <= 2)
    ] {
        let current = profile_csv(&["2026-05-01", newest], ref_date);
        let base_side = ReportSide::from_report(&baseline);
        let result = policy.evaluate_against(&current, &base_side).unwrap();
        assert_eq!(
            result.verdict,
            Verdict::Pass,
            "newest={newest} ref={ref_date}: {:?}",
            lag_check(&result)
        );
        baseline = roundtrip(&current.for_promotion(&base_side));
    }

    // Slow advance that falls behind its usual lag (only +1 day of data over 7 days) fails.
    let slow = profile_csv(&["2026-05-01", "2026-05-17"], "2026-06-22");
    let res_slow = policy
        .evaluate_against(&slow, &ReportSide::from_report(&baseline))
        .unwrap();
    assert_eq!(res_slow.verdict, Verdict::Fail);
    assert_eq!(
        lag_check(&res_slow).baseline.unwrap().change,
        Some(MetricValue::Days(6))
    );
}

#[test]
fn pre_0_16_baseline_without_date_lag_days_is_not_in_baseline() {
    let base = profile_csv(&["2026-06-05", "2026-06-07"], "2026-06-10");
    let mut legacy_doc: Value = serde_json::from_str(&base.to_json().unwrap()).unwrap();
    let removed = legacy_doc.as_object_mut().unwrap().remove("date_lag_days");
    assert!(removed.is_some(), "current build must record date_lag_days");
    let legacy_baseline: ProfileReport = serde_json::from_value(legacy_doc).unwrap();
    assert!(legacy_baseline.date_lag_days.is_none());

    // Even when the current report is fresh (same lag), a baseline lacking
    // date_lag_days must report not_in_baseline and never default to 0.
    let current = profile_csv(&["2026-06-05", "2026-06-08"], "2026-06-11");
    let policy = QualityPolicy::new().max_date_lag_increase("published_at", 2);
    let result = policy
        .evaluate_against(&current, &ReportSide::from_report(&legacy_baseline))
        .unwrap();
    assert_eq!(result.verdict, Verdict::Inconclusive);
    let check = lag_check(&result);
    assert_eq!(
        check.status,
        CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline)
    );
    assert_eq!(check.observed, Some(MetricValue::Days(3)));
    assert_eq!(check.baseline.unwrap().observed, None);
    assert_eq!(check.baseline.unwrap().change, None);
}

#[test]
fn requires_baseline_unless_first_run_and_handles_missing_clock_or_column() {
    let policy = QualityPolicy::new().max_date_lag_increase("published_at", 2);
    let current = profile_csv(&["2026-06-05", "2026-06-08"], "2026-06-10");
    assert!(matches!(
        policy.evaluate(&current),
        Err(PolicyError::BaselineRequired)
    ));

    // Quality pack omitted on current -> NotRequested -> NotAssessed.
    let file = csv_file(&["2026-06-05", "2026-06-08"]);
    let no_quality = Profiler::new()
        .metric_packs(vec![MetricPack::Schema, MetricPack::Statistics])
        .reference_date(day("2026-06-10"))
        .analyze_file(file.path())
        .unwrap();
    assert!(no_quality.date_lag_days.is_none());
    let res = policy
        .evaluate_against(&no_quality, &ReportSide::from_report(&current))
        .unwrap();
    assert_eq!(res.verdict, Verdict::Inconclusive);
    assert!(matches!(
        lag_check(&res).status,
        CheckStatus::NotEvaluated(NotEvaluated::QualityUnavailable { .. })
    ));

    // Non-date column -> NotAssessed.
    let res_non_date = QualityPolicy::new()
        .max_date_lag_increase("x", 2)
        .evaluate_against(&current, &ReportSide::from_report(&current))
        .unwrap();
    assert_eq!(res_non_date.verdict, Verdict::Inconclusive);
    assert_eq!(
        lag_check(&res_non_date).status,
        CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
    );
}

#[test]
fn partial_read_and_slash_date_ambiguity_follow_evidence_rules() {
    let policy = QualityPolicy::new().max_date_lag_increase("published_at", 2);

    // Complete baseline (lag 3).
    let base_csv = profile_csv(&["2026-06-01", "2026-06-07"], "2026-06-10");

    // Partial CSV read (text-inferred date) with fresh lag: FullSource is EvidenceIncomplete
    // because unread rows may type the column as text; Observed passes.
    let fresh_file = csv_file(&["2026-06-08", "2026-06-01"]);
    let partial_fresh_csv = Profiler::new()
        .reference_date(day("2026-06-11"))
        .stop_when(StopCondition::MaxRows(1))
        .analyze_file(fresh_file.path())
        .unwrap();
    let res_full = policy
        .evaluate_against(&partial_fresh_csv, &ReportSide::from_report(&base_csv))
        .unwrap();
    assert_eq!(res_full.verdict, Verdict::Inconclusive);
    assert!(matches!(
        lag_check(&res_full).status,
        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
            gap: EvidenceGap::Truncated,
            ..
        })
    ));
    let res_obs = policy
        .clone()
        .scope(PolicyScope::Observed)
        .evaluate_against(&partial_fresh_csv, &ReportSide::from_report(&base_csv))
        .unwrap();
    assert_eq!(res_obs.verdict, Verdict::Pass);

    // Partial CSV read with stale lag: FullSource is EvidenceIncomplete (unread rows may hold a
    // newer date); Observed fails.
    let stale_file = csv_file(&["2026-06-01", "2026-06-10"]);
    let partial_stale_csv = Profiler::new()
        .reference_date(day("2026-06-11"))
        .stop_when(StopCondition::MaxRows(1))
        .analyze_file(stale_file.path())
        .unwrap();
    let res_stale_full = policy
        .evaluate_against(&partial_stale_csv, &ReportSide::from_report(&base_csv))
        .unwrap();
    assert_eq!(res_stale_full.verdict, Verdict::Inconclusive);
    assert!(matches!(
        lag_check(&res_stale_full).status,
        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
            gap: EvidenceGap::Truncated,
            ..
        })
    ));
    let res_stale_obs = policy
        .clone()
        .scope(PolicyScope::Observed)
        .evaluate_against(&partial_stale_csv, &ReportSide::from_report(&base_csv))
        .unwrap();
    assert_eq!(res_stale_obs.verdict, Verdict::Fail);

    // Ambiguous slash dates on a partial read disclose slash-date order uncertainty.
    let slash_base = profile_csv(&["01/02/2026", "02/03/2026"], "2026-03-05");
    let slash_file = csv_file(&["03/03/2026", "01/02/2026"]);
    let slash_partial = Profiler::new()
        .reference_date(day("2026-03-06"))
        .stop_when(StopCondition::MaxRows(1))
        .analyze_file(slash_file.path())
        .unwrap();
    let dataprof::ColumnStats::DateTime(dt) = &slash_partial.column_profiles[0].stats else {
        panic!("expected DateTime stats");
    };
    assert_eq!(dt.slash_date_order, Some(SlashDateOrder::AssumedDayFirst));
    let res_slash = policy
        .evaluate_against(&slash_partial, &ReportSide::from_report(&slash_base))
        .unwrap();
    assert_eq!(res_slash.verdict, Verdict::Inconclusive);
    assert!(
        lag_check(&res_slash).message.contains("slash dates"),
        "expected slash-date ambiguity disclosure, got: {}",
        lag_check(&res_slash).message
    );

    // Native date column (Parquet Date32): fresh partial current read passes under FullSource
    // because unread rows can only push max_datetime later (smaller lag); stale partial fails to
    // decide and stays EvidenceIncomplete.
    #[cfg(feature = "parquet")]
    {
        // A capped Parquet read may sample any row across the file, so both rows carry the
        // scenario's date to fix the observed max_datetime.
        let base_pq = profile_parquet(&["2026-06-07", "2026-06-07"], "2026-06-10", None);
        let fresh_pq = profile_parquet(&["2026-06-08", "2026-06-08"], "2026-06-11", Some(1));
        let res_pq_pass = policy
            .evaluate_against(&fresh_pq, &ReportSide::from_report(&base_pq))
            .unwrap();
        assert_eq!(res_pq_pass.verdict, Verdict::Pass);

        let stale_pq = profile_parquet(&["2026-06-01", "2026-06-01"], "2026-06-11", Some(1));
        let res_pq_inc = policy
            .evaluate_against(&stale_pq, &ReportSide::from_report(&base_pq))
            .unwrap();
        assert_eq!(res_pq_inc.verdict, Verdict::Inconclusive);
        assert!(matches!(
            lag_check(&res_pq_inc).status,
            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                gap: EvidenceGap::Truncated,
                ..
            })
        ));

        // Partial native baseline with a complete current run: pass is EvidenceIncomplete
        // (baseline may hide a newer date), while a direct stale fail settles.
        let partial_base_pq = profile_parquet(&["2026-06-07", "2026-06-07"], "2026-06-10", Some(1));
        let full_fresh_pq = profile_parquet(&["2026-06-07", "2026-06-08"], "2026-06-11", None);
        let res_base_inc = policy
            .evaluate_against(&full_fresh_pq, &ReportSide::from_report(&partial_base_pq))
            .unwrap();
        assert_eq!(res_base_inc.verdict, Verdict::Inconclusive);
        assert!(matches!(
            lag_check(&res_base_inc).status,
            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                gap: EvidenceGap::Truncated,
                ..
            })
        ));

        let full_stale_pq = profile_parquet(&["2026-06-01", "2026-06-07"], "2026-06-15", None);
        let res_base_fail = policy
            .evaluate_against(&full_stale_pq, &ReportSide::from_report(&partial_base_pq))
            .unwrap();
        assert_eq!(res_base_fail.verdict, Verdict::Fail);
    }
}

/// A report rebuilt with a repeated column name takes the lag of the first
/// profile of that name, as the gate reads the first profile too.
#[test]
fn repeated_column_name_takes_the_first_profiles_lag() {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(b"d,other\n2026-11-27,2026-11-21\n2026-11-28,2026-11-22\n")
        .unwrap();
    file.flush().unwrap();
    let report = Profiler::new()
        .reference_date(day("2026-12-01"))
        .analyze_file(file.path())
        .unwrap();
    let mut columns = report.column_profiles.clone();
    assert_eq!(columns.len(), 2);
    columns[1].name = "d".to_string();
    let rebuilt = ProfileReport::new(
        report.data_source.clone(),
        columns,
        report.execution.clone(),
        report.quality.clone(),
    );
    let lags = rebuilt.date_lag_days.expect("date lags recorded");
    assert_eq!(lags.get("d"), Some(&3), "{lags:?}");
    assert_eq!(lags.len(), 1, "{lags:?}");
}
