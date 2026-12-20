//! Whole-row evidence for max_unchanged_days (#1636).
use super::unchanged_content_gate::{evaluate, undigested, without};
use dataprof::{NotEvaluated, ReportSide, Verdict};

const ORIGINAL: &str = "id,city\n1,Rome\n2,Milan\n";
const MOVED: &str = "id,city\n1,Milan\n2,Rome\n";

#[test]
fn reassigned_values_restart_the_clock() {
    let baseline = undigested(ORIGINAL, "2026-01-01");
    let mut wrong = vec![];
    for (rows, verdict) in [
        (ORIGINAL, Verdict::Fail),
        ("id,city\n2,Milan\n1,Rome\n", Verdict::Fail),
        (MOVED, Verdict::Pass),
        ("id,city\n1,Turin\n2,Milan\n", Verdict::Pass),
    ] {
        let current = undigested(rows, "2026-01-03");
        let result = evaluate(&current, &baseline, 1);
        let promoted = current.for_promotion(&ReportSide::from_report(&baseline));
        if result.verdict != verdict
            || (promoted.content_seen == current.content_seen) != (verdict == Verdict::Pass)
        {
            wrong.push((rows, result.verdict));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

#[test]
fn old_report_cannot_prove_rows_unchanged() {
    let mut wrong = vec![];
    for old_baseline in [true, false] {
        let mut baseline = undigested(ORIGINAL, "2026-01-01");
        let mut current = undigested(MOVED, "2026-01-03");
        let old = if old_baseline {
            &mut baseline
        } else {
            &mut current
        };
        *old = without(
            &without(old, "", "row_fingerprint"),
            "/metric_semantics",
            "row_fingerprint",
        );
        let result = evaluate(&current, &baseline, 1);
        if result.verdict != Verdict::Inconclusive
            || !matches!(
                result.checks[0].not_evaluated(),
                Some(NotEvaluated::FingerprintUnavailable { .. })
            )
        {
            wrong.push((old_baseline, result.checks));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

#[test]
fn container_column_withholds_the_row_fingerprint() {
    // A container column has no column fingerprint, so the whole-row
    // fingerprint is withheld from the finished collection too.
    let headers = vec!["id".to_string(), "meta".to_string()];
    let mut scalar = dataprof_runtime::StreamingColumnCollection::new();
    let mut nested = dataprof_runtime::StreamingColumnCollection::new();
    for id in ["1", "2"] {
        scalar.process_record(&headers, [id.to_string(), "x".to_string()]);
        nested.process_record_with_containers(
            &headers,
            [id.to_string(), "{\"a\":1}".to_string()],
            &[1],
        );
    }
    assert!(scalar.row_fingerprint().is_some());
    assert_eq!(nested.row_fingerprint(), None);
}

#[test]
fn mixed_slash_order_withholds_the_row_fingerprint() {
    // A column with day-first and month-first slash dates has no column
    // fingerprint, so the finished collection withholds the row's too.
    let headers = vec!["id".to_string(), "day".to_string()];
    let mut mixed = dataprof_runtime::StreamingColumnCollection::new();
    for (id, day) in [("1", "31/12/2024"), ("2", "12/31/2024")] {
        mixed.process_record(&headers, [id.to_string(), day.to_string()]);
    }
    assert_eq!(mixed.row_fingerprint(), None);
}
