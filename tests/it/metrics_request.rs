use std::collections::HashMap;

use dataprof::{
    ColumnProfile, DataType, IsoQualityConfig, MetricsCalculator, MetricsMode, MetricsRequest,
    NaiveDate, QualityDimension, SemanticHints,
};
use dataprof_metrics::RowDuplicateSummary;

fn inputs() -> (
    HashMap<String, Vec<String>>,
    [ColumnProfile; 1],
    SemanticHints,
    RowDuplicateSummary,
) {
    let data = HashMap::from([("code".into(), vec!["a".into(), "a".into(), "b".into()])]);
    let mut profile = ColumnProfile::new("code", DataType::String, 8, 1);
    profile.unique_count = Some(5);
    profile.unique_count_is_approximate = Some(false);
    profile.patterns = Some(vec![]);
    let hints = SemanticHints::new(vec![], vec!["code".into()]);
    let rows = RowDuplicateSummary {
        duplicate_rows: 2,
        rows_checked: 8,
        approximate: false,
        exact_limit: 100,
        max_duplicate_rows: 2,
    };
    (data, [profile], hints, rows)
}

fn calculator() -> MetricsCalculator {
    MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
        .with_reference_date(Some(NaiveDate::from_ymd_opt(2026, 1, 1).unwrap()))
}

const SUBSET: &[QualityDimension] = &[QualityDimension::Completeness, QualityDimension::Uniqueness];

// Captured on f8c579e0 from both modes with and without explicit options.
#[test]
fn serialized_metrics_match_previous_calculators() {
    let (data, profiles, hints, rows) = inputs();
    let calculator = calculator();
    let expected: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/metrics_request.json")).unwrap();
    let mut mismatches = Vec::new();
    for (name, request) in [
        ("uniform", MetricsRequest::default()),
        (
            "bifurcated",
            MetricsRequest::default().with_mode(MetricsMode::Bifurcated),
        ),
    ] {
        for (case, request) in [
            (format!("{name}_default"), request),
            (
                "configured".to_owned(),
                request
                    .with_dimensions(Some(SUBSET))
                    .with_hints(&hints)
                    .with_row_duplicates(Some(rows)),
            ),
        ] {
            let result = calculator.calculate(&data, &profiles, request).unwrap();
            let actual = serde_json::to_value(result.metrics).unwrap();
            if actual != expected[&case] {
                mismatches.push(format!(
                    "{name} {case}: expected {}, got {actual}",
                    expected[&case]
                ));
            }
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[test]
fn each_option_reaches_both_modes() {
    let (data, mut profiles, hints, mut rows) = inputs();
    // The fallback scan requires aligned whole rows. The tracker sees an
    // additional field distinguishing the two rows with code "a".
    profiles[0].total_count = 3;
    profiles[0].null_count = 0;
    profiles[0].unique_count = Some(2);
    rows.rows_checked = 3;
    rows.duplicate_rows = 0;
    rows.max_duplicate_rows = 0;
    let calculator = calculator();
    for mode in [MetricsMode::Uniform, MetricsMode::Bifurcated] {
        let run = |request| calculator.calculate(&data, &profiles, request).unwrap();
        let request = MetricsRequest::default().with_mode(mode);
        let all = run(request);
        assert!(all.metrics.consistency.is_some(), "{mode:?}");
        let sampled = all.metrics.uniqueness.unwrap();
        assert_eq!(sampled.key_column, None, "{mode:?}");
        assert_eq!(sampled.duplicate_rows, 1, "{mode:?}");

        let subset = run(request.with_dimensions(Some(SUBSET)));
        assert!(subset.metrics.consistency.is_none(), "{mode:?}");
        assert!(subset.metrics.completeness.is_some(), "{mode:?}");
        assert_eq!(
            subset
                .exact_dimensions
                .contains(&"completeness".to_string()),
            mode == MetricsMode::Bifurcated,
            "{mode:?}"
        );

        let hinted = run(request.with_hints(&hints)).metrics.uniqueness.unwrap();
        assert_eq!(hinted.key_column.as_deref(), Some("code"), "{mode:?}");
        assert_eq!(hinted.key_values_checked, Some(3), "{mode:?}");

        let tracked = run(request.with_row_duplicates(Some(rows)))
            .metrics
            .uniqueness
            .unwrap();
        assert_eq!(
            (tracked.duplicate_rows, tracked.rows_checked),
            (0, 3),
            "{mode:?}"
        );
    }
}
