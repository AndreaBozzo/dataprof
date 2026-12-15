//! Guards for steps 1a and 1b of #886:
//! - Single canonical `build_column_profile` exit in `dataprof-metrics`
//! - `ColumnState` (`bind`, `observe_cell`, `try_merge`/`merge`, `finish`)
//!   with `Bounded` and `Materialized` retention
//! - CSV and JSON row routes backed by `ColumnState` (containers, late keys,
//!   projection, typed nulls, slash dates)
//! - Extended #650 partition merge coverage: 1, 2 and 7 partitions with empty
//!   and uneven splits, permutations, left/right trees, 9_999/10_000/10_001
//!   values, and forced distinct spill.

use std::io::Cursor;

use dataprof::{
    AnalysisOptions, ColumnStats, CsvParserConfig, DataType, JsonParserConfig, MetricPack,
    NativeType, NullValues, SemanticHints, analyze_column, analyze_column_fast,
    analyze_column_with_analysis_options, analyze_csv_from_reader_with_options,
    analyze_json_from_reader_with_options,
};
use dataprof_core::SlashDateOrder;
use dataprof_core::ingested::IngestedCell;
use dataprof_metrics::{
    COLUMN_SAMPLE_CAPACITY, ColumnPlan, ColumnProfileInput, ColumnRetention, ColumnState,
    ColumnStateMergeError, build_column_profile, mark_container_columns, nested_column_profile,
};
use dataprof_runtime::{StreamingColumnCollection, profiles_from_streaming_with_hints};

#[test]
fn single_exit_preserves_all_null_fast_nested_and_date_pack_omission() {
    // All-null column: counts present, stats absent.
    let nulls: Vec<String> = ["", "NA", "null", " "].map(String::from).to_vec();
    let all_null = analyze_column("empty", &nulls);
    assert_eq!((all_null.total_count, all_null.null_count), (4, 4));
    assert!(matches!(all_null.stats, ColumnStats::None));

    // Fast mode: omits patterns and unique count.
    let emails: Vec<String> = ["a@example.com", "b@example.com"]
        .map(String::from)
        .to_vec();
    let fast = analyze_column_fast("email", &emails);
    assert!(fast.patterns.is_none());
    assert_eq!(fast.unique_count, None);

    // Date pack omission on metrics helper: skip_statistics => ColumnStats::None.
    let dates: Vec<String> = ["2025-01-01", "2025-01-02"].map(String::from).to_vec();
    let schema_only = AnalysisOptions::default().with_metric_packs(Some(vec![MetricPack::Schema]));
    let date_profile = analyze_column_with_analysis_options("d", &dates, &schema_only);
    assert_eq!(date_profile.data_type, DataType::Date);
    assert!(matches!(date_profile.stats, ColumnStats::None));

    // Nested profile via forwarding API and mark_container_columns keeps native_type.
    let nested = nested_column_profile("payload".to_string(), 5, 2);
    assert_eq!(nested.data_type, DataType::Nested);
    assert_eq!((nested.total_count, nested.null_count), (5, 2));
    assert_eq!(nested.fingerprint, None);
    assert!(matches!(nested.stats, ColumnStats::None));

    let native = NativeType::new(NativeType::ARROW, "Struct");
    let raw = build_column_profile(
        ColumnProfileInput {
            name: "meta".to_string(),
            data_type: DataType::String,
            total_count: 3,
            null_count: 1,
            unique_count: Some(2),
            unique_count_is_approximate: Some(false),
            unique_count_lower_bound: Some(2),
            sample_values: &["{\"a\":1}".to_string(), "{\"a\":2}".to_string()],
            text_lengths: None,
            boolean_counts: None,
            skip_statistics: false,
            skip_patterns: false,
            locale: None,
            exact_numeric: None,
            exact_date_matches: None,
            exact_dates: None,
            exact_lexical: None,
            decimal_values: false,
        }
        .with_native_type(Some(native.clone()))
        .with_fingerprint(Some("0123456789abcdef0123456789abcdef".to_string())),
    );
    let rewritten = mark_container_columns(vec![raw], &[("meta".to_string(), 2)].into());
    assert_eq!(rewritten[0].data_type, DataType::Nested);
    assert_eq!(rewritten[0].native_type, Some(native));
    assert_eq!(rewritten[0].fingerprint, None);
    assert!(matches!(rewritten[0].stats, ColumnStats::None));
}

#[test]
fn column_state_merge_validates_plan_and_keeps_empty_identity() {
    let mut base = ColumnState::bind(ColumnPlan::for_text("score"));
    for v in ["10.5", "20.0", ""] {
        base.observe_value(v);
    }

    // Empty left and right identities keep samples and profile bit-for-bit equal.
    let empty = ColumnState::bind(ColumnPlan::for_text("score"));
    let mut right_id = base.clone();
    right_id.try_merge(&empty).unwrap();
    assert_eq!(right_id.sample_values(), base.sample_values());
    assert_eq!(
        serde_json::to_value(right_id.finish_profile()).unwrap(),
        serde_json::to_value(base.finish_profile()).unwrap()
    );

    let mut left_id = empty.clone();
    left_id.try_merge(&base).unwrap();
    assert_eq!(left_id.sample_values(), base.sample_values());
    assert_eq!(
        serde_json::to_value(left_id.finish_profile()).unwrap(),
        serde_json::to_value(base.finish_profile()).unwrap()
    );

    let snapshot = |state: &ColumnState| {
        (
            *state.counters(),
            state.sample_values().to_vec(),
            serde_json::to_value(state.finish_profile()).unwrap(),
        )
    };
    let before = snapshot(&base);

    // Incompatible matcher fails without mutating `base`.
    let custom_nulls = ColumnState::bind(
        ColumnPlan::for_text("score")
            .with_matcher(NullValues::add(["MISSING"]).for_column("score").clone()),
    );
    assert_eq!(
        base.try_merge(&custom_nulls),
        Err(ColumnStateMergeError::IncompatibleNullMatcher)
    );
    assert_eq!(snapshot(&base), before);

    // Incompatible retention mode fails without mutating `base`.
    let materialized = ColumnState::bind(
        ColumnPlan::for_text("score").with_retention(ColumnRetention::materialized(None)),
    );
    assert_eq!(
        base.try_merge(&materialized),
        Err(ColumnStateMergeError::IncompatiblePlan { field: "retention" })
    );
    assert_eq!(snapshot(&base), before);

    // Overflow fails without mutating `base`.
    let mut huge = ColumnState::bind(ColumnPlan::for_text("score"));
    huge.pad_missing(usize::MAX);
    assert_eq!(
        base.try_merge(&huge),
        Err(ColumnStateMergeError::CounterOverflow)
    );
    assert_eq!(snapshot(&base), before);
}

#[test]
fn column_state_partitions_1_2_and_7_with_empty_uneven_permutations_and_trees() {
    let rows: Vec<String> = (0..350)
        .map(|i| match i % 10 {
            0 => String::new(),
            _ => format!("{}.5", i % 23),
        })
        .collect();

    let mut single = ColumnState::bind(ColumnPlan::for_text("metric"));
    for v in &rows {
        single.observe_value(v);
    }
    let expected = single.finish_profile();

    // Test 1, 2 (uneven), and 7 (uneven + empty) partitions.
    let split_specs: [(&str, Vec<Vec<&str>>); 4] = [
        ("1_part", vec![rows.iter().map(String::as_str).collect()]),
        (
            "2_uneven",
            vec![
                rows[..37].iter().map(String::as_str).collect(),
                rows[37..].iter().map(String::as_str).collect(),
            ],
        ),
        (
            "2_with_empty",
            vec![vec![], rows.iter().map(String::as_str).collect()],
        ),
        ("7_uneven_and_empty", {
            let mut parts: Vec<Vec<&str>> = vec![Vec::new(); 7];
            // Leave partition 3 empty and skew sizes across the remaining 6.
            let targets = [0, 0, 1, 2, 4, 5, 5, 5, 6];
            for (idx, val) in rows.iter().enumerate() {
                parts[targets[idx % targets.len()]].push(val.as_str());
            }
            parts
        }),
    ];

    let build_part = |values: &[&str]| {
        let mut s = ColumnState::bind(ColumnPlan::for_text("metric"));
        for v in values {
            s.observe_value(v);
        }
        s
    };

    for (label, parts) in &split_specs {
        let states: Vec<ColumnState> = parts.iter().map(|p| build_part(p)).collect();

        // Left-fold in forward order.
        let mut left_fold = ColumnState::bind(ColumnPlan::for_text("metric"));
        for s in &states {
            left_fold.try_merge(s).unwrap();
        }

        // Right-fold in reverse order.
        let mut right_fold = ColumnState::bind(ColumnPlan::for_text("metric"));
        for s in states.iter().rev() {
            right_fold.try_merge(s).unwrap();
        }

        // Balanced pairwise tree merge.
        let mut level = states.clone();
        while level.len() > 1 {
            let mut next = Vec::new();
            let mut iter = level.into_iter();
            while let Some(mut a) = iter.next() {
                if let Some(b) = iter.next() {
                    a.try_merge(&b).unwrap();
                }
                next.push(a);
            }
            level = next;
        }
        let tree = level.pop().unwrap();

        for (fold_name, merged) in [
            ("left_fold", &left_fold),
            ("right_fold", &right_fold),
            ("tree", &tree),
        ] {
            let profile = merged.finish_profile();
            // Below COLUMN_SAMPLE_CAPACITY, every value survives in the sample,
            // so the entire serialized profile (including median/quartiles,
            // fingerprint, unique count, and type homogeneity) matches exactly.
            assert_eq!(
                serde_json::to_value(&profile).unwrap(),
                serde_json::to_value(&expected).unwrap(),
                "{label}/{fold_name} disagreed with single pass"
            );
        }
    }
}

#[test]
fn column_state_merge_across_sample_capacity_boundary_and_forced_spill() {
    assert_eq!(COLUMN_SAMPLE_CAPACITY, 10_000);

    for total in [9_999usize, 10_000, 10_001] {
        let mut single = ColumnState::bind(ColumnPlan::for_text("v"));
        let mut parts: Vec<ColumnState> = (0..7)
            .map(|_| ColumnState::bind(ColumnPlan::for_text("v")))
            .collect();

        for i in 0..total {
            let s = i.to_string();
            single.observe_value(&s);
            parts[i % 7].observe_value(&s);
        }

        let mut merged = ColumnState::bind(ColumnPlan::for_text("v"));
        for p in &parts {
            merged.try_merge(p).unwrap();
        }

        for (side, state) in [("single", &single), ("merged", &merged)] {
            assert_eq!(
                state.sample_values().len(),
                total.min(COLUMN_SAMPLE_CAPACITY),
                "{side} sample size, total={total}"
            );
        }

        let single_p = single.finish_profile();
        let merged_p = merged.finish_profile();

        assert_eq!(merged_p.total_count, total, "total={total}");
        assert_eq!(merged_p.null_count, 0, "total={total}");
        assert_eq!(merged_p.unique_count, Some(total), "total={total}");
        assert_eq!(
            merged_p.unique_count_is_approximate,
            Some(false),
            "total={total}"
        );
        assert_eq!(merged_p.fingerprint, single_p.fingerprint, "total={total}");
        assert_eq!(
            merged_p.type_homogeneity, single_p.type_homogeneity,
            "total={total}"
        );

        let (ColumnStats::Numeric(exp_n), ColumnStats::Numeric(act_n)) =
            (&single_p.stats, &merged_p.stats)
        else {
            panic!("expected numeric stats for total={total}");
        };
        assert_eq!(act_n.min, exp_n.min, "min total={total}");
        assert_eq!(act_n.max, exp_n.max, "max total={total}");
        assert!((act_n.mean - exp_n.mean).abs() < 1e-9, "mean total={total}");
        assert!(
            (act_n.variance.unwrap() - exp_n.variance.unwrap()).abs() < 1e-6,
            "variance total={total}"
        );
        let expected_approx = total > COLUMN_SAMPLE_CAPACITY;
        assert_eq!(
            act_n.is_approximate,
            Some(expected_approx),
            "is_approximate total={total}"
        );
        assert_eq!(
            single_p.stats_is_approximate(),
            Some(expected_approx),
            "single is_approximate total={total}"
        );

        // At 9,999 and 10,000 every value fits in the reservoir, so even order
        // statistics (median, quartiles) agree exactly across single and 7-way merge.
        if total <= COLUMN_SAMPLE_CAPACITY {
            assert_eq!(
                serde_json::to_value(&merged_p).unwrap(),
                serde_json::to_value(&single_p).unwrap(),
                "full profile mismatch at total={total}"
            );
        }
    }

    // Forced spill on one partition propagates approximate distinct status cleanly.
    let mut left = ColumnState::bind(ColumnPlan::for_text("id"));
    let mut right = ColumnState::bind(ColumnPlan::for_text("id"));
    for i in 0..500 {
        left.observe_value(&format!("k{i}"));
    }
    for i in 500..1_000 {
        right.observe_value(&format!("k{i}"));
    }
    left.force_spill_distinct();
    assert!(left.unique_count_is_approximate());
    left.try_merge(&right).unwrap();
    let profile = left.finish_profile();
    assert_eq!(profile.unique_count_is_approximate, Some(true));
    let est = profile.unique_count.expect("estimate");
    assert!(
        (est as isize - 1_000).unsigned_abs() < 100,
        "post-spill estimate {est} too far from 1000"
    );
}

#[test]
fn column_state_merges_slash_dates_and_containers_across_partitions() {
    // Ambiguous slash dates in partition 1 resolved by forced month-first in partition 2.
    let mut p1 = ColumnState::bind(ColumnPlan::for_text("d"));
    p1.observe_value("01/02/2025");
    p1.observe_value("03/04/2025");

    let mut p2 = ColumnState::bind(ColumnPlan::for_text("d"));
    p2.observe_value("12/31/2025");

    let mut single = ColumnState::bind(ColumnPlan::for_text("d"));
    for v in ["01/02/2025", "03/04/2025", "12/31/2025"] {
        single.observe_value(v);
    }

    p1.try_merge(&p2).unwrap();
    let merged = p1.finish_profile();
    assert_eq!(
        serde_json::to_value(&merged).unwrap(),
        serde_json::to_value(single.finish_profile()).unwrap()
    );
    let ColumnStats::DateTime(dates) = &merged.stats else {
        panic!("expected date stats, got {:?}", merged.stats);
    };
    assert_eq!(dates.slash_date_order, Some(SlashDateOrder::MonthFirst));
    assert_eq!(dates.min_datetime, "2025-01-02");

    // Pure container + missing stays Nested; adding a scalar demotes to String with no fingerprint.
    let mut c1 = ColumnState::bind(ColumnPlan::for_text("meta"));
    c1.observe_cell(IngestedCell::container("{\"a\":1}"));
    let mut c2 = ColumnState::bind(ColumnPlan::for_text("meta"));
    c2.observe_cell(IngestedCell::null());
    c1.try_merge(&c2).unwrap();
    let nested = c1.finish_profile();
    assert_eq!(nested.data_type, DataType::Nested);
    assert_eq!((nested.total_count, nested.null_count), (2, 1));
    assert_eq!(nested.fingerprint, None);

    let mut c3 = ColumnState::bind(ColumnPlan::for_text("meta"));
    c3.observe_cell(IngestedCell::present_text("plain"));
    c1.try_merge(&c3).unwrap();
    let mixed = c1.finish_profile();
    assert_eq!(mixed.data_type, DataType::String);
    assert_eq!(mixed.fingerprint, None);
}

#[test]
fn json_and_csv_row_routes_handle_containers_late_keys_projection_and_typed_nulls() {
    let jsonl = concat!(
        "{\"id\":1,\"code\":7,\"meta\":{\"k\":1},\"mix\":{\"k\":1},\"v\":null}\n",
        "{\"id\":2,\"meta\":[1,2],\"mix\":\"scalar\",\"v\":\"NA\",\"late\":\"ok\"}\n",
        "{\"id\":3,\"meta\":null,\"mix\":null,\"v\":\"\"}\n",
    );

    let options = AnalysisOptions::default()
        .with_columns(Some(vec![
            "meta".to_string(),
            "mix".to_string(),
            "v".to_string(),
            "late".to_string(),
            "code".to_string(),
        ]))
        .with_semantic_hints(SemanticHints::new(vec![], vec!["code".to_string()]));
    let (profiles, stats, rows, malformed, _) = analyze_json_from_reader_with_options(
        Cursor::new(jsonl),
        &JsonParserConfig::jsonl(),
        &options,
    )
    .unwrap();
    assert_eq!((rows, malformed), (3, 0));

    // The projection drops `id`, in source order.
    let selected = ["code", "meta", "mix", "v", "late"];
    let names: Vec<&str> = profiles.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(names, selected);
    assert_eq!(stats.column_names(), selected);

    let by_name = |name: &str| profiles.iter().find(|p| p.name == name).unwrap();
    assert_eq!(by_name("meta").data_type, DataType::Nested);
    assert_eq!(by_name("meta").fingerprint, None);
    assert_eq!(by_name("mix").data_type, DataType::String);
    assert_eq!(by_name("mix").fingerprint, None);
    assert_eq!((by_name("v").total_count, by_name("v").null_count), (3, 3));
    assert_eq!(stats.get_column_stats("v").unwrap().missing_count(), 1);
    assert_eq!(
        (by_name("late").total_count, by_name("late").null_count),
        (3, 2)
    );
    assert_eq!(stats.get_column_stats("late").unwrap().missing_count(), 2);

    // Consuming finish matches borrowed profiles_from_streaming_with_hints.
    let borrowed = profiles_from_streaming_with_hints(
        &stats,
        !options.include_statistics(),
        !options.include_patterns(),
        options.locale(),
        options.semantic_hints(),
    );
    let finished = stats.finish_with_options(&options).unwrap();
    assert_eq!(
        serde_json::to_value(&finished.profiles).unwrap(),
        serde_json::to_value(&borrowed).unwrap()
    );

    assert_eq!(finished.profiles[0].data_type, DataType::Identifier);
    assert_eq!(finished.samples["late"], ["ok"]);
    assert_eq!(finished.samples.len(), selected.len());

    // CSV reader with custom null token, short row, and projection.
    let csv = "a,b,c\n1,ND,x\n2\n3,,y\n";
    let csv_opts = AnalysisOptions::default()
        .with_null_values(NullValues::add(["ND"]))
        .with_columns(Some(vec!["b".to_string()]));
    let (csv_profiles, csv_stats, csv_rows, headers) = analyze_csv_from_reader_with_options(
        Cursor::new(csv),
        &CsvParserConfig {
            flexible: true,
            ..CsvParserConfig::default()
        },
        &csv_opts,
    )
    .unwrap();
    assert_eq!(csv_rows, 3);
    assert_eq!(headers, vec!["a", "b", "c"]);
    assert_eq!(csv_profiles.len(), 1);
    assert_eq!(csv_profiles[0].name, "b");
    assert_eq!(csv_profiles[0].null_count, 3);
    let b_state = csv_stats.get_column_state("b").unwrap();
    assert_eq!(b_state.missing_count(), 1);
    assert_eq!(b_state.present_count(), 2);
}

#[test]
fn streaming_collection_seven_partition_merge_preserves_full_profiles() {
    let headers = vec!["id".to_string(), "city".to_string(), "score".to_string()];
    let rows: Vec<[String; 3]> = (0..300)
        .map(|i| {
            [
                format!("{}", i % 10),
                ["Rome", "Milan", "Turin", ""][i % 4].to_string(),
                format!("{}.5", i % 5),
            ]
        })
        .collect();

    let mut single = StreamingColumnCollection::new();
    for row in &rows {
        single.process_record(&headers, row.iter().cloned());
    }

    let mut parts: Vec<StreamingColumnCollection> =
        (0..7).map(|_| StreamingColumnCollection::new()).collect();
    for (i, row) in rows.iter().enumerate() {
        parts[i % 7].process_record(&headers, row.iter().cloned());
    }
    let mut merged = StreamingColumnCollection::new();
    for part in parts {
        merged.merge(part);
    }

    let opts = AnalysisOptions::default();
    let single_finished = single.finish_with_options(&opts).unwrap();
    let merged_finished = merged.finish_with_options(&opts).unwrap();
    assert_eq!(
        serde_json::to_value(&merged_finished.profiles).unwrap(),
        serde_json::to_value(&single_finished.profiles).unwrap()
    );
    let merged_rc = merged_finished.row_completeness.expect("completeness");
    let single_rc = single_finished.row_completeness.expect("completeness");
    assert_eq!(
        (merged_rc.complete_rows, merged_rc.rows_checked),
        (single_rc.complete_rows, single_rc.rows_checked)
    );
    // One city in four is blank.
    assert_eq!(
        (single_rc.complete_rows, single_rc.rows_checked),
        (225, 300)
    );
    let merged_rd = merged_finished.row_duplicates.expect("duplicates");
    let single_rd = single_finished.row_duplicates.expect("duplicates");
    assert_eq!(
        (merged_rd.duplicate_rows, merged_rd.rows_checked),
        (single_rd.duplicate_rows, single_rd.rows_checked)
    );
    // The rows repeat every 20.
    assert_eq!(
        (single_rd.duplicate_rows, single_rd.rows_checked),
        (280, 300)
    );
}

/// Partitions scanned on either side of midnight resolve different reference
/// dates, and a caller can give them different exact limits. The public merge
/// always combined them, withholding what no longer adds up.
#[test]
fn streaming_collection_merges_partitions_with_different_windows_and_limits() {
    let headers = vec!["day".to_string()];
    let day = |d| chrono::NaiveDate::from_ymd_opt(2026, 12, d).unwrap();
    let scan = |options: &AnalysisOptions, values: &[&str]| {
        let mut part = StreamingColumnCollection::from_options(options);
        for value in values {
            part.process_record(&headers, [value.to_string()]);
        }
        part
    };
    let first = AnalysisOptions::default().with_reference_date(Some(day(14)));
    let second = AnalysisOptions::default().with_reference_date(Some(day(15)));
    let limited = first
        .clone()
        .with_unique_count_exact_limits([("day".to_string(), 5_000_000)].into());

    for values in [&["2026-01-01", "2026-01-02"][..], &[]] {
        let mut merged = scan(&first, values);
        merged.init_columns(&headers);
        merged.merge(scan(&second, &["2026-01-03"]));
        assert_eq!(
            merged.timeliness_tallies().columns["day"].timeliness_window(),
            None,
            "counts against two reference dates describe neither"
        );
        let finished = merged.finish_with_options(&first).unwrap();
        assert_eq!(finished.profiles[0].total_count, values.len() + 1);
        assert_eq!(finished.profiles[0].unique_count, Some(values.len() + 1));
    }

    let mut merged = scan(&first, &["2026-01-01"]);
    merged.merge(scan(&limited, &["2026-01-02"]));
    let finished = merged.finish_with_options(&first).unwrap();
    assert_eq!(finished.profiles[0].total_count, 2);
    assert_eq!(finished.profiles[0].unique_count_is_approximate, Some(true));
}

#[test]
fn materialized_retention_matches_analyze_column_for_borrowed_and_owned() {
    let raw: Vec<String> = ["2025-01-15", "2025-02-20", "", "2025-03-25", "NULL"]
        .map(String::from)
        .to_vec();
    let expected = analyze_column("dt", &raw);

    let mut state = ColumnState::bind(
        ColumnPlan::for_text("dt").with_retention(ColumnRetention::materialized(None)),
    );
    let mut borrowed = Vec::new();
    let mut owned = Vec::new();
    for value in &raw {
        if let Some(present) = state.observe_value(value).present {
            borrowed.push(present);
            owned.push(present.to_string());
        }
    }
    assert_eq!(
        serde_json::to_value(state.finish_materialized_borrowed(&borrowed)).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
    assert_eq!(
        serde_json::to_value(state.finish_materialized_owned(&owned)).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
}

/// A fresh collection takes its first partition's packs, so a column it
/// registers afterwards still merges with the partitions that follow.
#[test]
fn fresh_collection_adopts_the_statistics_flag_of_its_first_partition() {
    let options = AnalysisOptions::default().with_metric_packs(Some(vec![
        MetricPack::Schema,
        MetricPack::Patterns,
        MetricPack::Quality,
    ]));
    let part = |name: &str| {
        let mut part = StreamingColumnCollection::from_options(&options);
        part.process_record(&[name.to_string()], ["1".to_string()]);
        part
    };
    let mut merged = StreamingColumnCollection::new();
    merged.merge(part("a"));
    merged.init_column_with_missing("b", 1);
    let plan = merged.get_column_state("b").unwrap().plan();
    assert!(!plan.include_statistics);
    merged.merge(part("b"));
    assert_eq!(merged.get_column_state("b").unwrap().total_count(), 2);
}

#[test]
fn finish_cannot_report_a_pattern_scan_the_plan_left_out() {
    let mut state = ColumnState::bind(ColumnPlan::for_text("mail").with_packs(true, false, true));
    state.observe_value("a@example.com");
    let profile = state.finish_profile_with("mail", false, false, None, false);
    assert_eq!(profile.pattern_values_checked, None);
    assert_eq!(
        serde_json::to_value(&profile).unwrap(),
        serde_json::to_value(state.finish_profile()).unwrap()
    );
}

/// Decimals this close to the edge of `f64` lose their last digits when read as
/// floats, so both retentions have to read them as decimals.
#[test]
fn bounded_and_materialized_retention_agree_on_decimal_values() {
    let values: Vec<String> = (1..=5).map(|i| format!("9999999999999.0{i}")).collect();
    let observe = |retention| {
        let mut state = ColumnState::bind(
            ColumnPlan::for_text("amount")
                .with_declared_type(Some(DataType::Float))
                .with_decimal_values(true)
                .with_retention(retention),
        );
        for value in &values {
            state.observe_value(value);
        }
        state
    };
    let numeric = |profile: dataprof::ColumnProfile| serde_json::to_value(&profile.stats).unwrap();

    let bounded = numeric(observe(ColumnRetention::bounded(None)).finish_profile());
    let materialized =
        numeric(observe(ColumnRetention::materialized(None)).finish_materialized_owned(&values));
    assert_eq!(bounded, materialized);
    assert!(bounded.to_string().contains("0.0158"), "{bounded}");
}

#[cfg(feature = "arrow")]
#[test]
fn columnar_csv_on_column_state_matches_row_route_on_packs_hints_ragged_and_avg_length() {
    use dataprof_parquet::ArrowProfiler;
    use std::io::Write;
    use tempfile::NamedTempFile;

    let csv_text = "\
id,note,amount,started,ended,email
usr-01,café,10.5,2024-01-01,2024-01-05,a@example.com
usr-02,NA,20.25,2024-02-01,2024-02-10,b@example.com
usr-03,αβγδε
usr-04,x,30.0,2024-03-01,2024-03-02,c@example.com,overflow
usr-05,hello world,40.75,2024-04-01,2024-04-08,d@example.com
";
    let mut file = NamedTempFile::new().unwrap();
    file.write_all(csv_text.as_bytes()).unwrap();
    file.flush().unwrap();

    let fixed_date = chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap();
    let mut hints = SemanticHints::new(vec!["amount".to_string()], vec!["id".to_string()]);
    hints.temporal_pairs = vec![("started".to_string(), "ended".to_string())];

    // 1. All packs on with hints + ragged rows: exact column-by-column parity
    //    with the CSV row route (including Unicode avg_length, fingerprints,
    //    patterns, and stats) and header order preserved.
    let full_options = AnalysisOptions::default()
        .with_reference_date(Some(fixed_date))
        .with_semantic_hints(hints.clone());
    let csv_cfg = CsvParserConfig {
        flexible: true,
        ..CsvParserConfig::default()
    };
    let columnar = ArrowProfiler::new()
        .csv_config(csv_cfg.clone())
        .analysis_options(full_options.clone())
        .analyze_csv_file(file.path())
        .unwrap();
    let (row_profiles, _, _, _) = analyze_csv_from_reader_with_options(
        Cursor::new(csv_text.as_bytes()),
        &csv_cfg,
        &full_options,
    )
    .unwrap();

    assert_eq!(columnar.execution.ragged_row_count, Some(2));
    let names: Vec<&str> = columnar
        .column_profiles
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(
        names,
        vec!["id", "note", "amount", "started", "ended", "email"]
    );
    assert_eq!(columnar.column_profiles[0].data_type, DataType::Identifier);
    // "café" (4), "αβγδε" (5), "x" (1), "hello world" (11) -> mean 21 / 4 = 5.25
    let ColumnStats::Text(note_stats) = &columnar.column_profiles[1].stats else {
        panic!("expected text stats for note");
    };
    assert_eq!(note_stats.min_length, 1);
    assert_eq!(note_stats.max_length, 11);
    assert_eq!(note_stats.avg_length, 5.25);
    assert_eq!(
        serde_json::to_value(&columnar.column_profiles).unwrap(),
        serde_json::to_value(&row_profiles).unwrap()
    );

    // 2. Statistics-only pack: identifier hint still binds, patterns & quality absent.
    let stats_only = AnalysisOptions::default()
        .with_reference_date(Some(fixed_date))
        .with_semantic_hints(hints.clone())
        .with_metric_packs(Some(vec![MetricPack::Schema, MetricPack::Statistics]));
    let stats_report = ArrowProfiler::new()
        .csv_config(csv_cfg.clone())
        .analysis_options(stats_only)
        .analyze_csv_file(file.path())
        .unwrap();
    assert!(stats_report.quality.is_none());
    assert_eq!(
        stats_report.column_profiles[0].data_type,
        DataType::Identifier
    );
    assert!(
        stats_report
            .semantic_hint_bindings
            .iter()
            .any(|b| b.column == "id")
    );
    assert!(
        stats_report
            .column_profiles
            .iter()
            .all(|c| c.patterns.is_none())
    );

    // 3. Patterns-only pack (no statistics, no quality): stats absent, patterns present.
    let patterns_only = AnalysisOptions::default()
        .with_reference_date(Some(fixed_date))
        .with_metric_packs(Some(vec![MetricPack::Schema, MetricPack::Patterns]));
    let pat_report = ArrowProfiler::new()
        .csv_config(csv_cfg.clone())
        .analysis_options(patterns_only)
        .analyze_csv_file(file.path())
        .unwrap();
    assert!(pat_report.quality.is_none());
    assert!(
        pat_report
            .column_profiles
            .iter()
            .all(|c| matches!(c.stats, ColumnStats::None))
    );
    let email_col = pat_report
        .column_profiles
        .iter()
        .find(|c| c.name == "email")
        .unwrap();
    assert!(email_col.patterns.as_ref().is_some_and(|p| !p.is_empty()));

    // 4. Projected subset preserves header order.
    let projected = AnalysisOptions::default()
        .with_reference_date(Some(fixed_date))
        .with_columns(Some(vec!["email".to_string(), "note".to_string()]));
    let proj_report = ArrowProfiler::new()
        .csv_config(csv_cfg)
        .analysis_options(projected)
        .analyze_csv_file(file.path())
        .unwrap();
    let proj_names: Vec<&str> = proj_report
        .column_profiles
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(proj_names, vec!["note", "email"]);
}

#[cfg(feature = "arrow")]
#[test]
fn columnar_csv_keeps_same_seeded_reservoir_sample_as_column_state() {
    use dataprof_parquet::ArrowProfiler;
    use std::io::Write;
    use tempfile::NamedTempFile;

    let mut file = NamedTempFile::new().unwrap();
    writeln!(file, "v").unwrap();
    let mut state = ColumnState::bind(ColumnPlan::for_text("v"));
    for i in 0..12_000usize {
        if i % 17 == 0 {
            writeln!(file, "NA").unwrap();
            state.observe_value("NA");
        } else {
            let value = format!("{:.3}", (i as f64) * 0.375 + ((i % 13) as f64));
            writeln!(file, "{value}").unwrap();
            state.observe_value(&value);
        }
    }
    file.flush().unwrap();

    let report = ArrowProfiler::new()
        .batch_size(512)
        .analyze_csv_file(file.path())
        .unwrap();
    let expected = state.finish_profile();

    assert_eq!(report.column_profiles.len(), 1);
    assert_eq!(report.column_profiles[0].stats_is_approximate(), Some(true));
    assert_eq!(
        serde_json::to_value(&report.column_profiles[0]).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
}

#[cfg(feature = "arrow")]
#[test]
fn columnar_csv_exact_budget_exempts_explicit_limit_and_spills_largest_first() {
    use dataprof_parquet::ArrowProfiler;
    use std::collections::BTreeMap;
    use std::io::Write;
    use tempfile::NamedTempFile;

    // 40,000 distinct rows across four columns (~589 KiB per 40k u64 set):
    // - `pinned`: explicit exact limit (exempt from shared budget, stays exact)
    // - `tie_a` and `tie_b`: equal-sized default sets (~1.18 MiB combined > 838 KiB
    //   budget at 1 MiB * 80%): tie-break in column order spills `tie_a` first,
    //   leaving `tie_b` within budget and exact
    // - `low`: 4 distinct values (stays exact)
    let mut file = NamedTempFile::new().unwrap();
    writeln!(file, "pinned,tie_a,tie_b,low").unwrap();
    for i in 0..40_000usize {
        writeln!(file, "p{i},a{i},b{i},l{}", i % 4).unwrap();
    }
    file.flush().unwrap();

    let limits = BTreeMap::from([("pinned".to_string(), 50_000usize)]);
    let options = AnalysisOptions::default()
        .with_unique_count_exact_limits(limits)
        .with_metric_packs(Some(vec![MetricPack::Schema, MetricPack::Statistics]));
    let report = ArrowProfiler::new()
        .memory_limit_mb(1)
        .batch_size(4096)
        .analysis_options(options)
        .analyze_csv_file(file.path())
        .unwrap();

    assert_eq!(report.column_profiles[0].name, "pinned");
    assert_eq!(report.column_profiles[0].unique_count, Some(40_000));
    assert_eq!(
        report.column_profiles[0].unique_count_is_approximate,
        Some(false)
    );

    assert_eq!(report.column_profiles[1].name, "tie_a");
    assert_eq!(
        report.column_profiles[1].unique_count_is_approximate,
        Some(true)
    );

    assert_eq!(report.column_profiles[2].name, "tie_b");
    assert_eq!(report.column_profiles[2].unique_count, Some(40_000));
    assert_eq!(
        report.column_profiles[2].unique_count_is_approximate,
        Some(false)
    );

    assert_eq!(report.column_profiles[3].name, "low");
    assert_eq!(report.column_profiles[3].unique_count, Some(4));
    assert_eq!(
        report.column_profiles[3].unique_count_is_approximate,
        Some(false)
    );
}

#[cfg(feature = "arrow")]
#[test]
fn typed_arrow_arms_cover_decimals_float32_dicts_views_nested_binary_and_repeatable_reads() {
    use std::sync::Arc;

    use arrow::array::{
        Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
        Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array, DictionaryArray,
        DurationMillisecondArray, DurationSecondArray, FixedSizeBinaryArray, Float32Array,
        Float64Array, Int64Array, LargeBinaryArray, LargeStringArray, ListArray, StringArray,
        StringViewArray, Time32SecondArray, TimestampMicrosecondArray, UInt64Array,
    };
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    use arrow::datatypes::{DataType as ArrowDataType, Field, Int8Type, Schema, i256};
    use arrow::record_batch::RecordBatch;
    use dataprof_parquet::RecordBatchAnalyzer;
    use dataprof_parquet::record_batch_analyzer::ColumnAnalyzer;

    // 1. All four decimal widths (32, 64, 128, 256) yield exact expected Float stats.
    let d32 = Decimal32Array::from(vec![Some(125), None, Some(375)])
        .with_precision_and_scale(6, 2)
        .unwrap();
    let d64 = Decimal64Array::from(vec![Some(125), None, Some(375)])
        .with_precision_and_scale(12, 2)
        .unwrap();
    let d128 = Decimal128Array::from(vec![Some(125), None, Some(375)])
        .with_precision_and_scale(18, 2)
        .unwrap();
    let d256 = Decimal256Array::from(vec![
        Some(i256::from_i128(125)),
        None,
        Some(i256::from_i128(375)),
    ])
    .with_precision_and_scale(38, 2)
    .unwrap();

    for (label, array) in [
        ("d32", Arc::new(d32) as ArrayRef),
        ("d64", Arc::new(d64) as ArrayRef),
        ("d128", Arc::new(d128) as ArrayRef),
        ("d256", Arc::new(d256) as ArrayRef),
    ] {
        let mut col = ColumnAnalyzer::new(array.data_type());
        col.process_array(array.as_ref()).unwrap();
        let profile = col.to_column_profile(
            label.to_string(),
            false,
            false,
            None,
            &SemanticHints::default(),
        );
        assert_eq!(profile.data_type, DataType::Float, "{label}");
        assert_eq!((profile.total_count, profile.null_count), (3, 1), "{label}");
        assert_eq!(profile.unique_count, Some(2), "{label}");
        assert!(profile.fingerprint.is_some(), "{label} has fingerprint");
        let ColumnStats::Numeric(stats) = profile.stats else {
            panic!("expected numeric stats for {label}");
        };
        assert_eq!(stats.min, 1.25, "{label}");
        assert_eq!(stats.max, 3.75, "{label}");
        assert_eq!(stats.mean, 2.5, "{label}");
    }

    // 2. Float32 promotion (NaN -> missing null, Infinity -> invalid), Dict, Views, Binary, Nested, Boolean, Dates, Duration.
    let dict: DictionaryArray<Int8Type> = vec![Some("10"), Some("20"), None, Some("30")]
        .into_iter()
        .collect();
    let utf8_view = StringViewArray::from(vec![Some("10"), Some("20"), None, Some("30")]);
    let large_utf8 = LargeStringArray::from(vec![Some("10"), Some("20"), None, Some("30")]);
    let bin_plain = BinaryArray::from_opt_vec(vec![
        Some(b"aa".as_slice()),
        Some(b"bb".as_slice()),
        None,
        Some(b"aa".as_slice()),
    ]);
    let bin_large = LargeBinaryArray::from_opt_vec(vec![
        Some(b"aa".as_slice()),
        Some(b"bb".as_slice()),
        None,
        Some(b"aa".as_slice()),
    ]);
    let bin_view = BinaryViewArray::from(vec![
        Some(b"aa".as_slice()),
        Some(b"bb".as_slice()),
        None,
        Some(b"aa".as_slice()),
    ]);
    let list_item = Arc::new(Field::new("item", ArrowDataType::Int64, true));
    let nested = ListArray::new(
        list_item,
        OffsetBuffer::from_lengths([1, 0, 1, 0]),
        Arc::new(Int64Array::from(vec![1, 2])),
        Some(NullBuffer::from(vec![true, false, true, true])),
    );
    let f32_col = Float32Array::from(vec![
        Some(1.25_f32),
        Some(f32::NAN),
        Some(f32::INFINITY),
        Some(3.75_f32),
    ]);
    let f64_promoted = Float64Array::from(vec![
        Some(f64::from(1.25_f32)),
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::from(3.75_f32)),
    ]);
    let bool_col = BooleanArray::from(vec![Some(true), Some(false), None, Some(true)]);
    let date32_col = Date32Array::from(vec![Some(19_723), Some(19_724), None, Some(19_725)]);
    let date64_col = Date64Array::from(vec![
        Some(1_704_067_200_000),
        Some(1_704_153_600_000),
        None,
        Some(1_704_240_000_000),
    ]);
    let ts_col = TimestampMicrosecondArray::from(vec![
        Some(1_704_067_200_000_000),
        Some(1_704_153_600_000_000),
        None,
        Some(1_704_240_000_000_000),
    ]);
    let dur_s = DurationSecondArray::from(vec![Some(10), Some(20), None, Some(30)]);
    let dur_ms = DurationMillisecondArray::from(vec![Some(100), Some(200), None, Some(300)]);
    let u64_wide = UInt64Array::from(vec![
        Some((1_u64 << 54) + 1),
        Some((1_u64 << 54) + 3),
        None,
        Some((1_u64 << 54) + 5),
    ]);

    let schema = Arc::new(Schema::new(vec![
        Field::new("dict", dict.data_type().clone(), true),
        Field::new("utf8_view", utf8_view.data_type().clone(), true),
        Field::new("large_utf8", large_utf8.data_type().clone(), true),
        Field::new("bin", bin_plain.data_type().clone(), true),
        Field::new("large_bin", bin_large.data_type().clone(), true),
        Field::new("bin_view", bin_view.data_type().clone(), true),
        Field::new("nested", nested.data_type().clone(), true),
        Field::new("f32", f32_col.data_type().clone(), true),
        Field::new("f64", f64_promoted.data_type().clone(), true),
        Field::new("flag", bool_col.data_type().clone(), true),
        Field::new("d32", date32_col.data_type().clone(), true),
        Field::new("d64", date64_col.data_type().clone(), true),
        Field::new("ts", ts_col.data_type().clone(), true),
        Field::new("dur_s", dur_s.data_type().clone(), true),
        Field::new("dur_ms", dur_ms.data_type().clone(), true),
        Field::new("u64_wide", u64_wide.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(dict),
            Arc::new(utf8_view),
            Arc::new(large_utf8),
            Arc::new(bin_plain),
            Arc::new(bin_large),
            Arc::new(bin_view),
            Arc::new(nested),
            Arc::new(f32_col),
            Arc::new(f64_promoted),
            Arc::new(bool_col),
            Arc::new(date32_col),
            Arc::new(date64_col),
            Arc::new(ts_col),
            Arc::new(dur_s),
            Arc::new(dur_ms),
            Arc::new(u64_wide),
        ],
    )
    .unwrap();

    // Even with statistics/patterns/quality turned off in AnalysisOptions,
    // RecordBatchAnalyzer keeps feeding the full lexical tally and honours
    // the skip flags passed to `to_profiles_with_hints`.
    let hints = SemanticHints::new(vec![], vec!["nested".to_string(), "flag".to_string()]);
    let opts = AnalysisOptions::default()
        .with_metric_packs(Some(vec![MetricPack::Schema]))
        .with_semantic_hints(hints.clone());
    let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(&opts);
    analyzer.process_batch(&batch).unwrap();

    let profiles = analyzer.to_profiles_with_hints(false, false, None, &hints);
    let col = |name: &str| profiles.iter().find(|p| p.name == name).unwrap();

    // Dictionary, Utf8View and LargeUtf8 all infer Integer with mean 20.0.
    for name in ["dict", "utf8_view", "large_utf8"] {
        let p = col(name);
        assert_eq!(p.data_type, DataType::Integer, "{name}");
        assert_eq!((p.total_count, p.null_count), (4, 1), "{name}");
        assert_eq!(p.unique_count, Some(3), "{name}");
        let ColumnStats::Numeric(n) = &p.stats else {
            panic!("expected numeric stats for {name}");
        };
        assert_eq!((n.min, n.max, n.mean), (10.0, 30.0, 20.0), "{name}");
    }

    // Binary, LargeBinary and BinaryView: distinct by bytes (2 distinct),
    // placeholder in sample, no stats, no patterns, canonical byte fingerprint.
    let samples = analyzer.create_sample_columns();
    let expected_bin_fp = col("bin").fingerprint.clone();
    assert!(expected_bin_fp.is_some());
    for name in ["bin", "large_bin", "bin_view"] {
        let p = col(name);
        assert_eq!(p.data_type, DataType::String, "{name}");
        assert_eq!((p.total_count, p.null_count), (4, 1), "{name}");
        assert_eq!(p.unique_count, Some(2), "{name}");
        assert!(matches!(p.stats, ColumnStats::None), "{name}");
        assert!(p.patterns.is_none(), "{name}");
        assert_eq!(p.fingerprint, expected_bin_fp, "{name}");
        assert_eq!(
            samples[name],
            vec!["<binary:2 bytes>", "<binary:2 bytes>", "<binary:2 bytes>"],
            "{name}"
        );
    }

    // Nested stays Nested even under an identifier hint, with counts only.
    let nested_p = col("nested");
    assert_eq!(nested_p.data_type, DataType::Nested);
    assert_eq!((nested_p.total_count, nested_p.null_count), (4, 1));
    assert_eq!(nested_p.unique_count, None);
    assert_eq!(nested_p.fingerprint, None);
    assert!(matches!(nested_p.stats, ColumnStats::None));

    // Float32 matches promoted Float64 (except native_type), NaN is missing null, Inf is invalid.
    let f32_p = col("f32");
    let f64_p = col("f64");
    assert_eq!((f32_p.total_count, f32_p.null_count), (4, 1));
    assert_eq!(analyzer.column_missing_count("f32"), Some(1));
    assert_eq!(f32_p.invalid_count, Some(1));
    assert_eq!(f32_p.fingerprint, f64_p.fingerprint);
    assert!(f32_p.fingerprint.is_some());
    let ColumnStats::Numeric(f32_stats) = &f32_p.stats else {
        panic!("expected numeric stats for f32");
    };
    assert_eq!(
        (f32_stats.min, f32_stats.max, f32_stats.mean),
        (1.25, 3.75, 2.5)
    );

    // Boolean without identifier hint reports BooleanStats; with identifier hint reports Text lengths.
    let plain_profiles = analyzer.to_profiles(false, false, None);
    let plain_flag = plain_profiles.iter().find(|p| p.name == "flag").unwrap();
    assert_eq!(plain_flag.data_type, DataType::Boolean);
    assert!(plain_flag.fingerprint.is_some());
    let ColumnStats::Boolean(b) = &plain_flag.stats else {
        panic!("expected boolean stats");
    };
    assert_eq!((b.true_count, b.false_count), (2, 1));
    assert_eq!(col("flag").data_type, DataType::Identifier);
    let ColumnStats::Text(flag_len) = &col("flag").stats else {
        panic!("expected identifier text lengths on boolean column");
    };
    assert_eq!((flag_len.min_length, flag_len.max_length), (4, 5));

    // Date32, Date64, Timestamp report Date stats and fingerprint; Duration reports Integer base stats and withheld fingerprint.
    for name in ["d32", "d64", "ts"] {
        let p = col(name);
        assert_eq!(p.data_type, DataType::Date, "{name}");
        assert_eq!(p.invalid_count, Some(0), "{name}");
        assert!(p.fingerprint.is_some(), "{name}");
        assert!(matches!(p.stats, ColumnStats::DateTime(_)), "{name}");
    }
    for (name, exp_min, exp_max, suffix) in
        [("dur_s", 10.0, 30.0, "s"), ("dur_ms", 100.0, 300.0, "ms")]
    {
        let p = col(name);
        assert_eq!(p.data_type, DataType::Integer, "{name}");
        assert_eq!(p.fingerprint, None, "{name}");
        let ColumnStats::Numeric(n) = &p.stats else {
            panic!("expected numeric stats for {name}");
        };
        assert_eq!((n.min, n.max), (exp_min, exp_max), "{name}");
        assert!(
            samples[name].iter().all(|s| s.ends_with(suffix)),
            "{name}: {:?}",
            samples[name]
        );
    }

    // Wide UInt64 preserves exact order extremes past 2^53.
    let ColumnStats::Numeric(u64_stats) = &col("u64_wide").stats else {
        panic!("expected numeric stats for u64_wide");
    };
    let exact = u64_stats.exact.as_ref().expect("wide u64 exact stats");
    assert_eq!(exact.min, ((1_u64 << 54) + 1).to_string());
    assert_eq!(exact.max, ((1_u64 << 54) + 5).to_string());

    // 3. Standalone ColumnAnalyzer: repeatable reads with different options + continue processing.
    let custom_opts = AnalysisOptions::default().with_null_values(NullValues::add(["MISSING"]));
    let mut standalone =
        ColumnAnalyzer::new_with_options("code", &ArrowDataType::Utf8, &custom_opts).unwrap();
    standalone
        .process_array(&StringArray::from(vec![Some("10"), Some("MISSING"), None]))
        .unwrap();
    let first_skip = standalone.to_column_profile(
        "code".to_string(),
        true,
        true,
        None,
        &SemanticHints::default(),
    );
    assert!(matches!(first_skip.stats, ColumnStats::None));
    assert!(first_skip.patterns.is_none());
    assert_eq!((first_skip.total_count, first_skip.null_count), (3, 2));
    assert_eq!(standalone.state().missing_count(), 1);

    let first_full = standalone.to_column_profile(
        "code".to_string(),
        false,
        false,
        None,
        &SemanticHints::default(),
    );
    assert_eq!(first_full.data_type, DataType::Integer);
    assert!(matches!(first_full.stats, ColumnStats::Numeric(_)));

    // Keep processing after reading a profile.
    standalone
        .process_array(&StringArray::from(vec![Some("30")]))
        .unwrap();
    let after = standalone.to_column_profile(
        "code".to_string(),
        false,
        false,
        None,
        &SemanticHints::default(),
    );
    assert_eq!((after.total_count, after.null_count), (4, 2));
    let ColumnStats::Numeric(after_n) = after.stats else {
        panic!("expected numeric stats after second array");
    };
    assert_eq!((after_n.min, after_n.max, after_n.mean), (10.0, 30.0, 20.0));

    // 4. Generic fallback (Time32, FixedSizeBinary) and formatter failure
    //    (invalid timestamp timezone) propagate Err cleanly without mutating counts.
    let time_col = Time32SecondArray::from(vec![Some(3600), None, Some(7200)]);
    let mut time_analyzer = ColumnAnalyzer::new(time_col.data_type());
    time_analyzer.process_array(&time_col).unwrap();
    let time_profile = time_analyzer.to_column_profile(
        "t".to_string(),
        false,
        false,
        None,
        &SemanticHints::default(),
    );
    assert_eq!((time_profile.total_count, time_profile.null_count), (3, 1));
    assert_eq!(time_profile.unique_count, Some(2));
    assert_eq!(time_profile.fingerprint, None);

    let fsb = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        vec![
            Some([0x0a, 0x0b].as_slice()),
            None,
            Some([0x0c, 0x0d].as_slice()),
        ]
        .into_iter(),
        2,
    )
    .unwrap();
    let mut fsb_analyzer = ColumnAnalyzer::new(fsb.data_type());
    fsb_analyzer.process_array(&fsb).unwrap();
    let fsb_profile = fsb_analyzer.to_column_profile(
        "fsb".to_string(),
        false,
        false,
        None,
        &SemanticHints::default(),
    );
    assert_eq!(fsb_profile.data_type, DataType::String);
    assert_eq!(fsb_profile.unique_count, Some(2));
    assert!(matches!(fsb_profile.stats, ColumnStats::None));
    assert!(fsb_profile.patterns.is_none());
    assert!(fsb_profile.fingerprint.is_some());

    let bad_tz = TimestampMicrosecondArray::from(vec![Some(0)]).with_timezone("Not/A_Zone");
    let mut bad_tz_col = ColumnAnalyzer::new(bad_tz.data_type());
    let err = bad_tz_col.process_array(&bad_tz).unwrap_err();
    assert!(err.to_string().contains("Not/A_Zone"), "{err}");
    assert_eq!(bad_tz_col.state().total_count(), 0);
    let untouched = ColumnAnalyzer::new(bad_tz.data_type());
    assert!(untouched.state().finish_profile().fingerprint.is_some());
    assert_eq!(
        bad_tz_col.state().finish_profile().fingerprint,
        untouched.state().finish_profile().fingerprint,
        "a refused array must not reach the fingerprint"
    );
}

#[cfg(feature = "arrow")]
#[test]
fn typed_arrow_chunk_invariance_masks_markers_and_seven_way_merge() {
    use std::sync::Arc;

    use arrow::array::{
        Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
        Int64Array, LargeStringArray, ListArray, StringArray,
    };
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use dataprof_parquet::RecordBatchAnalyzer;
    use dataprof_parquet::record_batch_analyzer::ColumnAnalyzer;

    // 1. Chunk invariance (one batch vs three batches) above 10,000 rows so the
    //    seeded reservoir sample is exercised across batch boundaries.
    let n = 10_500usize;
    let ids = Int64Array::from_iter((0..n).map(|i| (i % 25 != 0).then_some(i as i64)));
    let floats =
        Float32Array::from_iter((0..n).map(|i| (i % 31 != 0).then_some((i % 97) as f32 * 0.25)));
    let decimals = Decimal128Array::from_iter(
        (0..n).map(|i| (i % 29 != 0).then_some((i as i128 % 500) * 100 + 50)),
    )
    .with_precision_and_scale(10, 2)
    .unwrap();
    let labels = LargeStringArray::from_iter((0..n).map(|i| match i % 20 {
        0 => None,
        1 => Some("NA".to_string()),
        _ => Some(format!("v{}", i % 113)),
    }));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", ArrowDataType::Int64, true),
        Field::new("f32", ArrowDataType::Float32, true),
        Field::new("dec", decimals.data_type().clone(), true),
        Field::new("label", ArrowDataType::LargeUtf8, true),
    ]));
    let full_batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(ids),
            Arc::new(floats),
            Arc::new(decimals),
            Arc::new(labels),
        ],
    )
    .unwrap();

    let mut single = RecordBatchAnalyzer::new();
    single.process_batch(&full_batch).unwrap();

    let mut chunked = RecordBatchAnalyzer::new();
    for (offset, len) in [(0, 3_333), (3_333, 4_167), (7_500, 3_000)] {
        chunked
            .process_batch(&full_batch.slice(offset, len))
            .unwrap();
    }

    let single_profiles = single.to_profiles(false, false, None);
    let chunked_profiles = chunked.to_profiles(false, false, None);
    assert_eq!(single_profiles[0].stats_is_approximate(), Some(true));
    assert_eq!(
        serde_json::to_value(&single_profiles).unwrap(),
        serde_json::to_value(&chunked_profiles).unwrap()
    );
    assert_eq!(
        single.create_sample_columns(),
        chunked.create_sample_columns()
    );
    assert_eq!(
        single.column_missing_count("label"),
        chunked.column_missing_count("label")
    );
    assert_eq!(single.column_missing_count("label"), Some(n / 20));
    assert_eq!(single_profiles[3].null_count, (n / 20) * 2);

    // 2. Struct parent null mask separates source-missing from text null tokens.
    let mask_schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, true),
        Field::new("txt", ArrowDataType::Utf8, true),
    ]));
    let mask_batch = RecordBatch::try_new(
        mask_schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3), Some(4)])),
            Arc::new(StringArray::from(vec![
                Some("ok"),
                Some("NA"),
                Some("masked_value"),
                None,
            ])),
        ],
    )
    .unwrap();
    let row_nulls = NullBuffer::from(vec![true, true, false, true]);
    let mut masked_rba = RecordBatchAnalyzer::new();
    let masked = masked_rba
        .mask_struct_parent_nulls(&mask_batch, &row_nulls)
        .unwrap();
    masked_rba.process_batch(&masked).unwrap();
    let masked_profiles = masked_rba.to_profiles(false, false, None);
    assert_eq!(masked_profiles[0].null_count, 1);
    assert_eq!(masked_rba.column_missing_count("k"), Some(1));
    assert_eq!(masked_profiles[1].null_count, 3); // "NA", masked row 2, None row 3
    assert_eq!(masked_rba.column_missing_count("txt"), Some(2)); // masked row 2 + None row 3
    let parent_null_cols = masked_rba.into_struct_parent_null_columns();
    assert!(parent_null_cols.contains("k"));
    assert!(parent_null_cols.contains("txt"));

    // 3. Seven-way ColumnState::try_merge across typed ColumnAnalyzer arms.
    let total = 210usize;
    let typed_arrays: Vec<(&str, ArrayRef)> = vec![
        (
            "int64",
            Arc::new(Int64Array::from_iter(
                (0..total).map(|i| (i % 11 != 0).then_some(i as i64 * 3)),
            )),
        ),
        (
            "float32",
            Arc::new(Float32Array::from_iter(
                (0..total).map(|i| (i % 13 != 0).then_some((i % 29) as f32 * 0.5)),
            )),
        ),
        (
            "decimal128",
            Arc::new(
                Decimal128Array::from_iter(
                    (0..total).map(|i| (i % 17 != 0).then_some((i as i128) * 100 + 25)),
                )
                .with_precision_and_scale(10, 2)
                .unwrap(),
            ),
        ),
        (
            "boolean",
            Arc::new(BooleanArray::from_iter(
                (0..total).map(|i| (i % 7 != 0).then_some(i % 2 == 0)),
            )),
        ),
        (
            "date32",
            Arc::new(Date32Array::from_iter(
                (0..total).map(|i| (i % 19 != 0).then_some(19_723 + (i % 30) as i32)),
            )),
        ),
        (
            "binary",
            Arc::new(BinaryArray::from_iter((0..total).map(|i| {
                (i % 9 != 0).then(|| vec![(i % 16) as u8, ((i / 16) % 16) as u8])
            }))),
        ),
        (
            "utf8",
            Arc::new(StringArray::from_iter((0..total).map(|i| match i % 15 {
                0 => None,
                1 => Some("NA".to_string()),
                _ => Some(format!("row-{}", i % 23)),
            }))),
        ),
        (
            "nested",
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", ArrowDataType::Int64, true)),
                OffsetBuffer::from_lengths(std::iter::repeat_n(1, total)),
                Arc::new(Int64Array::from_iter_values(0..total as i64)),
                Some(NullBuffer::from_iter((0..total).map(|i| i % 8 != 0))),
            )),
        ),
    ];

    let splits = [
        (0, 17),
        (17, 0),
        (17, 43),
        (60, 25),
        (85, 50),
        (135, 35),
        (170, 40),
    ];
    // One fixed date: the analyzers' windows must match, also across midnight.
    let options =
        AnalysisOptions::default().with_reference_date(chrono::NaiveDate::from_ymd_opt(2025, 1, 1));
    for (label, array) in typed_arrays {
        let analyzer =
            || ColumnAnalyzer::new_with_options(label, array.data_type(), &options).unwrap();
        let mut full = analyzer();
        full.process_array(array.as_ref()).unwrap();
        let expected = full.to_column_profile(
            label.to_string(),
            false,
            false,
            None,
            &SemanticHints::default(),
        );

        let mut merged = analyzer().into_state();
        for &(offset, len) in &splits {
            let mut part = analyzer();
            part.process_array(array.slice(offset, len).as_ref())
                .unwrap();
            merged.try_merge(&part.into_state()).unwrap();
        }
        let actual = merged.finish_profile_with(label, false, false, None, false);
        assert_eq!(
            serde_json::to_value(&actual).unwrap(),
            serde_json::to_value(&expected).unwrap(),
            "7-way merge disagreed for {label}"
        );
    }
}

#[test]
fn empty_withheld_state_keeps_fingerprint_withheld_on_try_merge() {
    let mut left = ColumnState::bind(ColumnPlan::for_text("v"));
    left.withhold_fingerprint();
    let mut right = ColumnState::bind(ColumnPlan::for_text("v"));
    right.observe_value("42");
    assert!(right.finish_profile().fingerprint.is_some());

    let mut reversed = right.clone();
    reversed.try_merge(&left).unwrap();
    assert_eq!(reversed.finish_profile().fingerprint, None);

    left.try_merge(&right).unwrap();
    assert_eq!(left.finish_profile().fingerprint, None);
}

/// Durations accumulate their stored integers, so `1s` beside `1000ms` would
/// read as a mean of 500.5.
#[cfg(feature = "arrow")]
#[test]
fn typed_states_of_two_units_do_not_merge() {
    use arrow::array::{Array, DurationMillisecondArray, DurationSecondArray};

    let options =
        AnalysisOptions::default().with_reference_date(chrono::NaiveDate::from_ymd_opt(2025, 1, 1));
    let state = |array: &dyn Array| {
        let mut analyzer =
            dataprof_parquet::record_batch_analyzer::ColumnAnalyzer::new_with_options(
                "d",
                array.data_type(),
                &options,
            )
            .unwrap();
        analyzer.process_array(array).unwrap();
        analyzer.into_state()
    };
    let mut seconds = state(&DurationSecondArray::from(vec![1]));
    let millis = state(&DurationMillisecondArray::from(vec![1000]));

    let error = seconds.try_merge(&millis).unwrap_err();
    assert!(error.to_string().contains("value_type"), "{error}");
    assert_eq!(seconds.total_count(), 1);

    seconds
        .try_merge(&state(&DurationSecondArray::from(vec![3])))
        .unwrap();
    assert_eq!(seconds.total_count(), 2);
}

#[test]
fn metrics_helpers_on_column_state_cover_custom_validity_connectors_fast_hints_and_large_slices() {
    use dataprof_metrics::analysis::column::analyze_selected_column;
    use dataprof_metrics::{
        analyze_column_fast, analyze_column_with_analysis_options, analyze_declared_column,
    };

    // 1. Custom validity predicate is independent of the default null matcher:
    //    keep "NA" and "" when the caller marks them valid, drop "DROP".
    let raw: Vec<String> = ["NA", "", "DROP", "alpha", "beta"]
        .map(String::from)
        .to_vec();
    let custom = analyze_selected_column(
        "tag",
        &raw,
        |i| raw[i] != "DROP",
        &AnalysisOptions::default(),
        None,
    );
    assert_eq!((custom.total_count, custom.null_count), (5, 1));
    assert_eq!(custom.unique_count, Some(4));
    let ColumnStats::Text(text) = &custom.stats else {
        panic!("expected text stats");
    };
    assert_eq!((text.min_length, text.max_length), (0, 5));

    // 2. Connector modes: declared decimal keeps exact order stats and decimal
    //    fingerprint; binary32 (PostgreSQL FLOAT4 / MySQL FLOAT) promotes f32
    //    to f64 for its fingerprint and withholds on unparseable text.
    let f32_values = ["1.23495", "0.1", "3.0"].map(String::from).to_vec();
    let f64_promoted: Vec<String> = [1.23495_f32, 0.1_f32, 3.0_f32]
        .iter()
        .map(|v| format!("{:?}", f64::from(*v)))
        .collect();
    let pg_f4 = analyze_declared_column(
        "r",
        &f32_values,
        &AnalysisOptions::default(),
        Some(NativeType::new(NativeType::POSTGRESQL, "FLOAT4")),
    );
    let mysql_f4 = analyze_declared_column(
        "r",
        &f32_values,
        &AnalysisOptions::default(),
        Some(NativeType::new(NativeType::MYSQL, "FLOAT")),
    );
    let plain_f64 = analyze_column("r", &f64_promoted);
    assert!(pg_f4.fingerprint.is_some());
    assert_eq!(pg_f4.fingerprint, plain_f64.fingerprint);
    assert_eq!(mysql_f4.fingerprint, plain_f64.fingerprint);

    let bad_f4 = analyze_declared_column(
        "r",
        &["1.5".to_string(), "oops".to_string()],
        &AnalysisOptions::default(),
        Some(NativeType::new(NativeType::POSTGRESQL, "FLOAT4")),
    );
    assert_eq!(bad_f4.fingerprint, None);

    // Declared decimal (17 digits) keeps exact order extremes and fingerprint.
    let dec_values: Vec<String> = ["9999999999999.80", "9999999999999.81", "9999999999999.82"]
        .map(String::from)
        .to_vec();
    let pg_dec = analyze_declared_column(
        "amt",
        &dec_values,
        &AnalysisOptions::default(),
        Some(NativeType::new(NativeType::POSTGRESQL, "NUMERIC")),
    );
    assert!(pg_dec.fingerprint.is_some());
    let ColumnStats::Numeric(dec_stats) = &pg_dec.stats else {
        panic!("expected numeric stats for declared decimal");
    };
    let dec_exact = dec_stats.exact.as_ref().expect("declared decimal exact");
    assert_eq!(dec_exact.min, "9999999999999.8");
    assert_eq!(dec_exact.max, "9999999999999.82");

    // 3. Fast helper omits distinct and patterns as absent (None), never zero/empty.
    let emails: Vec<String> = ["a@example.com", "b@example.com"]
        .map(String::from)
        .to_vec();
    let fast = analyze_column_fast("email", &emails);
    assert_eq!(fast.unique_count, None);
    assert_eq!(fast.unique_count_is_approximate, None);
    assert_eq!(fast.unique_count_lower_bound, None);
    assert!(fast.patterns.is_none());
    assert!(matches!(fast.stats, ColumnStats::Text(_)));

    // 4. Hints: identifier coercion selects text stats over numeric values.
    let hint_opts = AnalysisOptions::default()
        .with_semantic_hints(SemanticHints::new(vec![], vec!["id".to_string()]));
    let hinted =
        analyze_column_with_analysis_options("id", &["100".into(), "2000".into()], &hint_opts);
    assert_eq!(hinted.data_type, DataType::Identifier);
    let ColumnStats::Text(id_len) = &hinted.stats else {
        panic!("expected text lengths for identifier hint");
    };
    assert_eq!((id_len.min_length, id_len.max_length), (3, 4));

    // 5. Materialized retention past 10,000 values: keeps every present value and
    //    samples parsed numbers at finish, so 9,900 valid numbers + 1,100 invalid
    //    tokens stays exact (not sampled down by the invalids as streaming does),
    //    and outlier counts cover all parsed numbers above 10,000.
    let mut mixed_11k: Vec<String> = (1..=9_900).map(|i| i.to_string()).collect();
    mixed_11k.extend((0..1_100).map(|i| format!("bad_{i}")));
    let mixed_profile = analyze_column("v", &mixed_11k);
    assert_eq!(mixed_profile.data_type, DataType::Float);
    assert_eq!(mixed_profile.invalid_count, Some(1_100));
    let ColumnStats::Numeric(mixed_stats) = &mixed_profile.stats else {
        panic!("expected numeric stats");
    };
    assert_eq!(mixed_stats.median, Some(4_950.5));
    assert_ne!(mixed_stats.is_approximate, Some(true));

    // 10,500 normal values + 500 extreme outliers: every outlier is counted over
    // the full materialized slice rather than only the 10,000-value sample.
    let mut outliers_11k: Vec<String> = (0..10_500).map(|i| (i % 10).to_string()).collect();
    outliers_11k.extend(std::iter::repeat_n("1000000".to_string(), 500));
    let outlier_profile = analyze_column("v", &outliers_11k);
    let ColumnStats::Numeric(outlier_stats) = &outlier_profile.stats else {
        panic!("expected numeric stats");
    };
    assert_eq!(outlier_stats.is_approximate, Some(true));
    assert_eq!(outlier_stats.outlier_count, Some(500));
}

/// A union has no validity buffer: `is_null` is false for every slot while
/// `logical_null_count` reports its child nulls. A child null is counted as a
/// null and never profiled as a value.
#[cfg(feature = "arrow")]
#[test]
fn a_union_child_null_is_a_null_and_not_a_value() {
    use arrow::array::{Array, Int64Array, StringArray, UnionArray};
    use arrow::buffer::ScalarBuffer;
    use arrow::datatypes::{DataType as ArrowType, Field, UnionFields};
    use std::sync::Arc;

    let fields: UnionFields = [
        (0_i8, Arc::new(Field::new("n", ArrowType::Int64, true))),
        (1_i8, Arc::new(Field::new("s", ArrowType::Utf8, true))),
    ]
    .into_iter()
    .collect();
    let union = UnionArray::try_new(
        fields,
        ScalarBuffer::from(vec![0_i8, 0, 1]),
        None,
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, None])),
            Arc::new(StringArray::from(vec![None, None, Some("a")])),
        ],
    )
    .unwrap();
    assert_eq!((union.null_count(), union.logical_null_count()), (0, 1));

    let mut analyzer =
        dataprof_parquet::record_batch_analyzer::ColumnAnalyzer::new(union.data_type());
    analyzer.process_array(&union).unwrap();
    let profile =
        analyzer.to_column_profile("u".into(), false, false, None, &SemanticHints::default());
    assert_eq!((profile.total_count, profile.null_count), (3, 1));
    // The present rows render as "{n=1}" and "{s=a}".
    assert_eq!(profile.unique_count, Some(2));
    let ColumnStats::Text(text) = &profile.stats else {
        panic!("expected text stats, got {:?}", profile.stats);
    };
    assert_eq!(
        (text.min_length, text.max_length, text.avg_length),
        (5, 5, 5.0)
    );
}

trait ProfileStatsApproxExt {
    fn stats_is_approximate(&self) -> Option<bool>;
}

impl ProfileStatsApproxExt for dataprof::ColumnProfile {
    fn stats_is_approximate(&self) -> Option<bool> {
        match &self.stats {
            ColumnStats::Numeric(n) => n.is_approximate,
            _ => None,
        }
    }
}
