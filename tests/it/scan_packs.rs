//! Pack selection must change scan cost without changing the report (#1563).
use std::fmt::Write as _;
use std::io::Write;

use dataprof::{
    EngineType, MetricPack, Profiler, analyze_csv_from_reader, analyze_csv_from_reader_with_options,
};
use dataprof_core::AnalysisOptions;
use dataprof_runtime::{ReportAssembler, profiles_from_streaming, quality_check_samples};
use tempfile::NamedTempFile;

fn fixtures() -> Vec<(&'static str, String)> {
    let names = (0..24)
        .map(|i| format!("v{i}"))
        .collect::<Vec<_>>()
        .join(",");
    let wide = format!(
        "{names}\n{}\n{}\n",
        ["0123"; 24].join(","),
        ["12.30"; 24].join(",")
    );
    vec![
        ("narrow", "id,code,email\n1,007,a@example.org\n2,018,b@example.org\n3,190,c@example.org\n".into()),
        ("wide", wide),
        ("dates", "date,local,stamp\n2024-02-29,23/01/2020,20240229\n2024-02-30,04/05/2021,20240301\n2024-04-04,05/06/2022,20240302\n2024-05-01,01/13/2020,20240303\n".into()),
        ("mojibake", "name,amount\nFranÃ§ois,\"1.234,56\"\nJos\u{fffd},\"23,45\"\n".into()),
        ("ragged", "id,a,b\n1,abc,x\n1,abc\n1,abc,\n1,abc,x\n2,,y,extra\n".into()),
    ]
}

#[test]
fn selected_reports_match_full_scan() {
    use MetricPack::{Patterns, Quality, Schema, Statistics};
    for (name, csv) in fixtures() {
        let mut file = NamedTempFile::with_suffix(".csv").unwrap();
        file.write_all(csv.as_bytes()).unwrap();
        // Keep the full in-memory scan and apply the selection only at assembly.
        // Simply deleting patterns from a full report would leave validity scored.
        let (_, full, rows, _) =
            analyze_csv_from_reader(csv.as_bytes(), &Default::default()).unwrap();
        for packs in [
            vec![Schema],
            vec![Schema, Statistics],
            vec![Schema, Statistics, Patterns],
            vec![Schema, Quality],
            MetricPack::all(),
        ] {
            let options = AnalysisOptions::default().with_metric_packs(Some(packs.clone()));
            for engine in [EngineType::Incremental, EngineType::Columnar] {
                let actual = Profiler::new()
                    .engine(engine)
                    .metric_packs(packs.clone())
                    .analyze_file(file.path())
                    .unwrap();
                assert_eq!(actual.execution.rows_processed, rows);
                // Reuse only provenance and run-specific measurements.
                let mut expected =
                    ReportAssembler::new(actual.data_source.clone(), actual.execution.clone())
                        .columns(profiles_from_streaming(
                            &full,
                            !options.include_statistics(),
                            !options.include_patterns(),
                            None,
                        ))
                        .with_quality_data(quality_check_samples(&full))
                        .with_lexical_tallies(full.lexical_tallies())
                        .with_timeliness_tallies(full.timeliness_tallies())
                        .with_row_duplicates(full.row_duplicate_summary())
                        .with_row_completeness(full.row_completeness_summary())
                        .with_analysis_options(&options)
                        .build();
                expected.id.clone_from(&actual.id);
                expected.timestamp.clone_from(&actual.timestamp);
                expected.source_identity.clone_from(&actual.source_identity);
                assert_eq!(
                    serde_json::to_value(&actual).unwrap(),
                    serde_json::to_value(&expected).unwrap(),
                    "{name} {engine:?} {packs:?}"
                );
            }
        }
    }
}

fn selected_scan(packs: Vec<MetricPack>) -> dataprof_runtime::StreamingColumnCollection {
    let options = AnalysisOptions::default().with_metric_packs(Some(packs));
    let csv = b"email,amount\na@example.org,0.00000000000000000001\nb@example.org,0.00000000000000000002\n";
    analyze_csv_from_reader_with_options(&csv[..], &Default::default(), &options)
        .unwrap()
        .1
}

#[test]
fn omitted_tallies_do_not_allocate() {
    use MetricPack::{Patterns, Quality, Schema};
    // An email allocates pattern counts and a high scale allocates a histogram entry.
    for packs in [
        vec![Schema],
        vec![Patterns],
        vec![Quality],
        MetricPack::all(),
    ] {
        let tallies = selected_scan(packs.clone()).lexical_tallies();
        assert_eq!(tallies["email"].heap_bytes() > 0, packs.contains(&Patterns));
        assert_eq!(tallies["amount"].heap_bytes() > 0, packs.contains(&Quality));
    }
}

#[test]
fn omitted_quality_leaves_row_trackers_empty() {
    let stats = selected_scan(vec![MetricPack::Schema]);
    assert!(stats.row_duplicate_summary().is_none());
    assert!(stats.row_completeness_summary().is_none());
    assert!(stats.typed_row_completeness_summary().is_none());
    let full = selected_scan(vec![MetricPack::Quality]);
    assert_eq!(full.row_duplicate_summary().unwrap().rows_checked, 2);
    assert_eq!(full.row_completeness_summary().unwrap().complete_rows, 2);
}

#[test]
fn skipped_rows_can_keep_a_column_exact() {
    // At 65,000 distinct rows the column set fits in the budget on its own.
    // The full scan spills it because the row set competes for the same space.
    // A scan without quality holds no row set, so the column stays exact: the
    // one difference a deselected pack may make (#1563).
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    let mut csv = String::from("id\n");
    for id in 0..65_000 {
        writeln!(csv, "{id}").unwrap();
    }
    file.write_all(csv.as_bytes()).unwrap();
    for engine in [EngineType::Incremental, EngineType::Columnar] {
        let run = |packs| {
            Profiler::new()
                .engine(engine)
                .memory_limit_mb(2)
                .metric_packs(packs)
                .analyze_file(file.path())
                .unwrap()
        };
        let full = run(MetricPack::all());
        assert_eq!(
            full.column_profiles[0].unique_count_is_approximate,
            Some(true),
            "{engine:?}"
        );
        let selected = run(vec![
            MetricPack::Schema,
            MetricPack::Statistics,
            MetricPack::Patterns,
        ]);
        let column = &selected.column_profiles[0];
        assert_eq!(column.unique_count, Some(65_000), "{engine:?}");
        assert_ne!(column.unique_count_is_approximate, Some(true), "{engine:?}");
        let without_distinct = |report: &dataprof::ProfileReport| {
            let mut value = serde_json::to_value(&report.column_profiles[0]).unwrap();
            value
                .as_object_mut()
                .unwrap()
                .retain(|key, _| !key.starts_with("unique_count"));
            value
        };
        assert_eq!(
            without_distinct(&selected),
            without_distinct(&full),
            "{engine:?}"
        );
    }
}
