//! Semantic hints on database queries match file profiling (#1450).
//!
//! `positive_columns`, `identifier_columns`, `temporal_columns`, and
//! `temporal_pairs` apply to database queries over SQLite, PostgreSQL, and
//! MySQL the same way they apply to files on disk, in both report dialects,
//! including binding evidence, recorded settings, `compare()`, and quality
//! gates.
//!
//! SQLite runs everywhere. PostgreSQL and MySQL run when `POSTGRES_TEST_URL`
//! and `MYSQL_TEST_URL` are set.
//!
//! `python/tests/test_database_semantic_hints.py` is the Python twin.

use std::io::Write;

use dataprof::{
    AnalysisOptions, ColumnStats, DataProfilerError, DataSource, DataType, DatabaseConfig,
    MetricPack, NaiveDate, ProfileReport, Profiler, QualityDimension, QualityPolicy, QueryEngine,
    ReportDelta, ReportSide, SemanticHints,
};
use serde_json::Value;
use tempfile::NamedTempFile;

const REFERENCE_DATE: &str = "2026-06-10";

struct Row {
    order_id: i64,
    pressure: i64,
    updated_at: &'static str,
    recorded_on: &'static str,
    phase_a: &'static str,
    phase_b: &'static str,
    note: &'static str,
}

/// Five rows designed so every hint produces a non-vacuous, observable effect:
/// - `order_id`: `1002` repeats (80% key uniqueness) and `100000` is an IQR
///   outlier unless coerced to `Identifier`.
/// - `pressure`: two negatives out of five under `positive_columns`.
/// - `updated_at`: one stale (`2021-06-09`), one cutoff (`2021-06-10`), one
///   future (`2026-06-11`), and two invalid (`bad-date-1`, `not-a-date`), so
///   the column infers as `String` and `temporal_columns` drives both
///   staleness and timeliness `invalid_dates`.
/// - `recorded_on`: valid ISO dates (native SQL `DATE` on Postgres/MySQL),
///   including one stale (`2020-01-01`) and one future (`2026-06-12`).
/// - `phase_a` / `phase_b`: neutral names paired only via `temporal_pairs`,
///   with two start-after-end violations out of five rows.
/// - `note`: plain text for inert-hint checks.
const ROWS: [Row; 5] = [
    Row {
        order_id: 1001,
        pressure: 101325,
        updated_at: "2021-06-09",
        recorded_on: "2020-01-01",
        phase_a: "2026-01-01",
        phase_b: "2026-02-01",
        note: "alpha",
    },
    Row {
        order_id: 1002,
        pressure: -500,
        updated_at: "2021-06-10",
        recorded_on: "2024-01-01",
        phase_a: "2026-03-10",
        phase_b: "2026-03-01",
        note: "beta",
    },
    Row {
        order_id: 1002,
        pressure: 100900,
        updated_at: "bad-date-1",
        recorded_on: "2025-01-01",
        phase_a: "2026-04-01",
        phase_b: "2026-04-01",
        note: "gamma",
    },
    Row {
        order_id: 1004,
        pressure: -12,
        updated_at: "2026-06-11",
        recorded_on: "2026-06-10",
        phase_a: "2026-05-01",
        phase_b: "2026-04-15",
        note: "delta",
    },
    Row {
        order_id: 100000,
        pressure: 101100,
        updated_at: "not-a-date",
        recorded_on: "2026-06-12",
        phase_a: "2026-06-01",
        phase_b: "2026-06-05",
        note: "epsilon",
    },
];

fn fixed_date() -> NaiveDate {
    NaiveDate::parse_from_str(REFERENCE_DATE, "%Y-%m-%d").unwrap()
}

fn csv_fixture() -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    writeln!(
        file,
        "order_id,pressure,updated_at,recorded_on,phase_a,phase_b,note"
    )
    .unwrap();
    for r in &ROWS {
        writeln!(
            file,
            "{},{},{},{},{},{},{}",
            r.order_id, r.pressure, r.updated_at, r.recorded_on, r.phase_a, r.phase_b, r.note
        )
        .unwrap();
    }
    file.flush().unwrap();
    file
}

fn all_hints() -> SemanticHints {
    SemanticHints::new(vec!["pressure".to_string()], vec!["order_id".to_string()])
        .with_temporal_columns(vec!["updated_at".to_string(), "recorded_on".to_string()])
        .with_temporal_pairs(vec![("phase_a".to_string(), "phase_b".to_string())])
}

fn configure_all_hints(profiler: Profiler) -> Profiler {
    profiler
        .reference_date(fixed_date())
        .positive_columns(vec!["pressure".to_string()])
        .identifier_columns(vec!["order_id".to_string()])
        .temporal_columns(vec!["updated_at".to_string(), "recorded_on".to_string()])
        .temporal_pairs(vec![("phase_a".to_string(), "phase_b".to_string())])
}

#[derive(Clone, Copy)]
enum Dialect {
    #[cfg(feature = "sqlite")]
    Sqlite,
    #[cfg(feature = "postgres")]
    Postgres,
    #[cfg(feature = "mysql")]
    MySql,
}

fn query_for(dialect: Dialect) -> String {
    let date_expr = |s: &str| match dialect {
        #[cfg(feature = "sqlite")]
        Dialect::Sqlite => format!("'{s}'"),
        #[cfg(feature = "postgres")]
        Dialect::Postgres => format!("DATE '{s}'"),
        #[cfg(feature = "mysql")]
        Dialect::MySql => format!("CAST('{s}' AS DATE)"),
    };
    let text_expr = |s: &str| match dialect {
        #[cfg(feature = "postgres")]
        Dialect::Postgres => format!("'{s}'::text"),
        #[cfg(feature = "sqlite")]
        Dialect::Sqlite => format!("'{s}'"),
        #[cfg(feature = "mysql")]
        Dialect::MySql => format!("'{s}'"),
    };
    let mut parts = Vec::with_capacity(ROWS.len());
    for (index, r) in ROWS.iter().enumerate() {
        let mut select = format!(
            "SELECT {} AS order_id, {} AS pressure, {} AS updated_at, {} AS recorded_on, {} AS phase_a, {} AS phase_b, {} AS note",
            r.order_id,
            r.pressure,
            text_expr(r.updated_at),
            date_expr(r.recorded_on),
            date_expr(r.phase_a),
            date_expr(r.phase_b),
            text_expr(r.note),
        );
        if index > 0 {
            select = format!(
                "SELECT {}, {}, {}, {}, {}, {}, {}",
                r.order_id,
                r.pressure,
                text_expr(r.updated_at),
                date_expr(r.recorded_on),
                date_expr(r.phase_a),
                date_expr(r.phase_b),
                text_expr(r.note),
            );
        }
        parts.push(select);
    }
    parts.join(" UNION ALL ")
}

fn db_config(url: &str) -> DatabaseConfig {
    DatabaseConfig {
        connection_string: url.to_string(),
        load_credentials_from_env: false,
        ..Default::default()
    }
}

struct Target {
    label: String,
    url: String,
    query: String,
    _guard: Option<tempfile::TempDir>,
}

fn active_targets() -> Vec<Target> {
    let mut targets = Vec::new();

    #[cfg(feature = "sqlite")]
    {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("hints.db");
        std::fs::File::create(&db_path).unwrap();
        targets.push(Target {
            label: "sqlite".to_string(),
            url: db_path.display().to_string(),
            query: query_for(Dialect::Sqlite),
            _guard: Some(dir),
        });
    }

    #[cfg(feature = "postgres")]
    if let Ok(url) = std::env::var("POSTGRES_TEST_URL") {
        targets.push(Target {
            label: "postgres".to_string(),
            url,
            query: query_for(Dialect::Postgres),
            _guard: None,
        });
    } else {
        eprintln!("POSTGRES_TEST_URL not set; skipping postgres semantic hint checks");
    }

    #[cfg(feature = "mysql")]
    if let Ok(url) = std::env::var("MYSQL_TEST_URL") {
        targets.push(Target {
            label: "mysql".to_string(),
            url,
            query: query_for(Dialect::MySql),
            _guard: None,
        });
    } else {
        eprintln!("MYSQL_TEST_URL not set; skipping mysql semantic hint checks");
    }

    targets
}

fn doc(report: &ProfileReport) -> Value {
    serde_json::to_value(report).unwrap()
}

fn summary(report: &ProfileReport) -> Value {
    serde_json::from_str(&report.summary_json().unwrap()).unwrap()
}

fn compare_route_against_csv(
    wrong: &mut Vec<String>,
    route: &str,
    csv: &ProfileReport,
    db: &ProfileReport,
) {
    let csv_doc = doc(csv);
    let db_doc = doc(db);
    let csv_sum = summary(csv);
    let db_sum = summary(db);

    let mut check_val = |hint: &str, field: &str, got: &Value, want: &Value| {
        if got != want {
            wrong.push(format!(
                "({route}, {hint}, {field}): got {got} != want {want}"
            ));
        }
    };

    // 1. Timeliness (temporal_columns + temporal_pairs)
    let csv_t_doc = &csv_doc["quality"]["metrics"]["timeliness"];
    let db_t_doc = &db_doc["quality"]["metrics"]["timeliness"];
    for field in [
        "stale_data_ratio",
        "invalid_date_values",
        "future_dates_count",
        "date_values_checked",
        "temporal_pairs_checked",
        "temporal_violations",
        "clock",
        "contributions",
    ] {
        check_val(
            "temporal",
            &format!("doc.timeliness.{field}"),
            &db_t_doc[field],
            &csv_t_doc[field],
        );
    }
    let csv_t_sum = &csv_sum["quality"]["timeliness"];
    let db_t_sum = &db_sum["quality"]["timeliness"];
    for field in [
        "stale_data_ratio",
        "invalid_date_values",
        "future_dates_count",
        "date_values_checked",
        "temporal_pairs_checked",
        "temporal_violations",
        "clock",
    ] {
        check_val(
            "temporal",
            &format!("summary.timeliness.{field}"),
            &db_t_sum[field],
            &csv_t_sum[field],
        );
    }
    check_val(
        "temporal",
        "summary.dimension_scores.timeliness",
        &db_sum["quality"]["dimension_scores"]["timeliness"],
        &csv_sum["quality"]["dimension_scores"]["timeliness"],
    );

    // 2. Positive columns (accuracy)
    let csv_a_doc = &csv_doc["quality"]["metrics"]["accuracy"];
    let db_a_doc = &db_doc["quality"]["metrics"]["accuracy"];
    for field in [
        "negative_values_in_positive",
        "rule_values_checked",
        "outlier_ratio",
        "contributions",
    ] {
        check_val(
            "positive",
            &format!("doc.accuracy.{field}"),
            &db_a_doc[field],
            &csv_a_doc[field],
        );
    }
    check_val(
        "positive",
        "summary.dimension_scores.accuracy",
        &db_sum["quality"]["dimension_scores"]["accuracy"],
        &csv_sum["quality"]["dimension_scores"]["accuracy"],
    );

    // 3. Identifier columns (typing, text stats, uniqueness key)
    let db_order = db
        .column_profiles
        .iter()
        .find(|c| c.name == "order_id")
        .expect("order_id column");
    check_val(
        "identifier",
        "order_id.data_type",
        &serde_json::to_value(&db_order.data_type).unwrap(),
        &serde_json::to_value(DataType::Identifier).unwrap(),
    );
    check_val(
        "identifier",
        "order_id.stats_is_text",
        &Value::Bool(matches!(db_order.stats, ColumnStats::Text(_))),
        &Value::Bool(true),
    );
    let csv_u_doc = &csv_doc["quality"]["metrics"]["uniqueness"];
    let db_u_doc = &db_doc["quality"]["metrics"]["uniqueness"];
    for field in ["key_column", "key_uniqueness", "contributions"] {
        check_val(
            "identifier",
            &format!("doc.uniqueness.{field}"),
            &db_u_doc[field],
            &csv_u_doc[field],
        );
    }
    check_val(
        "identifier",
        "summary.dimension_scores.uniqueness",
        &db_sum["quality"]["dimension_scores"]["uniqueness"],
        &csv_sum["quality"]["dimension_scores"]["uniqueness"],
    );

    // 4. Recorded hints and settings in both dialects
    check_val(
        "recorded",
        "doc.semantic_hint_bindings",
        &db_doc["semantic_hint_bindings"],
        &csv_doc["semantic_hint_bindings"],
    );
    check_val(
        "recorded",
        "summary.semantic_hint_bindings",
        &db_sum["semantic_hint_bindings"],
        &csv_sum["semantic_hint_bindings"],
    );
    check_val(
        "recorded",
        "doc.analysis_settings.temporal_pairs",
        &db_doc["analysis_settings"]["temporal_pairs"],
        &csv_doc["analysis_settings"]["temporal_pairs"],
    );
    check_val(
        "recorded",
        "summary.analysis_settings.temporal_pairs",
        &db_sum["analysis_settings"]["temporal_pairs"],
        &csv_sum["analysis_settings"]["temporal_pairs"],
    );

    // 5. ReportDelta in both dialects: DB matches CSV on semantic_hints and temporal_pairs
    let native_delta = ReportDelta::between(csv, db);
    if native_delta.configuration.semantic_hints.same != Some(true) {
        wrong.push(format!(
            "({route}, recorded, delta.native.semantic_hints.same): {:?}",
            native_delta.configuration.semantic_hints
        ));
    }
    if native_delta.configuration.temporal_pairs.same != Some(true) {
        wrong.push(format!(
            "({route}, recorded, delta.native.temporal_pairs.same): {:?}",
            native_delta.configuration.temporal_pairs
        ));
    }
    let flat_csv = ReportSide::from_summary_json(&csv.summary_json().unwrap()).unwrap();
    let flat_db = ReportSide::from_summary_json(&db.summary_json().unwrap()).unwrap();
    let flat_delta = ReportDelta::between_sides(&flat_csv, &flat_db);
    if flat_delta.configuration.semantic_hints.same != Some(true) {
        wrong.push(format!(
            "({route}, recorded, delta.flat.semantic_hints.same): {:?}",
            flat_delta.configuration.semantic_hints
        ));
    }
    if flat_delta.configuration.temporal_pairs.same != Some(true) {
        wrong.push(format!(
            "({route}, recorded, delta.flat.temporal_pairs.same): {:?}",
            flat_delta.configuration.temporal_pairs
        ));
    }
}

#[test]
fn database_queries_match_csv_for_all_four_semantic_hints() {
    let csv_file = csv_fixture();
    let csv = configure_all_hints(Profiler::new())
        .analyze_file(csv_file.path())
        .expect("csv baseline");

    // Guard the fixture itself: every hint must produce a non-vacuous signal.
    let csv_quality = csv.quality.as_ref().expect("quality");
    let csv_t = csv_quality.metrics.timeliness.as_ref().expect("timeliness");
    assert!(
        csv_t.stale_data_ratio > 0.0,
        "fixture must produce stale dates"
    );
    assert_eq!(
        csv_t.invalid_date_values, 2,
        "fixture must produce two invalid dates"
    );
    assert_eq!(
        csv_t.future_dates_count, 2,
        "fixture must produce two future dates"
    );
    assert_eq!(csv_t.temporal_pairs_checked, 5);
    assert_eq!(csv_t.temporal_violations, 2);
    let csv_a = csv_quality.metrics.accuracy.as_ref().expect("accuracy");
    assert_eq!(csv_a.negative_values_in_positive, 2);
    assert_eq!(csv_a.rule_values_checked, 5);
    assert_eq!(csv_a.outlier_ratio, 0.0);
    let csv_u = csv_quality.metrics.uniqueness.as_ref().expect("uniqueness");
    assert_eq!(csv_u.key_column.as_deref(), Some("order_id"));
    assert_eq!(csv_u.key_uniqueness, Some(80.0));

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let targets = active_targets();
    if targets.is_empty() {
        eprintln!("no database target configured; skipping");
        return;
    }

    let mut wrong = Vec::new();
    for target in &targets {
        // 1. Profiler::analyze_query
        let query_report = rt
            .block_on(
                configure_all_hints(Profiler::new())
                    .database(db_config(&target.url))
                    .analyze_query(&target.query),
            )
            .unwrap_or_else(|e| panic!("[{} analyze_query] {e}", target.label));
        compare_route_against_csv(
            &mut wrong,
            &format!("{}::analyze_query", target.label),
            &csv,
            &query_report,
        );

        // 2. Direct dataprof::analyze_database_with_options
        let options = AnalysisOptions::default()
            .with_reference_date(Some(fixed_date()))
            .with_semantic_hints(all_hints());
        let direct_report = rt
            .block_on(dataprof::analyze_database_with_options(
                db_config(&target.url),
                &target.query,
                &options,
            ))
            .unwrap_or_else(|e| panic!("[{} analyze_database_with_options] {e}", target.label));
        compare_route_against_csv(
            &mut wrong,
            &format!("{}::analyze_database_with_options", target.label),
            &csv,
            &direct_report,
        );

        // 3. Profiler::analyze_source_async(DataSource::Query)
        let source_report = rt
            .block_on(
                configure_all_hints(Profiler::new())
                    .database(db_config(&target.url))
                    .analyze_source_async(&DataSource::Query {
                        engine: QueryEngine::Sqlite,
                        statement: target.query.clone(),
                        database: None,
                        execution_id: None,
                    }),
            )
            .unwrap_or_else(|e| panic!("[{} analyze_source_async] {e}", target.label));
        compare_route_against_csv(
            &mut wrong,
            &format!("{}::analyze_source_async", target.label),
            &csv,
            &source_report,
        );

        // 4. Gate sees setting_changed when comparing unhinted vs hinted DB report.
        let unhinted = rt
            .block_on(
                Profiler::new()
                    .reference_date(fixed_date())
                    .database(db_config(&target.url))
                    .analyze_query(&target.query),
            )
            .unwrap_or_else(|e| panic!("[{} unhinted] {e}", target.label));
        let delta = ReportDelta::between(&unhinted, &query_report);
        if delta.configuration.semantic_hints.same != Some(false) {
            wrong.push(format!(
                "({}::gate, recorded, delta.semantic_hints.same): expected Some(false), got {:?}",
                target.label, delta.configuration.semantic_hints.same
            ));
        }
        if delta.configuration.temporal_pairs.same != Some(false) {
            wrong.push(format!(
                "({}::gate, recorded, delta.temporal_pairs.same): expected Some(false), got {:?}",
                target.label, delta.configuration.temporal_pairs.same
            ));
        }
        let gate_result = QualityPolicy::new()
            .max_dimension_score_drop(QualityDimension::Timeliness, 5.0)
            .max_dimension_score_drop(QualityDimension::Accuracy, 5.0)
            .evaluate_against(&query_report, &ReportSide::from_report(&unhinted))
            .unwrap();
        let gate_json = serde_json::to_value(&gate_result).unwrap();
        let has_setting_changed = gate_json["checks"].as_array().is_some_and(|checks| {
            checks.iter().any(|check| {
                check["status"] == "not_evaluated" && check["reason"] == "setting_changed"
            })
        });
        if !has_setting_changed {
            wrong.push(format!(
                "({}::gate, recorded, checks): expected setting_changed, got {}",
                target.label, gate_json["checks"]
            ));
        }
    }

    assert!(wrong.is_empty(), "mismatches:\n{}", wrong.join("\n"));
}

#[test]
fn database_semantic_hint_validation_matches_files() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let targets = active_targets();
    if targets.is_empty() {
        eprintln!("no database target configured; skipping");
        return;
    }

    let mut wrong = Vec::new();
    for target in &targets {
        let base = || Profiler::new().database(db_config(&target.url));
        let run = |profiler: Profiler, query: &str| rt.block_on(profiler.analyze_query(query));

        let expect_invalid = |wrong: &mut Vec<String>,
                              hint: &str,
                              case: &str,
                              result: Result<ProfileReport, DataProfilerError>,
                              needles: &[&str]| match result {
            Err(DataProfilerError::InvalidSemanticHint {
                message,
                suggestion,
            }) => {
                let text = format!("{message}\n{suggestion}");
                for needle in needles {
                    if !text.contains(needle) {
                        wrong.push(format!(
                            "({}, {hint}, {case}): error missing {needle:?}: {text}",
                            target.label
                        ));
                    }
                }
            }
            Err(other) => wrong.push(format!(
                "({}, {hint}, {case}): expected InvalidSemanticHint, got {other}",
                target.label
            )),
            Ok(_) => wrong.push(format!(
                "({}, {hint}, {case}): expected InvalidSemanticHint, succeeded",
                target.label
            )),
        };

        // Unknown column names for all four hints
        expect_invalid(
            &mut wrong,
            "positive_columns",
            "unknown",
            run(
                base().positive_columns(vec!["missing".into()]),
                &target.query,
            ),
            &["'missing'", "positive_columns"],
        );
        expect_invalid(
            &mut wrong,
            "identifier_columns",
            "unknown",
            run(
                base().identifier_columns(vec!["missing".into()]),
                &target.query,
            ),
            &["'missing'", "identifier_columns"],
        );
        expect_invalid(
            &mut wrong,
            "temporal_columns",
            "unknown",
            run(
                base().temporal_columns(vec!["missing".into()]),
                &target.query,
            ),
            &["'missing'", "temporal_columns"],
        );
        expect_invalid(
            &mut wrong,
            "temporal_pairs",
            "unknown",
            run(
                base().temporal_pairs(vec![("phase_a".into(), "missing".into())]),
                &target.query,
            ),
            &["'missing'", "temporal_pairs"],
        );

        // Proven-inert hints on non-matching column (`note`)
        expect_invalid(
            &mut wrong,
            "positive_columns",
            "inert",
            run(base().positive_columns(vec!["note".into()]), &target.query),
            &["'note'", "positive_columns", "0 of 5"],
        );
        expect_invalid(
            &mut wrong,
            "temporal_columns",
            "inert",
            run(base().temporal_columns(vec!["note".into()]), &target.query),
            &["'note'", "temporal_columns", "0 of 5"],
        );
        expect_invalid(
            &mut wrong,
            "temporal_pairs",
            "inert",
            run(
                base().temporal_pairs(vec![("note".into(), "phase_b".into())]),
                &target.query,
            ),
            &["'note'", "temporal_pairs", "0 of 5"],
        );

        // Self-pair and reversed pair
        expect_invalid(
            &mut wrong,
            "temporal_pairs",
            "self_pair",
            run(
                base().temporal_pairs(vec![("phase_a".into(), "phase_a".into())]),
                &target.query,
            ),
            &["temporal_pairs", "phase_a"],
        );
        expect_invalid(
            &mut wrong,
            "temporal_pairs",
            "reversed_pair",
            run(
                base().temporal_pairs(vec![
                    ("phase_a".into(), "phase_b".into()),
                    ("phase_b".into(), "phase_a".into()),
                ]),
                &target.query,
            ),
            &["temporal_pairs", "phase_a", "phase_b"],
        );

        // Hint naming a column excluded by `columns` projection
        expect_invalid(
            &mut wrong,
            "positive_columns",
            "projected_out",
            run(
                base()
                    .columns(vec!["order_id".into()])
                    .positive_columns(vec!["pressure".into()]),
                &target.query,
            ),
            &["'pressure'", "positive_columns"],
        );

        // Value-driven hints rejected under analyze_query_no_quality
        expect_invalid(
            &mut wrong,
            "temporal_columns",
            "no_quality",
            rt.block_on(
                base()
                    .temporal_columns(vec!["updated_at".into()])
                    .analyze_query_no_quality(&target.query),
            ),
            &["Quality metric pack"],
        );

        // Identifier hint works without quality (`analyze_query_no_quality` and `MetricPack::Schema`)
        for (mode, res) in [
            (
                "analyze_query_no_quality",
                rt.block_on(
                    base()
                        .identifier_columns(vec!["order_id".into()])
                        .analyze_query_no_quality(&target.query),
                ),
            ),
            (
                "schema_only",
                run(
                    base()
                        .metric_packs(vec![MetricPack::Schema])
                        .identifier_columns(vec!["order_id".into()]),
                    &target.query,
                ),
            ),
        ] {
            match res {
                Ok(report) => {
                    let order_id = report
                        .column_profiles
                        .iter()
                        .find(|c| c.name == "order_id")
                        .unwrap();
                    if order_id.data_type != DataType::Identifier {
                        wrong.push(format!(
                            "({}, identifier_columns, {mode}): expected Identifier, got {:?}",
                            target.label, order_id.data_type
                        ));
                    }
                    if report.quality.is_some() {
                        wrong.push(format!(
                            "({}, identifier_columns, {mode}): expected quality None",
                            target.label
                        ));
                    }
                }
                Err(error) => wrong.push(format!(
                    "({}, identifier_columns, {mode}): unexpected error: {error}",
                    target.label
                )),
            }
        }

        // Zero-row query with valid hints succeeds (not inert when 0 values checked)
        let zero_query = format!("SELECT * FROM ({}) AS q WHERE 1 = 0", target.query);
        match run(configure_all_hints(base()), &zero_query) {
            Ok(report) => {
                if report.execution.rows_processed != 0 {
                    wrong.push(format!(
                        "({}, all_hints, zero_rows): expected 0 rows, got {}",
                        target.label, report.execution.rows_processed
                    ));
                }
                if report.semantic_hint_bindings.len() != 6 {
                    wrong.push(format!(
                        "({}, all_hints, zero_rows): expected 6 bindings, got {:?}",
                        target.label, report.semantic_hint_bindings
                    ));
                }
            }
            Err(error) => wrong.push(format!(
                "({}, all_hints, zero_rows): unexpected error: {error}",
                target.label
            )),
        }
    }

    assert!(
        wrong.is_empty(),
        "validation mismatches:\n{}",
        wrong.join("\n")
    );
}
