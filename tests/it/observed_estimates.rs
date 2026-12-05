//! Estimated counts leave gates unevaluated under both scopes (#1381).

use std::collections::BTreeMap;
use std::fs;

use dataprof::{
    CheckStatus, DataProfilerError, EngineType, Evidence, FindingCode, MetricValue, NotEvaluated,
    NotEvaluatedReason, PolicyScope, ProfileReport, Profiler, QualityPolicy, ReportSide, Verdict,
};

const SCOPES: [PolicyScope; 2] = [PolicyScope::FullSource, PolicyScope::Observed];
const DISTINCT: usize = 128;
const DUPLICATES: usize = 32;
const ROWS: usize = DISTINCT + DUPLICATES;
const LOW_LIMIT: usize = 2;

fn ids() -> impl Iterator<Item = usize> {
    (0..DISTINCT).chain(0..DUPLICATES)
}

fn csv() -> String {
    let rows: String = ids().map(|id| format!("{id},row-{id}\n")).collect();
    format!("id,label\n{rows}")
}

fn profiler(limit: usize) -> Profiler {
    Profiler::new().duplicate_rows_exact_limit(limit)
}

#[cfg(feature = "parquet")]
fn write_parquet(path: &std::path::Path) {
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(ids().map(|id| id as i64))) as _,
        ),
        (
            "label",
            Arc::new(StringArray::from_iter_values(
                ids().map(|id| format!("row-{id}")),
            )) as _,
        ),
    ])
    .unwrap();
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn reports(limit: usize) -> Vec<(&'static str, Result<ProfileReport, DataProfilerError>)> {
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("rows.csv");
    let csv = csv();
    fs::write(&csv_path, &csv).unwrap();
    let records: Vec<_> = ids()
        .map(|id| format!(r#"{{"id":{id},"label":"row-{id}"}}"#))
        .collect();
    let json = format!("[{}]", records.join(","));
    let jsonl = records.join("\n");
    let json_path = dir.path().join("rows.json");
    let jsonl_path = dir.path().join("rows.jsonl");
    fs::write(&json_path, &json).unwrap();
    fs::write(&jsonl_path, &jsonl).unwrap();
    let mut reports = Vec::new();
    reports.extend([
        ("CSV auto", profiler(limit).analyze_file(&csv_path)),
        (
            "CSV incremental",
            profiler(limit)
                .engine(EngineType::Incremental)
                .analyze_file(&csv_path),
        ),
        ("JSON", profiler(limit).analyze_file(&json_path)),
        ("JSONL", profiler(limit).analyze_file(&jsonl_path)),
    ]);
    #[cfg(feature = "arrow")]
    reports.push((
        "CSV columnar",
        profiler(limit)
            .engine(EngineType::Columnar)
            .analyze_file(&csv_path),
    ));
    #[cfg(feature = "parquet")]
    {
        let path = dir.path().join("rows.parquet");
        write_parquet(&path);
        reports.push(("Parquet", profiler(limit).analyze_file(&path)));
        #[cfg(feature = "parquet-async")]
        {
            let runtime = runtime();
            reports.push((
                "async Parquet file",
                runtime.block_on(profiler(limit).profile_file(&path)),
            ));
            let url = super::remote_parquet_versions::serve_parquet(fs::read(&path).unwrap());
            reports.push((
                "async HTTP Parquet",
                runtime.block_on(profiler(limit).profile_url(&url)),
            ));
        }
    }
    #[cfg(feature = "async-streaming")]
    {
        use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};

        let runtime = runtime();
        reports.push((
            "async CSV file",
            runtime.block_on(profiler(limit).profile_file(&csv_path)),
        ));
        for (route, format, contents) in [
            ("async CSV reader", FileFormat::Csv, csv),
            ("async JSON reader", FileFormat::Json, json),
            ("async JSONL reader", FileFormat::Jsonl, jsonl),
        ] {
            let source = BytesSource::new(
                bytes::Bytes::from(contents),
                AsyncSourceInfo::new(route, format),
            );
            reports.push((
                route,
                runtime.block_on(profiler(limit).profile_stream(source)),
            ));
        }
    }
    #[cfg(feature = "sqlite")]
    {
        let db = dir.path().join("rows.sqlite");
        fs::File::create(&db).unwrap();
        let query = format!(
            "WITH RECURSIVE seq(id) AS (SELECT 0 UNION ALL SELECT id+1 FROM seq WHERE id+1<{DISTINCT}) \
             SELECT id, 'row-' || id AS label FROM seq UNION ALL \
             SELECT id, 'row-' || id AS label FROM seq WHERE id<{DUPLICATES}"
        );
        let database = profiler(limit).database(dataprof::DatabaseConfig {
            connection_string: db.display().to_string(),
            load_credentials_from_env: false,
            ..Default::default()
        });
        reports.push(("SQLite", runtime().block_on(database.analyze_query(&query))));
    }
    reports
}

#[cfg(any(feature = "async-streaming", feature = "sqlite"))]
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn duplicate_ceiling_requires_exact_counts() {
    let mut wrong = Vec::new();
    for (limit, approximate) in [(LOW_LIMIT, true), (ROWS, false)] {
        for (route, report) in reports(limit) {
            let report = match report {
                Ok(report) => report,
                Err(error) => {
                    wrong.push(format!("{route}, limit {limit}: {error}"));
                    continue;
                }
            };
            let Some(metrics) = report
                .quality
                .as_ref()
                .and_then(|q| q.metrics.uniqueness.as_ref())
            else {
                wrong.push(format!(
                    "{route}, limit {limit}: missing uniqueness metrics"
                ));
                continue;
            };
            if metrics.rows_checked != ROWS
                || metrics.duplicate_rows_approximate != approximate
                || (approximate && !(1..ROWS).contains(&metrics.duplicate_rows))
                || (!approximate && metrics.duplicate_rows != DUPLICATES)
            {
                wrong.push(format!(
                    "{route}, limit {limit}: unexpected metrics {metrics:?}"
                ));
            }
            for scope in SCOPES {
                for (ceiling, exact_verdict, exact_status) in [
                    (0, Verdict::Fail, CheckStatus::Failed),
                    (ROWS, Verdict::Pass, CheckStatus::Passed),
                ] {
                    let result = QualityPolicy::new()
                        .scope(scope)
                        .max_duplicate_rows(ceiling)
                        .evaluate(&report)
                        .unwrap();
                    let (verdict, status) = if approximate {
                        (
                            Verdict::Inconclusive,
                            CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount),
                        )
                    } else {
                        (exact_verdict, exact_status)
                    };
                    let check = &result.checks[0];
                    if result.verdict != verdict
                        || check.status != status
                        || check.observed != Some(MetricValue::Count(metrics.duplicate_rows))
                        || check.evidence != Evidence::Complete
                    {
                        wrong.push(format!(
                            "{route}, limit {limit}, {scope}, ceiling {ceiling}: {:?}, {check:?}",
                            result.verdict
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn duplicate_estimate_message_names_the_rows_checked_and_cli_flag() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rows.csv");
    fs::write(&path, csv()).unwrap();
    let report = profiler(LOW_LIMIT).analyze_file(path).unwrap();
    let api_hint = format!("duplicate_rows_exact_limit set to at least {ROWS}");
    let cli_hint = format!("--duplicate-rows-exact-limit {ROWS}");
    let mut wrong = Vec::new();
    for scope in SCOPES {
        for ceiling in [0, ROWS] {
            let result = QualityPolicy::new()
                .scope(scope)
                .max_duplicate_rows(ceiling)
                .evaluate(&report)
                .unwrap();
            let message = &result.checks[0].message;
            if !message.contains(&api_hint) || !message.contains(&cli_hint) {
                wrong.push(format!("{scope}, ceiling {ceiling}: {message}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn constant_column_finding_requires_an_exact_count() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rows.csv");
    fs::write(&path, csv()).unwrap();
    let mut estimated = Profiler::new()
        .unique_count_exact_limits(BTreeMap::from([("id".into(), LOW_LIMIT)]))
        .analyze_file(&path)
        .unwrap();
    let exact = Profiler::new().analyze_file(path).unwrap();
    let mut wrong = Vec::new();
    for scope in SCOPES {
        let policy = QualityPolicy::new()
            .scope(scope)
            .forbid_findings([FindingCode::ConstantColumn]);
        let result = policy.evaluate(&exact).unwrap();
        if result.verdict != Verdict::Pass {
            wrong.push(format!("{scope}, exact: {result:?}"));
        }
        let result = policy.evaluate(&estimated).unwrap();
        let check = &result.checks[0];
        let skipped = matches!(
            check.not_evaluated(),
            Some(NotEvaluated::FindingNotEvaluated { rules, .. })
                if rules.len() == 1 && rules[0].reason == NotEvaluatedReason::Estimated
                    && rules[0].columns == ["id"]
        );
        if result.verdict != Verdict::Inconclusive || !skipped {
            wrong.push(format!("{scope}, estimated: {result:?}"));
        }
    }

    // A stored estimate of one cannot witness a constant column either.
    let id = estimated
        .column_profiles
        .iter_mut()
        .find(|c| c.name == "id")
        .unwrap();
    assert_eq!(id.unique_count_is_approximate, Some(true));
    id.unique_count = Some(1);
    for scope in SCOPES {
        let result = QualityPolicy::new()
            .scope(scope)
            .forbid_findings([FindingCode::ConstantColumn])
            .evaluate(&estimated)
            .unwrap();
        if result.verdict != Verdict::Inconclusive || !result.checks[0].findings.is_empty() {
            wrong.push(format!("{scope}, estimated one: {result:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn distinct_estimates_stay_unevaluated_and_a_witnessed_key_repeat_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rows.csv");
    fs::write(&path, csv()).unwrap();
    let estimated = Profiler::new()
        .unique_count_exact_limits(BTreeMap::from([("id".into(), LOW_LIMIT)]))
        .unique_keys(vec![vec!["id".into(), "label".into()]])
        .unique_keys_exact_limit(LOW_LIMIT)
        .analyze_file(&path)
        .unwrap();
    let exact = Profiler::new().analyze_file(path).unwrap();
    let mut wrong = Vec::new();
    for scope in SCOPES {
        let unique = QualityPolicy::new()
            .scope(scope)
            .unique_columns(["id"])
            .evaluate(&estimated)
            .unwrap();
        let expected = CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount);
        if unique.verdict != Verdict::Inconclusive || unique.checks[0].status != expected {
            wrong.push(format!("{scope}, unique column: {unique:?}"));
        }
        let drop = QualityPolicy::new()
            .scope(scope)
            .max_distinct_drop("id", 0.0);
        for (side, report, baseline) in [
            ("current", &estimated, &exact),
            ("baseline", &exact, &estimated),
        ] {
            let result = drop
                .evaluate_against(report, &ReportSide::from_report(baseline))
                .unwrap();
            if result.verdict != Verdict::Inconclusive || result.checks[0].status != expected {
                wrong.push(format!("{scope}, estimated {side}: {result:?}"));
            }
        }
        let key = QualityPolicy::new()
            .scope(scope)
            .unique_keys([["id", "label"]])
            .evaluate(&estimated)
            .unwrap();
        let check = &key.checks[0];
        let bounded_repeat = check
            .key
            .as_ref()
            .and_then(|key| key.repeats.as_ref())
            .is_some_and(|repeats| !repeats.is_exact && repeats.distinct_repeated_keys > 0);
        if key.verdict != Verdict::Fail || check.status != CheckStatus::Failed || !bounded_repeat {
            wrong.push(format!("{scope}, witnessed key: {key:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
