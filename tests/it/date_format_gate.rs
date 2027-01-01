//! Date format checks against saved reports (#1544).
use dataprof::{
    CheckStatus, PolicyScope, ProfileReport, Profiler, QualityPolicy, ReportSide, StopCondition,
};
use std::io::Write;
fn file(suffix: &str, contents: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file
}

fn csv(values: &[&str]) -> ProfileReport {
    let rows: String = values
        .iter()
        .enumerate()
        .map(|(i, value)| format!("{i},{value}\n"))
        .collect();
    Profiler::new()
        .analyze_file(file(".csv", &format!("i,v\n{rows}")).path())
        .unwrap()
}

/// The live report, its canonical document read back, and its flat summary.
fn baselines(report: &ProfileReport) -> Vec<(&'static str, ReportSide)> {
    let document: ProfileReport =
        serde_json::from_str(&serde_json::to_string(report).unwrap()).unwrap();
    vec![
        ("live", ReportSide::from_report(report)),
        ("document", ReportSide::from_report(&document)),
        (
            "summary",
            ReportSide::from_summary_json(&report.summary_json().unwrap()).unwrap(),
        ),
    ]
}

fn status(current: &ProfileReport, base: &ReportSide, scope: PolicyScope) -> String {
    let result = QualityPolicy::new()
        .scope(scope)
        .forbid_date_format_changes(["v"])
        .evaluate_against(current, base)
        .unwrap();
    match &result.checks[0].status {
        CheckStatus::Passed => "passed".into(),
        CheckStatus::Failed => "failed".into(),
        CheckStatus::NotEvaluated(reason) => serde_json::to_value(reason).unwrap()["reason"]
            .as_str()
            .unwrap()
            .into(),
        other => format!("{other:?}"),
    }
}

#[test]
fn formats_and_slash_orders() {
    let iso = "2026-01-16";
    let m = "1/16/2026";
    let d = "16/1/2026";
    let n = "01/02/2026";
    let mut wrong = vec![];
    for (old, new, want) in [
        (vec![iso], vec![m], "failed"),
        (vec![iso], vec![d], "failed"),
        (vec![iso], vec![n], "failed"),
        (vec![iso], vec![iso, iso, m], "failed"),
        (vec![m], vec![n, d], "failed"),
        (vec![m], vec![n], "passed"),
        (vec![n], vec![m], "passed"),
        (vec![n], vec![d], "passed"),
        (vec![n], vec![m, d], "failed"),
        (vec![iso, m, m], vec![iso, iso, m], "passed"),
        (vec![iso, m], vec![m], "passed"),
        (vec![iso], vec!["2026-01-16 10:30"], "failed"),
        (vec![iso], vec![""], "not_assessed"),
        (vec![iso], vec!["word"], "not_assessed"),
        (vec!["word"], vec![iso], "not_in_baseline"),
    ] {
        let current = csv(&new);
        for (form, base) in baselines(&csv(&old)) {
            let got = status(&current, &base, PolicyScope::FullSource);
            if got != want {
                wrong.push(format!(
                    "{form} {old:?} -> {new:?} expected {want}, got {got}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

#[test]
fn incomplete_evidence() {
    let iso = csv(&["2026-01-16"]);
    let slash = csv(&["1/16/2026"]);
    let source = file(".csv", &format!("v\n{}", "2026-01-16\n".repeat(200)));
    let part = Profiler::new()
        .stop_when(StopCondition::MaxRows(50))
        .analyze_file(source.path())
        .unwrap();
    let older: ProfileReport =
        serde_json::from_str(include_str!("../fixtures/date-formats-0.16.0.json")).unwrap();
    let mut changed = iso.clone();
    changed.metric_semantics.as_mut().unwrap().date_forms = None;
    let mut native = iso.clone();
    native.column_profiles[1].has_native_dates = true;
    let mut wrong = vec![];
    for (label, base, current, want) in [
        ("legacy", &older, &iso, "not_in_baseline"),
        ("grammar", &changed, &iso, "definition_not_comparable"),
        ("native", &native, &iso, "not_assessed"),
        ("partial baseline", &part, &slash, "evidence_incomplete"),
        ("partial pass", &iso, &part, "evidence_incomplete"),
        ("partial failure", &slash, &part, "failed"),
    ] {
        for (form, side) in baselines(base) {
            let got = status(current, &side, PolicyScope::FullSource);
            if got != want {
                wrong.push(format!("{label} {form} expected {want}, got {got}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
    assert_eq!(
        status(
            &slash,
            &ReportSide::from_report(&part),
            PolicyScope::Observed
        ),
        "failed"
    );
}

/// The first batch fixes a text column, so the typed dates of the next are cast.
#[cfg(feature = "arrow")]
#[test]
fn typed_dates_after_a_text_batch_stay_marked() {
    use arrow::array::{ArrayRef, Date32Array, DictionaryArray, Int32Array, StringArray};
    use arrow::record_batch::RecordBatch;
    use dataprof::AnalysisOptions;
    use std::sync::Arc;

    let batch = |dates: ArrayRef| {
        let keys: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        RecordBatch::try_from_iter_with_nullable([("key", keys, true), ("date", dates, true)])
            .unwrap()
    };
    let text = || Arc::new(StringArray::from(vec!["2026-01-16", "2026-01-17"])) as ArrayRef;
    let typed = || Date32Array::from(vec![Some(20_470), Some(20_471)]);
    let dictionary = DictionaryArray::new(Int32Array::from(vec![0, 1]), Arc::new(typed()));
    let mut wrong = Vec::new();
    for (name, second, native) in [
        ("text", text(), false),
        ("date32", Arc::new(typed()) as ArrayRef, true),
        ("dictionary", Arc::new(dictionary) as ArrayRef, true),
    ] {
        let options = AnalysisOptions::default().with_group_by(Some("key".into()));
        let mut analyzer =
            dataprof_parquet::RecordBatchAnalyzer::new().with_analysis_options(&options);
        analyzer.process_batch(&batch(text())).unwrap();
        analyzer.process_batch(&batch(second)).unwrap();
        let source = dataprof::DataSource::File {
            path: "dates".into(),
            format: dataprof::FileFormat::Parquet,
            size_bytes: 0,
            modified_at: None,
            parquet_metadata: None,
            csv_metadata: None,
        };
        let execution = dataprof::ExecutionMetadata::new(4, 2, 0);
        let report = analyzer
            .finish(true)
            .unwrap()
            .1
            .report(source, execution, &options, None);
        let Some(dataprof::ProfileGroups::Complete { items, .. }) = &report.groups else {
            panic!("expected every group");
        };
        for (scope, column, dates) in std::iter::once(("table", &report.column_profiles[1], 4))
            .chain(items.iter().map(|g| ("group", &g.column_profiles[1], 2)))
        {
            let counted = column.date_formats.as_ref().unwrap().get("YYYY-MM-DD");
            if column.has_native_dates != native || counted != Some(&dates) {
                wrong.push((name, scope, counted.copied(), column.has_native_dates));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

/// A temporal column the first batch did not have is refused, as any other is.
#[cfg(feature = "arrow")]
#[test]
fn an_unknown_typed_date_column_is_refused() {
    use arrow::array::{ArrayRef, Date32Array, Int64Array};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    let id = || Arc::new(Int64Array::from(vec![1])) as ArrayRef;
    let date = Arc::new(Date32Array::from(vec![20_470])) as ArrayRef;
    let mut analyzer = dataprof_parquet::RecordBatchAnalyzer::new();
    analyzer
        .process_batch(&RecordBatch::try_from_iter([("id", id())]).unwrap())
        .unwrap();
    let error = analyzer
        .process_batch(&RecordBatch::try_from_iter([("id", id()), ("date", date)]).unwrap())
        .unwrap_err();
    assert!(
        error.to_string().contains("was not in the first batch"),
        "{error}"
    );
}
