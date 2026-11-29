//! Step 5 of #788: `score_bounds` covers only dimensions that remain sampled,
//! exact dimensions carry no interval or `quality_sampled` evidence, provenance
//! lists record only assessed components (#1422), and a quality-only Parquet
//! run splits the error budget only across what it samples.
//!
//! `python/tests/test_shrunk_score_bounds.py` is the Python twin.

use std::io::Write;
use std::sync::Arc;

use chrono::NaiveDate;
use dataprof::{
    CheckCode, CheckStatus, EngineType, EvidenceGap, MetricConfidence, MetricPack, ProfileReport,
    Profiler, QualityDimension, QualityPolicy, ReportDelta, ReportSide, ValueFacts,
};
use serde_json::{Value, json};
use tempfile::NamedTempFile;

const ROWS: usize = 40_000;
const REFERENCE: &str = "2024-06-01";

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

fn provenance_snapshot(report: &ProfileReport) -> Value {
    let doc = serde_json::to_value(report).unwrap();
    let quality = report.quality.as_ref().expect("quality assessment");
    json!({
        "value_facts": report.metric_semantics.as_ref().and_then(|s| s.value_facts),
        "exact_dimensions": quality.exact_dimensions(),
        "sampled_dimensions": quality.sampled_dimensions(),
        "score_bounds": doc["quality"].get("score_bounds").cloned().unwrap_or(Value::Null),
    })
}

fn write_csv(headers: &[&str], cols: &[Vec<Option<String>>]) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    writeln!(file, "{}", headers.join(",")).unwrap();
    let rows = cols[0].len();
    for r in 0..rows {
        let cells: Vec<&str> = cols.iter().map(|c| c[r].as_deref().unwrap_or("")).collect();
        writeln!(file, "{}", cells.join(",")).unwrap();
    }
    file.flush().unwrap();
    file
}

fn write_jsonl(headers: &[&str], cols: &[Vec<Option<String>>]) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(".jsonl").unwrap();
    let rows = cols[0].len();
    for r in 0..rows {
        let mut obj = serde_json::Map::new();
        for (h, col) in headers.iter().zip(cols.iter()) {
            let value = match &col[r] {
                Some(v) => Value::String(v.clone()),
                None => Value::Null,
            };
            obj.insert((*h).to_string(), value);
        }
        writeln!(file, "{}", Value::Object(obj)).unwrap();
    }
    file.flush().unwrap();
    file
}

fn write_json(headers: &[&str], cols: &[Vec<Option<String>>]) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(".json").unwrap();
    let rows = cols[0].len();
    writeln!(file, "[").unwrap();
    for r in 0..rows {
        let mut obj = serde_json::Map::new();
        for (h, col) in headers.iter().zip(cols.iter()) {
            let value = match &col[r] {
                Some(v) => Value::String(v.clone()),
                None => Value::Null,
            };
            obj.insert((*h).to_string(), value);
        }
        let comma = if r + 1 < rows { "," } else { "" };
        writeln!(file, "{}{comma}", Value::Object(obj)).unwrap();
    }
    writeln!(file, "]").unwrap();
    file.flush().unwrap();
    file
}

#[cfg(feature = "parquet")]
fn build_record_batch(
    headers: &[&str],
    cols: &[Vec<Option<String>>],
) -> arrow::record_batch::RecordBatch {
    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    let fields: Vec<Field> = headers
        .iter()
        .map(|name| Field::new(*name, DataType::Utf8, true))
        .collect();
    let arrays: Vec<ArrayRef> = cols
        .iter()
        .map(|col| {
            let array: StringArray = col.iter().map(|v| v.as_deref()).collect();
            Arc::new(array) as ArrayRef
        })
        .collect();
    arrow::record_batch::RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

#[cfg(feature = "parquet")]
fn write_parquet(headers: &[&str], cols: &[Vec<Option<String>>]) -> NamedTempFile {
    let batch = build_record_batch(headers, cols);
    let file = NamedTempFile::with_suffix(".parquet").unwrap();
    let writer_file = std::fs::File::create(file.path()).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(writer_file, batch.schema(), None)
        .expect("parquet writer");
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    file
}

#[test]
fn no_interval_for_exact_40k_source_and_issue_1422_parity_across_every_route() {
    // 40,000 rows with no outlier work past the sample (only a sparse integer
    // column with 200 non-nulls <= 10,000) and no validity work (no semantic
    // pattern): plain strings, booleans, a positive-hinted text column, and
    // the sparse integer column. Timeliness, validity and precision assess
    // nothing and stay absent from `exact_dimensions` (#1422).
    let label_col: Vec<Option<String>> = (0..ROWS)
        .map(|i| Some(format!("label_{}", i % 50)))
        .collect();
    let flag_col: Vec<Option<String>> = (0..ROWS)
        .map(|i| Some(if i % 2 == 0 { "true" } else { "false" }.to_string()))
        .collect();
    let mixed_positive: Vec<Option<String>> = (0..ROWS)
        .map(|i| {
            if i >= 39_950 {
                Some("-5".to_string())
            } else if i >= 39_900 {
                Some("10".to_string())
            } else {
                Some("text".to_string())
            }
        })
        .collect();
    let sparse_int: Vec<Option<String>> = (0..ROWS)
        .map(|i| (i < 200).then(|| ((i % 40) + 10).to_string()))
        .collect();

    let headers = ["label", "flag", "mixed_positive", "sparse_int"];
    let cols = vec![label_col, flag_col, mixed_positive, sparse_int];

    let csv_file = write_csv(&headers, &cols);
    let jsonl_file = write_jsonl(&headers, &cols);
    let json_file = write_json(&headers, &cols);

    let make_profiler = || {
        Profiler::new()
            .reference_date(day(REFERENCE))
            .positive_columns(vec!["mixed_positive".to_string()])
    };

    let mut reports: Vec<(String, ProfileReport)> = Vec::new();
    for (name, engine) in [
        ("csv_auto", EngineType::Auto),
        ("csv_incremental", EngineType::Incremental),
        ("csv_columnar", EngineType::Columnar),
    ] {
        reports.push((
            name.to_string(),
            make_profiler()
                .engine(engine)
                .analyze_file(csv_file.path())
                .unwrap(),
        ));
    }
    reports.push((
        "jsonl".to_string(),
        make_profiler().analyze_file(jsonl_file.path()).unwrap(),
    ));
    reports.push((
        "json".to_string(),
        make_profiler().analyze_file(json_file.path()).unwrap(),
    ));

    #[cfg(feature = "parquet")]
    {
        let pq = write_parquet(&headers, &cols);
        reports.push((
            "parquet_file".to_string(),
            make_profiler().analyze_file(pq.path()).unwrap(),
        ));
        let pq_bytes = std::fs::read(pq.path()).unwrap();
        let pq_options = dataprof::AnalysisOptions::default()
            .with_reference_date(Some(day(REFERENCE)))
            .with_semantic_hints(dataprof::SemanticHints::new(
                vec!["mixed_positive".to_string()],
                vec![],
            ));
        reports.push((
            "parquet_bytes".to_string(),
            dataprof::analyze_parquet_bytes_with_options(
                pq_bytes.into(),
                "exact.parquet",
                &dataprof::ParquetConfig::default(),
                &pq_options,
            )
            .unwrap(),
        ));
    }

    let expected_exact = vec![
        "completeness".to_string(),
        "consistency".to_string(),
        "duplicate_rows".to_string(),
        "accuracy".to_string(),
    ];
    let reference = provenance_snapshot(&reports[0].1);

    for (label, report) in &reports {
        let quality = report.quality.as_ref().expect("quality");
        assert!(
            matches!(quality.confidence, MetricConfidence::Exact),
            "[{label}] expected Exact confidence, got {:?}",
            quality.confidence
        );
        assert_eq!(
            quality.sampled_dimensions().unwrap_or_default(),
            Vec::<String>::new(),
            "[{label}] sampled_dimensions"
        );
        assert_eq!(
            quality.exact_dimensions().unwrap_or_default(),
            expected_exact,
            "[{label}] exact_dimensions (#1422)"
        );
        assert!(
            quality.score_bounds().is_none(),
            "[{label}] expected no score_bounds"
        );
        assert_eq!(
            report.metric_semantics.as_ref().and_then(|s| s.value_facts),
            Some(ValueFacts::EveryValueSampledBounds),
            "[{label}] value_facts"
        );
        assert_eq!(
            provenance_snapshot(report),
            reference,
            "[{label}] provenance disagrees with {}",
            reports[0].0
        );

        // `compare()` carries no `quality_sampled` evidence on any dimension.
        let side = ReportSide::from_report(report);
        let delta = ReportDelta::between_sides(&side, &side);
        assert_eq!(
            delta.quality_score.evidence.a.gap(),
            None,
            "[{label}] overall evidence"
        );
        for dim in &delta.dimensions {
            assert_eq!(
                dim.score.evidence.a.gap(),
                None,
                "[{label}] {} evidence",
                dim.dimension
            );
        }

        // Gate decides on exact point scores with no bounds attached.
        let policy = QualityPolicy::new()
            .min_quality_score(40.0)
            .min_dimension_score(QualityDimension::Consistency, 50.0)
            .min_dimension_score(QualityDimension::Accuracy, 50.0);
        let gate = policy.evaluate(report).unwrap();
        for c in &gate.checks {
            assert_eq!(c.status, CheckStatus::Passed, "[{label}] {c:?}");
            assert!(c.bounds.is_none(), "[{label}] unexpected bounds on {c:?}");
        }
    }
}

#[test]
fn exact_dimensions_carry_no_interval_and_no_sampled_evidence_beside_sampled_ones() {
    // 40,000 rows with every dimension assessed: `accuracy` (outliers on
    // `amount`) and `validity` (Email pattern on `email`) stay sampled, while
    // `completeness`, `consistency`, `duplicate_rows`, `timeliness` and
    // `precision` are exact.
    let amount: Vec<Option<String>> = (0..ROWS)
        .map(|i| {
            if i % 100 == 0 {
                Some(format!("{}.50", 50_000 + i))
            } else {
                Some(format!("{}.{:02}", 10 + (i % 50), i % 100))
            }
        })
        .collect();
    let email: Vec<Option<String>> = (0..ROWS)
        .map(|i| {
            if i % 50 == 0 {
                Some("not-an-email".to_string())
            } else {
                Some(format!("user{i}@example.com"))
            }
        })
        .collect();
    let event_date: Vec<Option<String>> = (0..ROWS)
        .map(|i| Some(format!("2024-03-{:02}", 1 + (i % 28))))
        .collect();

    let headers = ["amount", "email", "event_date"];
    let cols = vec![amount, email, event_date];

    let csv_file = write_csv(&headers, &cols);
    let jsonl_file = write_jsonl(&headers, &cols);

    let mut reports: Vec<(String, ProfileReport)> = vec![
        (
            "csv_incremental".to_string(),
            Profiler::new()
                .engine(EngineType::Incremental)
                .reference_date(day(REFERENCE))
                .analyze_file(csv_file.path())
                .unwrap(),
        ),
        (
            "csv_columnar".to_string(),
            Profiler::new()
                .engine(EngineType::Columnar)
                .reference_date(day(REFERENCE))
                .analyze_file(csv_file.path())
                .unwrap(),
        ),
        (
            "jsonl".to_string(),
            Profiler::new()
                .reference_date(day(REFERENCE))
                .analyze_file(jsonl_file.path())
                .unwrap(),
        ),
    ];

    #[cfg(feature = "parquet")]
    {
        let pq = write_parquet(&headers, &cols);
        reports.push((
            "parquet".to_string(),
            Profiler::new()
                .reference_date(day(REFERENCE))
                .analyze_file(pq.path())
                .unwrap(),
        ));
    }

    let exact_dims = [
        QualityDimension::Completeness,
        QualityDimension::Consistency,
        QualityDimension::Uniqueness,
        QualityDimension::Timeliness,
        QualityDimension::Precision,
    ];
    let sampled_dims = [QualityDimension::Accuracy, QualityDimension::Validity];

    for (label, report) in &reports {
        let quality = report.quality.as_ref().expect("quality");
        assert_eq!(
            quality.sampled_dimensions().unwrap_or_default(),
            vec!["accuracy".to_string(), "validity".to_string()],
            "[{label}] sampled_dimensions must hold at most accuracy and validity"
        );
        assert_eq!(
            quality.exact_dimensions().unwrap_or_default(),
            vec![
                "completeness".to_string(),
                "consistency".to_string(),
                "duplicate_rows".to_string(),
                "timeliness".to_string(),
                "precision".to_string(),
            ],
            "[{label}] exact_dimensions"
        );

        let bounds = quality.score_bounds().expect("score_bounds present");
        assert!(bounds.overall_score.is_some(), "[{label}] overall_score");
        for dim in exact_dims {
            assert!(
                bounds.dimension_scores[&dim.to_string()].is_none(),
                "[{label}] exact dimension {dim} must have no interval"
            );
        }
        for dim in sampled_dims {
            assert!(
                bounds.dimension_scores[&dim.to_string()].is_some(),
                "[{label}] sampled dimension {dim} must have an interval"
            );
        }

        // `compare()` marks exact dimensions Complete (never `quality_sampled`).
        let side = ReportSide::from_report(report);
        let delta = ReportDelta::between_sides(&side, &side);
        assert_eq!(
            delta.quality_score.evidence.a.gap(),
            Some(EvidenceGap::QualitySampled),
            "[{label}] overall evidence"
        );
        for change in &delta.dimensions {
            let expected_gap = if sampled_dims.contains(&change.dimension) {
                Some(EvidenceGap::QualitySampled)
            } else {
                None
            };
            assert_eq!(
                change.score.evidence.a.gap(),
                expected_gap,
                "[{label}] {} compare evidence",
                change.dimension
            );
        }

        // Gate reads exact dimensions' point scores with no bounds.
        for dim in exact_dims {
            let score = quality.scores().dimension_scores[&dim.to_string()].unwrap();
            let gate = QualityPolicy::new()
                .min_dimension_score(dim, score.floor())
                .evaluate(report)
                .unwrap();
            let c = gate
                .checks
                .iter()
                .find(|c| c.code == CheckCode::MinDimensionScore)
                .unwrap();
            assert_eq!(c.status, CheckStatus::Passed, "[{label}] {dim}");
            assert!(
                c.bounds.is_none(),
                "[{label}] exact {dim} must not attach check.bounds"
            );
        }
    }
}

#[cfg(feature = "parquet")]
#[test]
fn quality_only_parquet_union_bound_split_matches_csv_and_omits_validity() {
    let amount: Vec<Option<String>> = (0..ROWS)
        .map(|i| {
            if i % 80 == 0 {
                Some(format!("{}", 10_000 + i))
            } else {
                Some(format!("{}", 10 + (i % 50)))
            }
        })
        .collect();
    let email: Vec<Option<String>> = (0..ROWS)
        .map(|i| {
            if i % 40 == 0 {
                Some("bad".to_string())
            } else {
                Some(format!("u{i}@example.com"))
            }
        })
        .collect();
    let note1: Vec<Option<String>> = (0..ROWS).map(|i| Some(format!("note_a_{i}"))).collect();
    let note2: Vec<Option<String>> = (0..ROWS).map(|i| Some(format!("note_b_{i}"))).collect();

    let headers = ["amount", "email", "note1", "note2"];
    let cols = vec![amount.clone(), email.clone(), note1, note2];
    let pq = write_parquet(&headers, &cols);
    let csv = write_csv(&headers, &cols);

    let pq_full = Profiler::new().analyze_file(pq.path()).unwrap();
    let pq_quality = Profiler::new()
        .metric_packs(vec![MetricPack::Quality])
        .analyze_file(pq.path())
        .unwrap();
    let csv_quality = Profiler::new()
        .metric_packs(vec![MetricPack::Quality])
        .analyze_file(csv.path())
        .unwrap();

    // Quality-only Parquet skips patterns, so validity is unassessed and
    // absent from sampled_dimensions and score_bounds.
    let pq_q = pq_quality.quality.as_ref().unwrap();
    assert!(
        pq_q.unlisted_components().is_empty(),
        "unassessed dimensions must not read as unlisted on a live Mixed report: {:?}",
        pq_q.unlisted_components()
    );
    assert_eq!(
        pq_q.sampled_dimensions().unwrap_or_default(),
        vec!["accuracy".to_string()]
    );
    let pq_q_bounds = pq_q.score_bounds().expect("accuracy bounded");
    assert!(pq_q_bounds.dimension_scores["validity"].is_none());
    let acc_quality_only = pq_q_bounds.dimension_scores["accuracy"].expect("accuracy interval");

    // Full Parquet assesses both accuracy and validity, splitting the error
    // budget across both so accuracy's interval is at least as wide.
    let pq_f = pq_full.quality.as_ref().unwrap();
    assert_eq!(
        pq_f.sampled_dimensions().unwrap_or_default(),
        vec!["accuracy".to_string(), "validity".to_string()]
    );
    let pq_f_bounds = pq_f.score_bounds().expect("accuracy + validity bounded");
    assert!(pq_f_bounds.dimension_scores["validity"].is_some());
    let acc_full = pq_f_bounds.dimension_scores["accuracy"].expect("accuracy interval");
    // Strictly wider on one end: equal intervals would also pass a split that
    // left validity out of the budget count.
    assert!(
        acc_quality_only.lower >= acc_full.lower
            && acc_quality_only.upper <= acc_full.upper
            && (acc_quality_only.lower > acc_full.lower || acc_quality_only.upper < acc_full.upper),
        "quality-only {acc_quality_only:?} should be tighter than full {acc_full:?}"
    );

    // Same analysis options across routes: quality-only Parquet and
    // quality-only CSV agree on provenance and score_bounds.
    assert_eq!(
        provenance_snapshot(&pq_quality),
        provenance_snapshot(&csv_quality)
    );

    // Non-patterned columns do not consume validity error budget: removing
    // `note1` and `note2` leaves both `accuracy` and `validity` intervals
    // unchanged on a full Parquet run.
    let pq_narrow = write_parquet(&["amount", "email"], &[amount, email]);
    let pq_narrow_full = Profiler::new().analyze_file(pq_narrow.path()).unwrap();
    let narrow_bounds = pq_narrow_full
        .quality
        .as_ref()
        .unwrap()
        .score_bounds()
        .unwrap();
    assert_eq!(
        pq_f_bounds.dimension_scores["accuracy"],
        narrow_bounds.dimension_scores["accuracy"]
    );
    assert_eq!(
        pq_f_bounds.dimension_scores["validity"],
        narrow_bounds.dimension_scores["validity"]
    );
}

#[test]
fn small_source_with_a_null_in_every_column_stays_exact() {
    // Reproducer from comment #1 of #788: every column holds a null, yet the
    // whole 4-row file fits well inside COLUMN_SAMPLE_CAPACITY.
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    write!(file, "email,x\na@b.com,1\n,2\n,3\ne@f.com,\n").unwrap();
    file.flush().unwrap();

    let report = Profiler::new().analyze_file(file.path()).unwrap();
    let quality = report.quality.as_ref().expect("quality");
    assert!(
        matches!(quality.confidence, MetricConfidence::Exact),
        "expected Exact, got {:?}",
        quality.confidence
    );
    assert_eq!(
        quality.sampled_dimensions().unwrap_or_default(),
        Vec::<String>::new()
    );
    assert!(quality.score_bounds().is_none());

    let side = ReportSide::from_report(&report);
    let delta = ReportDelta::between_sides(&side, &side);
    assert_eq!(delta.quality_score.evidence.a.gap(), None);
    for dim in &delta.dimensions {
        assert_eq!(dim.score.evidence.a.gap(), None, "{}", dim.dimension);
    }
}
