//! A sampled accuracy score's bounds cover the outlier fences of a scan of
//! every value (#1304).
//!
//! A column of zeros and fives with a share of zeros near 75% has its third
//! quartile at 0 or at 5 depending on a handful of values. A full scan draws
//! its fences from the source's quartiles; a route that keeps a sample used
//! to bound the score with the sample's own fences, so a complete scan could
//! pass or fail on the wrong side. A column whose quartiles coincide is no
//! longer tested, so with more than 75% zeros a full scan leaves accuracy
//! unassessed, and with fewer it scores 100.
//!
//! `python/tests/test_sampled_outlier_fences.py` is the Python twin, which
//! also holds each route to the same values profiled from a dict.

use std::io::Write;

use dataprof::{
    EngineType, MetricPack, ProfileReport, Profiler, QualityDimension, QualityPolicy,
    QualityScoreWeights,
};
use tempfile::NamedTempFile;

const ROWS: usize = 40_000;

/// Multipliers that each lay the values out in another order: all prime,
/// so coprime with `ROWS`, and each row maps to a distinct rank.
const ORDERS: [usize; 3] = [7_919, 104_729, 1_299_709];

/// More orders, for a case that needs some sample to land on one side.
const MORE_ORDERS: [usize; 12] = [
    7_919,
    104_729,
    1_299_709,
    15_485_863,
    32_452_843,
    49_979_687,
    67_867_967,
    86_028_121,
    104_395_301,
    122_949_829,
    141_650_939,
    160_481_183,
];

/// One fixture: the number of zeros and of hundreds (the rest are fives),
/// and the value added to each.
struct Case {
    zeros: usize,
    hundreds: usize,
    base: i128,
}

const CASES: [Case; 8] = [
    Case {
        zeros: 29_992,
        hundreds: 0,
        base: 0,
    },
    Case {
        zeros: 30_008,
        hundreds: 0,
        base: 0,
    },
    Case {
        zeros: 20_000,
        hundreds: 0,
        base: 0,
    },
    Case {
        zeros: 29_992,
        hundreds: 0,
        base: 1 << 60,
    },
    Case {
        zeros: 30_008,
        hundreds: 0,
        base: 1 << 60,
    },
    Case {
        zeros: 20_000,
        hundreds: 0,
        base: 1 << 60,
    },
    Case {
        zeros: 24_000,
        hundreds: 6_000,
        base: 0,
    },
    Case {
        zeros: 24_000,
        hundreds: 6_000,
        base: 1 << 60,
    },
];

impl Case {
    fn label(&self, order: usize) -> String {
        format!(
            "{} zeros, {} hundreds, base {}, order {order}",
            self.zeros, self.hundreds, self.base
        )
    }

    fn values(&self, order: usize) -> Vec<i128> {
        (0..ROWS)
            .map(|row| {
                let rank = (row * order) % ROWS;
                self.base
                    + if rank < self.zeros {
                        0
                    } else if rank < ROWS - self.hundreds {
                        5
                    } else {
                        100
                    }
            })
            .collect()
    }
}

fn file(suffix: &str, text: &str) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    file.write_all(text.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

#[cfg(feature = "parquet")]
fn parquet_file(values: &[i128]) -> Option<NamedTempFile> {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let values: Vec<i64> = values
        .iter()
        .map(|&value| i64::try_from(value).ok())
        .collect::<Option<_>>()?;
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let array = Arc::new(Int64Array::from(values)) as ArrayRef;
    let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();
    let file = NamedTempFile::with_suffix(".parquet").unwrap();
    let mut writer = ArrowWriter::try_new(file.reopen().unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    Some(file)
}

/// The values through every engine over a CSV, the other file formats, a
/// quality-only run and the async route.
fn routes(values: &[i128]) -> Vec<(String, ProfileReport)> {
    let mut csv_text = String::from("v\n");
    let mut jsonl = String::new();
    for value in values {
        csv_text.push_str(&format!("{value}\n"));
        jsonl.push_str(&format!("{{\"v\":{value}}}\n"));
    }
    let csv = file(".csv", &csv_text);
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
    let report = Profiler::new()
        .engine(EngineType::Incremental)
        .metric_packs(vec![MetricPack::Quality])
        .analyze_file(csv.path())
        .expect("quality only");
    reports.push(("csv Incremental quality only".to_string(), report));
    let mut files = vec![("jsonl", Some(file(".jsonl", &jsonl)))];
    #[cfg(feature = "parquet")]
    files.push(("parquet", parquet_file(values)));
    for (label, source) in files {
        let Some(source) = source else { continue };
        let report = Profiler::new()
            .analyze_file(source.path())
            .unwrap_or_else(|e| panic!("[{label}] {e}"));
        reports.push((label.to_string(), report));
    }
    #[cfg(feature = "async-streaming")]
    {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let report = runtime
            .block_on(Profiler::new().profile_file(csv.path()))
            .expect("async CSV");
        reports.push(("async csv".to_string(), report));
    }
    reports
}

fn verdict(report: &ProfileReport) -> String {
    let result = QualityPolicy::new()
        .min_dimension_score(QualityDimension::Accuracy, 90.0)
        .evaluate(report)
        .unwrap();
    serde_json::to_value(&result).unwrap()["verdict"]
        .as_str()
        .unwrap()
        .to_string()
}

/// Every route, and the report it saves, leaves rule-free accuracy unscored
/// (`inconclusive` / `not_assessed`) now that outliers are unscored diagnostics.
#[test]
fn every_sampled_route_leaves_unscored_outlier_accuracy_unassessed() {
    let mut wrong = Vec::new();
    for case in &CASES {
        for order in ORDERS {
            for (route, report) in routes(&case.values(order)) {
                let saved: ProfileReport =
                    serde_json::from_str(&serde_json::to_string(&report).unwrap()).unwrap();
                for (form, report) in [("run", &report), ("saved", &saved)] {
                    let quality = report.quality.as_ref().expect("quality");
                    let got = verdict(report);
                    if got != "inconclusive"
                        || quality.scores().dimension_scores["accuracy"].is_some()
                        || quality.recorded_score_bounds().is_some()
                    {
                        wrong.push(format!(
                            "{} [{route}, {form}]: verdict={got}, acc={:?}, bounds={:?}",
                            case.label(order),
                            quality.scores().dimension_scores["accuracy"],
                            quality.recorded_score_bounds()
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "wrong verdicts:\n{}", wrong.join("\n"));
}

/// With outliers unscored, a rule-free numeric column never lifts or lowers
/// the overall score on any route: 10,000 nulls beside 40,000 numbers scores
/// completeness 80.0 (exact) on every route, regardless of sample quartiles.
#[test]
fn unscored_outliers_never_alter_overall_score_across_routes() {
    let mut wrong = Vec::new();
    let case = Case {
        zeros: 29_992,
        hundreds: 0,
        base: 0,
    };
    let mut csv_text = String::from("v\n");
    for value in case.values(MORE_ORDERS[0]) {
        csv_text.push_str(&format!("{value}\n"));
    }
    csv_text.push_str(&"null\n".repeat(10_000));
    let csv = file(".csv", &csv_text);
    for engine in [
        EngineType::Auto,
        EngineType::Incremental,
        EngineType::Columnar,
    ] {
        let report = Profiler::new()
            .engine(engine)
            .quality_dimensions(vec![
                QualityDimension::Completeness,
                QualityDimension::Accuracy,
            ])
            .analyze_file(csv.path())
            .unwrap_or_else(|e| panic!("[{engine:?}] {e}"));
        let quality = report.quality.as_ref().expect("quality");
        assert!(
            quality
                .metrics
                .dimension_score(QualityDimension::Accuracy)
                .is_none()
        );
        assert!(quality.recorded_score_bounds().is_none());
        let fail_result = QualityPolicy::new()
            .min_quality_score(85.0)
            .evaluate(&report)
            .unwrap();
        let pass_result = QualityPolicy::new()
            .min_quality_score(75.0)
            .evaluate(&report)
            .unwrap();
        if serde_json::to_value(&fail_result).unwrap()["verdict"] != "fail"
            || serde_json::to_value(&pass_result).unwrap()["verdict"] != "pass"
        {
            wrong.push(format!("[{engine:?}]: overall {:?}", quality.score()));
        }
    }
    assert!(
        wrong.is_empty(),
        "unexpected verdicts:\n{}",
        wrong.join("\n")
    );
}

/// Changing accuracy weight after profiling does not move the overall score
/// when accuracy has no scored rules (diagnostic-only outliers).
#[test]
fn accuracy_weight_does_not_affect_overall_score_when_only_outliers_ran() {
    let case = Case {
        zeros: 29_992,
        hundreds: 0,
        base: 0,
    };
    let mut csv_text = String::from("v\n");
    for value in case.values(MORE_ORDERS[0]) {
        csv_text.push_str(&format!("{value}\n"));
    }
    csv_text.push_str(&"null\n".repeat(10_000));
    let csv = file(".csv", &csv_text);
    let flat = Profiler::new()
        .quality_dimensions(vec![
            QualityDimension::Completeness,
            QualityDimension::Accuracy,
        ])
        .analyze_file(csv.path())
        .unwrap();
    assert!(
        flat.quality
            .as_ref()
            .unwrap()
            .recorded_score_bounds()
            .is_none()
    );

    let verdict = |accuracy: f64, min: f64| {
        let mut report = flat.clone();
        let quality = report.quality.as_mut().unwrap();
        quality.metrics.score_weights = QualityScoreWeights {
            accuracy,
            ..QualityScoreWeights::default()
        };
        let result = QualityPolicy::new()
            .min_quality_score(min)
            .evaluate(&report)
            .unwrap();
        serde_json::to_value(&result).unwrap()["verdict"]
            .as_str()
            .unwrap()
            .to_string()
    };
    assert_eq!(verdict(0.0, 75.0), "pass");
    assert_eq!(verdict(0.25, 75.0), "pass");
    assert_eq!(verdict(0.25, 85.0), "fail");
}

/// The report records the definition the IQR rule is under.
#[test]
fn reports_record_which_columns_the_outlier_test_runs_on() {
    let report = &routes(&CASES[0].values(ORDERS[0]))[0].1;
    let document = serde_json::to_value(report).unwrap();
    assert_eq!(
        document["metric_semantics"]["outlier_spread"],
        "nonzero_iqr"
    );
}
