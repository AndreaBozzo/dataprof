//! A whole-source witness must survive every possible slash-date reading.
//! Python twin: `python/tests/test_unsettled_slash_order.py`.

use dataprof::{
    AnalysisOptions, CheckStatus, CsvParserConfig, DataProfilerError, EngineType, EvidenceGap,
    FindingCode, MetricValue, NotEvaluated, PolicyScope, ProfileReport, Profiler, QualityPolicy,
    StopCondition, Verdict, analyze_csv_file_with_options,
};
use std::io::Write;

struct Case {
    name: &'static str,
    csv: &'static str,
    cap: usize,
    finding: Option<FindingCode>,
    reference: &'static str,
    survives: bool,
}

use FindingCode::{FutureDates, TemporalOrderViolations};

const CASES: &[Case] = &[
    Case {
        name: "key",
        csv: "d,k\n2/1/2024,A\n2024-01-02,A\n1/31/2024,B\n",
        cap: 2,
        finding: None,
        reference: "2024-04-01",
        survives: false,
    },
    Case {
        name: "future",
        csv: "event_date\n1/2/2024\n1/13/2024\n",
        cap: 1,
        finding: Some(FutureDates),
        reference: "2024-01-15",
        survives: false,
    },
    Case {
        name: "pair",
        csv: "start,end\n1/2/2024,2024-01-15\n1/13/2024,2024-01-15\n",
        cap: 1,
        finding: Some(TemporalOrderViolations),
        reference: "2024-04-01",
        survives: false,
    },
    Case {
        name: "month-first to mixed",
        csv: "event_date\n2/1/2024\n12/31/2023\n31/12/2023\n",
        cap: 2,
        finding: Some(FutureDates),
        reference: "2024-01-15",
        survives: false,
    },
    Case {
        name: "key in both orders",
        csv: "d,k\n2/1/2024,A\n02/01/2024,A\n1/31/2024,B\n",
        cap: 2,
        finding: None,
        reference: "2024-04-01",
        survives: true,
    },
    Case {
        name: "ISO key",
        csv: "d,k\n2024-01-02,A\n2024-01-02,A\n2024-01-31,B\n",
        cap: 2,
        finding: None,
        reference: "2024-04-01",
        survives: true,
    },
    Case {
        name: "future in both orders",
        csv: "event_date\n2/3/2024\n1/13/2024\n",
        cap: 1,
        finding: Some(FutureDates),
        reference: "2024-01-15",
        survives: true,
    },
    Case {
        name: "unambiguous slash future",
        csv: "event_date\n1/31/2024\n1/13/2024\n",
        cap: 1,
        finding: Some(FutureDates),
        reference: "2024-01-15",
        survives: true,
    },
    Case {
        name: "pair in both orders",
        csv: "start,end\n2/3/2024,2024-01-15\n1/13/2024,2024-01-15\n",
        cap: 1,
        finding: Some(TemporalOrderViolations),
        reference: "2024-04-01",
        survives: true,
    },
];

impl Case {
    fn groups(&self) -> Vec<Vec<String>> {
        if self.finding.is_none() {
            vec![vec!["d".into(), "k".into()]]
        } else {
            Vec::new()
        }
    }

    fn profiler(&self, cap: Option<usize>) -> Profiler {
        let profiler = Profiler::new()
            .reference_date(self.reference.parse().unwrap())
            .unique_keys(self.groups());
        match cap {
            Some(cap) => profiler.stop_when(StopCondition::MaxRows(cap as u64)),
            None => profiler,
        }
    }
}

fn verify(
    case: &Case,
    route: &str,
    cap: Option<usize>,
    report: Result<ProfileReport, DataProfilerError>,
    wrong: &mut Vec<String>,
) {
    let label = format!("{}/{route}/{cap:?}", case.name);
    let report = match report {
        Ok(report) => report,
        Err(error) => {
            wrong.push(format!("{label}: {error}"));
            return;
        }
    };
    for scope in [PolicyScope::FullSource, PolicyScope::Observed] {
        let expected = match (case.survives, cap, scope) {
            (true, _, _) | (false, Some(_), PolicyScope::Observed) => Verdict::Fail,
            (false, Some(_), _) => Verdict::Inconclusive,
            (false, None, _) => Verdict::Pass,
        };
        let policy = QualityPolicy::new()
            .scope(scope)
            .unique_keys(case.groups())
            .forbid_findings(case.finding);
        match policy.evaluate(&report) {
            Ok(result) if result.checks.len() == 1 => {
                let check = &result.checks[0];
                let status_ok = match expected {
                    Verdict::Pass => check.status == CheckStatus::Passed,
                    Verdict::Fail => check.status == CheckStatus::Failed,
                    Verdict::Inconclusive => {
                        matches!(
                            check.status,
                            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                                gap: EvidenceGap::Truncated | EvidenceGap::Sampled,
                                ..
                            })
                        ) && check
                            .message
                            .contains("slash-date order is not settled by the rows read")
                            && check.message.contains("Read every row")
                    }
                    _ => unreachable!(),
                };
                let observed = Some(MetricValue::Count(usize::from(expected != Verdict::Pass)));
                if result.verdict != expected || !status_ok || check.observed != observed {
                    wrong.push(format!(
                        "{label}/{scope:?}: expected {expected:?}, got {check:?}"
                    ));
                }
            }
            Ok(result) => wrong.push(format!("{label}/{scope:?}: unexpected {:?}", result.checks)),
            Err(error) => wrong.push(format!("{label}/{scope:?}: {error}")),
        }
    }
}

#[test]
fn capped_slash_order_witnesses() {
    let mut wrong = Vec::new();
    for case in CASES {
        let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
        file.write_all(case.csv.as_bytes()).unwrap();
        for cap in [Some(case.cap), None] {
            let options = AnalysisOptions::default()
                .with_reference_date(Some(case.reference.parse().unwrap()))
                .with_unique_keys(case.groups());
            verify(
                case,
                "CSV standard",
                cap,
                analyze_csv_file_with_options(
                    file.path(),
                    &CsvParserConfig::default().max_rows(cap),
                    &options,
                ),
                &mut wrong,
            );
            for engine in [
                EngineType::Auto,
                EngineType::Incremental,
                #[cfg(feature = "arrow")]
                EngineType::Columnar,
            ] {
                verify(
                    case,
                    &format!("CSV {engine:?}"),
                    cap,
                    case.profiler(cap).engine(engine).analyze_file(file.path()),
                    &mut wrong,
                );
            }
        }
        let mut lines = case.csv.lines();
        let header = lines.next().unwrap();
        let rows: Vec<_> = lines.collect();
        let mut sampled = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
        writeln!(sampled, "{header}").unwrap();
        for row in &rows[..case.cap] {
            writeln!(sampled, "{row}\n{}", rows[case.cap]).unwrap();
        }
        verify(
            case,
            "systematic sample",
            Some(case.cap),
            case.profiler(None)
                .sampling(dataprof::SamplingStrategy::Systematic { interval: 2 })
                .analyze_file(sampled.path()),
            &mut wrong,
        );
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[cfg(feature = "async-streaming")]
#[tokio::test]
async fn capped_slash_order_witnesses_async() {
    use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};
    use serde_json::{Map, Value};

    let mut wrong = Vec::new();
    for case in CASES {
        let mut lines = case.csv.lines();
        let headers: Vec<_> = lines.next().unwrap().split(',').collect();
        let rows: Vec<_> = lines
            .map(|line| {
                headers
                    .iter()
                    .zip(line.split(','))
                    .map(|(name, value)| (name.to_string(), Value::String(value.to_string())))
                    .collect::<Map<_, _>>()
            })
            .collect();
        let json = serde_json::to_string(&rows).unwrap();
        let jsonl = rows
            .iter()
            .map(|row| serde_json::to_string(row).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        for (route, format, raw) in [
            ("async CSV", FileFormat::Csv, case.csv),
            ("async JSON", FileFormat::Json, &json),
            ("async JSONL", FileFormat::Jsonl, &jsonl),
        ] {
            for cap in [Some(case.cap), None] {
                let source = BytesSource::new(
                    bytes::Bytes::copy_from_slice(raw.as_bytes()),
                    AsyncSourceInfo::new(route, format.clone()),
                );
                verify(
                    case,
                    route,
                    cap,
                    case.profiler(cap).profile_stream(source).await,
                    &mut wrong,
                );
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
