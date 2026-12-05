use std::io::Write;

use dataprof::{CheckStatus, DataType, ProfileReport, Profiler, QualityPolicy, StopCondition};

#[test]
fn type_messages_use_recorded_hint_bindings() {
    let mut source = tempfile::NamedTempFile::with_suffix(".csv").unwrap();
    write!(
        source,
        "order_id,batch,amount,event_date\n101,201,10,2026-03-01\n102,202,20,2026-03-02\n103,203,30,2026-03-03\n"
    )
    .unwrap();
    source.flush().unwrap();

    let profiler = Profiler::new()
        .identifier_columns(vec!["order_id".into()])
        .positive_columns(vec!["amount".into()])
        .temporal_columns(vec!["event_date".into()]);
    let report = profiler.analyze_file(source.path()).unwrap();
    let json = serde_json::to_string(&report).unwrap();
    let saved: ProfileReport = serde_json::from_str(&json).unwrap();
    let partial = profiler
        .stop_when(StopCondition::MaxRows(2))
        .analyze_file(source.path())
        .unwrap();

    let cases = [
        (
            "order_id",
            DataType::Integer,
            CheckStatus::Failed,
            "this column is typed identifier because identifier_columns names it, expected integer. \
             Declare identifier to match the reported type, or drop the hint to infer the type from the source",
        ),
        (
            "order_id",
            DataType::String,
            CheckStatus::Passed,
            "this column is typed identifier because identifier_columns names it, which satisfies string",
        ),
        (
            "order_id",
            DataType::Identifier,
            CheckStatus::Passed,
            "this column is typed identifier because identifier_columns names it, matching identifier",
        ),
        (
            "batch",
            DataType::String,
            CheckStatus::Failed,
            "this column is inferred as integer, expected string",
        ),
        (
            "amount",
            DataType::String,
            CheckStatus::Failed,
            "this column is inferred as integer, expected string",
        ),
        (
            "event_date",
            DataType::Date,
            CheckStatus::Passed,
            "this column is inferred as date, matching date",
        ),
    ];
    let mut wrong = Vec::new();
    for (route, report) in [("profiled", &report), ("round trip", &saved)] {
        for (column, expected_type, status, message) in &cases {
            let result = QualityPolicy::new()
                .column_type(*column, expected_type.clone())
                .evaluate(report)
                .unwrap();
            let check = &result.checks[0];
            if &check.status != status || check.message != *message {
                wrong.push(format!(
                    "{route} {column} as {expected_type:?}: got {:?} {:?}, expected {status:?} {message:?}",
                    check.status, check.message
                ));
            }
        }
    }

    let result = QualityPolicy::new()
        .column_type("order_id", DataType::String)
        .evaluate(&partial)
        .unwrap();
    let check = &result.checks[0];
    let partial_message = "this column is typed identifier because identifier_columns names it. \
                           The report has insufficient evidence to decide this check for the full source";
    if !matches!(check.status, CheckStatus::NotEvaluated(_)) || check.message != partial_message {
        wrong.push(format!("partial order_id as string: {check:?}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
