//! Rules about the groups of a grouped profile, and the groups of a report
//! comparison (#1154). One test per row of the evidence table of the issue.

use dataprof::{
    FileFormat, GateResult, NaiveDate, NullValues, PolicyDocument, ProfileReport, Profiler,
    ReportDelta, ReportSide, StopCondition,
};
use dataprof_runtime::flat_summary::FlatSummary;
use serde_json::{Value, json};

fn profiler(column: &str) -> Profiler {
    Profiler::new()
        .reference_date(NaiveDate::from_ymd_opt(2026, 6, 20).unwrap())
        .group_by(column)
}

fn read(profiler: Profiler, csv: &str) -> ProfileReport {
    let counted = csv.lines().next().unwrap().ends_with("supplier");
    let columns: &[&str] = if counted { &["supplier"] } else { &[] };
    profiler
        .value_counts_columns(columns.iter().copied())
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "batch.csv")
        .unwrap()
}

fn grouped(csv: &str) -> ProfileReport {
    read(profiler("region"), csv)
}

fn gate(report: &ProfileReport, groups: Value) -> GateResult {
    PolicyDocument::from_json(json!({"groups": groups}).to_string())
        .unwrap()
        .policy()
        .evaluate(report)
        .unwrap()
}

fn gate_against(report: &ProfileReport, baseline: &ReportSide, groups: Value) -> GateResult {
    PolicyDocument::from_json(json!({"groups": groups}).to_string())
        .unwrap()
        .policy()
        .evaluate_against(report, baseline)
        .unwrap()
}

fn side(report: &ProfileReport) -> ReportSide {
    ReportSide::from_report(report)
}

#[test]
fn a_single_row_change_fails_a_zero_allowance_per_group() {
    let group = |rows| {
        grouped(&format!(
            "region,amount\n{}EMEA,2\n",
            "APAC,1\n".repeat(rows)
        ))
    };
    let before = group(20_001);
    let document: ProfileReport =
        serde_json::from_str(&serde_json::to_string(&before).unwrap()).unwrap();
    let summary = ReportSide::from_summary_json(&before.summary_json().unwrap()).unwrap();
    let mut wrong = Vec::new();
    for (form, baseline) in [
        ("live", side(&before)),
        ("document", side(&document)),
        ("summary", summary),
    ] {
        for (rows, drop, growth) in [
            (20_000, "failed", "passed"),
            (20_001, "passed", "passed"),
            (20_002, "passed", "failed"),
        ] {
            let result = gate_against(
                &group(rows),
                &baseline,
                json!({"max_row_count_drop": 0, "max_row_count_growth": 0}),
            );
            let expected = [
                "groups_listed passed".to_string(),
                format!(r#"max_row_count_drop ["APAC"] {drop}"#),
                format!(r#"max_row_count_growth ["APAC"] {growth}"#),
                r#"max_row_count_drop ["EMEA"] passed"#.to_string(),
                r#"max_row_count_growth ["EMEA"] passed"#.to_string(),
            ];
            let got = lines(&result);
            if got != expected {
                wrong.push(format!("{form}/{rows}: {got:?}, expected {expected:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// `code group status[ reason]` for each check, the reason with its detail.
fn lines(result: &GateResult) -> Vec<String> {
    result
        .checks
        .iter()
        .map(|check| {
            let check = serde_json::to_value(check).unwrap();
            let mut line = check["code"].as_str().unwrap().to_string();
            for part in ["column", "group", "status", "reason", "state"] {
                match &check[part] {
                    Value::Null => {}
                    Value::String(text) => line += &format!(" {text}"),
                    other => line += &format!(" {other}"),
                }
            }
            line
        })
        .collect()
}

fn verdict(result: &GateResult) -> String {
    serde_json::to_value(result.verdict)
        .unwrap()
        .as_str()
        .unwrap()
        .to_string()
}

#[track_caller]
fn assert_gate(result: &GateResult, expected_verdict: &str, expected: &[&str]) {
    assert_eq!(lines(result), expected);
    assert_eq!(verdict(result), expected_verdict);
}

const TWO: &str = "region,amount\nAPAC,1\nAPAC,2\nEMEA,3\nEMEA,4\n";
const ONE: &str = "region,amount\nAPAC,1\nAPAC,2\n";

fn first_rows(csv: &str, rows: u64) -> ProfileReport {
    let report = read(
        profiler("region").stop_when(StopCondition::MaxRows(rows)),
        csv,
    );
    assert!(!report.execution.source_exhausted);
    report
}

#[test]
fn a_required_group_without_rows_fails_a_full_scan() {
    assert_gate(
        &gate(&grouped(TWO), json!({"require": ["APAC", "LATAM"]})),
        "fail",
        &[
            r#"require_group ["APAC"] passed"#,
            r#"require_group ["LATAM"] failed"#,
        ],
    );
    assert_gate(
        &gate(
            &grouped(TWO),
            json!({"require": ["APAC", "EMEA"], "min_rows": 2}),
        ),
        "pass",
        &[
            "groups_listed passed",
            r#"require_group ["APAC"] passed"#,
            r#"require_group ["EMEA"] passed"#,
            r#"min_rows ["APAC"] passed"#,
            r#"min_rows ["EMEA"] passed"#,
        ],
    );
}

/// The message of the one check a `require` of one key gives.
fn required(report: &ProfileReport, key: Value) -> (String, String) {
    let result = gate(report, json!({"require": [key]}));
    assert_eq!(result.checks.len(), 1);
    (verdict(&result), result.checks[0].message.clone())
}

#[test]
fn a_required_key_the_report_reads_as_null_says_so() {
    const CSV: &str = "region,amount\nNA,1\nXX,2\n-999,3\nIT,4\n";
    let null = "the report reads this key as null";
    let absent = "the required group has no rows in the source";
    let default = grouped(CSV);
    for (key, message) in [("NA", null), ("nUlL", null), ("XX", ""), ("LATAM", absent)] {
        let (verdict, got) = required(&default, json!(key));
        let expected = if message.is_empty() { "pass" } else { "fail" };
        assert_eq!(verdict, expected, "{key}");
        assert!(got.starts_with(message), "{key}: {got}");
    }
    // The null group itself is a key like any other.
    assert_eq!(required(&default, Value::Null).0, "pass");
    let (_, got) = required(&grouped(TWO), Value::Null);
    assert_eq!(got, absent);

    // The rule is the grouping column's own, not the table default.
    let column = |values| NullValues::default().with_column("region", values);
    let own = read(
        profiler("region").null_values(column(NullValues::replace(["XX", "-999"]))),
        CSV,
    );
    assert_eq!(required(&own, json!("NA")).0, "pass");
    for key in [json!("XX"), json!("-999"), json!(-999)] {
        let (verdict, got) = required(&own, key.clone());
        assert_eq!(verdict, "fail", "{key}");
        assert!(got.starts_with(null), "{key}: {got}");
    }

    // A token matches the cell as written, whatever key the cell would have.
    let upper = |csv| {
        let rule = column(NullValues::replace(["TRUE"]));
        read(profiler("region").null_values(rule), csv)
    };
    let shouted = upper("region,amount\nTRUE,1\nfalse,2\n");
    assert!(required(&shouted, json!("TRUE")).1.starts_with(null));
    assert_eq!(required(&shouted, json!("true")).1, absent);
    // One key in two spellings is one check, and either spelling can be null.
    let twice = gate(&shouted, json!({"require": ["true", "TRUE"]}));
    assert_eq!(twice.checks.len(), 1);
    assert!(twice.checks[0].message.starts_with(null));
    // No row was read as null, so the key is only absent.
    let none = upper("region,amount\nfalse,2\n");
    assert_eq!(required(&none, json!("TRUE")).1, absent);

    // Text tokens never match a boolean.
    let booleans = profiler("region")
        .null_values(column(NullValues::replace(["true"])))
        .analyze_bytes(
            b"{\"region\": false}\n{\"region\": null}\n".to_vec(),
            FileFormat::Jsonl,
            "batch.jsonl",
        )
        .unwrap();
    assert_eq!(required(&booleans, json!(true)).1, absent);

    // A report that recorded no vocabulary cannot say why.
    let mut unrecorded = default;
    unrecorded.metric_semantics = None;
    assert_eq!(required(&unrecorded, json!("NA")).1, absent);
}

#[test]
fn a_group_a_partial_scan_missed_is_undecided() {
    let policy = json!({"require": ["APAC", "EMEA"], "max_null_count": {"amount": 5}});
    let partial = first_rows(TWO, 2);
    let expected = [
        "groups_listed not_evaluated evidence_incomplete",
        r#"require_group ["APAC"] passed"#,
        r#"require_group ["EMEA"] not_evaluated evidence_incomplete"#,
        r#"max_null_count amount ["APAC"] not_evaluated evidence_incomplete"#,
    ];
    assert_gate(&gate(&partial, policy), "inconclusive", &expected);

    // Rules that hold for every group read say nothing about a group that was
    // not: the list itself keeps the verdict undecided.
    assert_gate(
        &gate(&partial, json!({"min_rows": 1})),
        "inconclusive",
        &[
            "groups_listed not_evaluated evidence_incomplete",
            r#"min_rows ["APAC"] passed"#,
        ],
    );
    // Under `observed` the question is the rows read.
    let observed = PolicyDocument::from_json(
        r#"{"scope": "observed", "groups": {"min_rows": 1, "require": ["EMEA"]}}"#,
    )
    .unwrap();
    assert_gate(
        &observed.policy().evaluate(&partial).unwrap(),
        "fail",
        &[
            "groups_listed passed",
            r#"require_group ["EMEA"] failed"#,
            r#"min_rows ["APAC"] passed"#,
        ],
    );
}

#[test]
fn a_skipped_record_may_have_held_the_group() {
    let jsonl = "{\"region\": \"APAC\"}\n{\"region\": \"EMEA\n{\"region\": \"APAC\"}\n";
    let report = profiler("region")
        .analyze_bytes(jsonl.as_bytes().to_vec(), FileFormat::Jsonl, "batch.jsonl")
        .unwrap();
    assert_eq!(report.execution.error_count, 1);
    let before = side(&grouped("region\nAPAC\nEMEA\n"));
    assert_gate(
        &gate_against(
            &report,
            &before,
            json!({"require": ["EMEA"], "forbid_removed": true}),
        ),
        "inconclusive",
        &[
            r#"require_group ["EMEA"] not_evaluated evidence_incomplete"#,
            r#"forbid_removed_group ["APAC"] passed"#,
            r#"forbid_removed_group ["EMEA"] not_evaluated evidence_incomplete"#,
        ],
    );
}

#[test]
fn a_report_that_lists_no_groups_is_undecided() {
    let emails = "region,amount\na@example.com,1\nb@example.com,2\n";
    let policy = json!({"min_rows": 1, "require": ["APAC"], "forbid_removed": true});
    let before = side(&grouped(TWO));
    for (state, report) in [
        ("not_requested", read(Profiler::new(), TWO)),
        ("exceeded", read(profiler("region").group_limit(1), TWO)),
        ("withheld", grouped(emails)),
    ] {
        let result = gate_against(&report, &before, policy.clone());
        assert_gate(
            &result,
            "inconclusive",
            &[
                &format!("groups_listed not_evaluated groups_unavailable {state}"),
                &format!(r#"require_group ["APAC"] not_evaluated groups_unavailable {state}"#),
                &format!("forbid_removed_group not_evaluated groups_unavailable {state}"),
            ],
        );
        let document = serde_json::to_string(&result).unwrap();
        assert!(!document.contains("example.com"), "{state}: {document}");
    }
}

#[test]
fn a_removed_group_fails_only_when_the_scan_shows_it() {
    let before = side(&grouped(TWO));
    let removed = json!({"forbid_removed": true});
    assert_gate(
        &gate_against(&grouped(ONE), &before, removed.clone()),
        "fail",
        &[
            r#"forbid_removed_group ["APAC"] passed"#,
            r#"forbid_removed_group ["EMEA"] failed"#,
        ],
    );
    assert_gate(
        &gate_against(&first_rows(TWO, 2), &before, removed.clone()),
        "inconclusive",
        &[
            r#"forbid_removed_group ["APAC"] passed"#,
            r#"forbid_removed_group ["EMEA"] not_evaluated evidence_incomplete"#,
        ],
    );
    // A partial baseline still witnessed the groups it lists.
    assert_gate(
        &gate_against(
            &grouped("region,amount\nEMEA,3\n"),
            &side(&first_rows(TWO, 2)),
            removed,
        ),
        "fail",
        &[r#"forbid_removed_group ["APAC"] failed"#],
    );
}

#[test]
fn a_baseline_without_the_groups_is_said_once() {
    let policy = json!({"forbid_removed": true, "max_row_count_drop": 10});
    let emails = "region,amount\na@example.com,1\nb@example.com,2\n";
    let other_column = "region,site\nAPAC,x\nEMEA,y\n";
    for (name, baseline) in [
        ("not requested", read(Profiler::new(), TWO)),
        ("exceeded", read(profiler("region").group_limit(1), TWO)),
        ("withheld", grouped(emails)),
        ("other column", read(profiler("site"), other_column)),
    ] {
        let result = gate_against(&grouped(TWO), &side(&baseline), policy.clone());
        assert_eq!(
            lines(&result),
            [
                "groups_listed passed",
                "forbid_removed_group not_evaluated not_in_baseline",
                "groups_listed not_evaluated not_in_baseline",
            ],
            "{name}"
        );
        assert_eq!(verdict(&result), "inconclusive", "{name}");
    }
}

#[test]
fn a_new_group_has_no_change_to_decide() {
    let policy = json!({"max_row_count_drop": 10, "min_rows": 1});
    assert_gate(
        &gate_against(&grouped(TWO), &side(&grouped(ONE)), policy.clone()),
        "pass",
        &[
            "groups_listed passed",
            r#"min_rows ["APAC"] passed"#,
            r#"max_row_count_drop ["APAC"] passed"#,
            r#"min_rows ["EMEA"] passed"#,
            r#"max_row_count_drop ["EMEA"] not_applicable"#,
        ],
    );
    // The rows a partial baseline did not read may hold the group.
    let result = gate_against(&grouped(TWO), &side(&first_rows(TWO, 2)), policy.clone());
    assert_eq!(
        lines(&result).last().unwrap(),
        r#"max_row_count_drop ["EMEA"] not_evaluated evidence_incomplete"#
    );
    assert_eq!(verdict(&result), "inconclusive");

    // A first run states no change at all.
    let document = PolicyDocument::from_json(
        json!({"groups": {"max_row_count_drop": 10, "min_rows": 1, "forbid_removed": true}})
            .to_string(),
    )
    .unwrap();
    assert!(document.policy().evaluate(&grouped(ONE)).is_err());
    assert_gate(
        &document.policy().evaluate_first_run(&grouped(ONE)).unwrap(),
        "pass",
        &[
            "groups_listed passed",
            "forbid_removed_group not_applicable",
            r#"min_rows ["APAC"] passed"#,
            r#"max_row_count_drop ["APAC"] not_applicable"#,
        ],
    );
}

#[test]
fn a_rule_of_one_group_is_decided_on_its_rows() {
    // One country stopped 15 days before the others: the newest date of the
    // file is the run day, so the whole-table rule passes.
    let healthy = "region,date\nDE,2026-06-19\nDE,2026-06-20\nIT,2026-06-19\nIT,2026-06-20\n";
    let stopped = "region,date\nDE,2026-06-19\nDE,2026-06-20\nIT,2026-06-04\nIT,2026-06-05\n";
    let fresh = json!({"max_date_age": {"date": 3}});
    assert_eq!(verdict(&gate(&grouped(healthy), fresh.clone())), "pass");
    let table = PolicyDocument::from_json(fresh.to_string()).unwrap();
    let stopped = grouped(stopped);
    assert_eq!(verdict(&table.policy().evaluate(&stopped).unwrap()), "pass");
    assert_gate(
        &gate(&stopped, fresh),
        "fail",
        &[
            "groups_listed passed",
            r#"max_date_age date ["DE"] passed"#,
            r#"max_date_age date ["IT"] failed"#,
        ],
    );

    // A supplier another region already had is new in this one.
    let before = "region,supplier\nDE,x\nDE,y\nIT,x\n";
    let after = "region,supplier\nDE,x\nDE,y\nIT,x\nIT,y\n";
    let new_values = json!({"forbid_new_values": ["supplier"]});
    let baseline = side(&grouped(before));
    assert_eq!(
        verdict(&gate_against(
            &grouped(before),
            &baseline,
            new_values.clone()
        )),
        "pass"
    );
    let table = PolicyDocument::from_json(new_values.to_string()).unwrap();
    assert_eq!(
        verdict(
            &table
                .policy()
                .evaluate_against(&grouped(after), &baseline)
                .unwrap()
        ),
        "pass"
    );
    assert_gate(
        &gate_against(&grouped(after), &baseline, new_values),
        "fail",
        &[
            "groups_listed passed",
            r#"forbid_new_values supplier ["DE"] passed"#,
            r#"forbid_new_values supplier ["IT"] failed"#,
        ],
    );
}

/// Each inner rule gives the outcome the same rule has on a separate profile
/// of the group's rows.
#[test]
fn a_group_is_checked_as_a_file_of_its_own_rows() {
    let header = "region,id,amount,date,supplier\n";
    let before = [
        "A,1,10,2026-06-18,x\nA,2,20,2026-06-19,x\nA,3,30,2026-06-20,y\n",
        "B,1,5,2026-06-10,x\nB,2,6,2026-06-11,z\nB,3,7,2026-06-12,z\n",
    ];
    let after = [
        "A,1,10,2026-06-19,x\nA,2,oops,2026-06-20,x\nA,4,31,2026-06-20,y\n",
        "B,1,,2026-06-01,x\nB,1,900,2026-06-09,q\n",
    ];
    let rules = json!({
        "min_rows": 3,
        "max_null_percentage": {"*": 10},
        "max_null_count": {"amount": 0},
        "max_invalid_percentage": {"amount": 1},
        "max_invalid_count": {"amount": 0},
        "unique_columns": ["id"],
        "max_date_age": {"date": 3},
        "max_date_gap": {"date": 2},
        "min_value": {"amount": 1},
        "max_value": {"amount": 100},
        "column_types": {"amount": "integer"},
        "allowed_values": {"supplier": ["x", "y", "z"]},
        "max_null_percentage_increase": {"*": 5},
        "max_null_count_increase": {"*": 0},
        "max_distinct_drop": {"id": 10},
        "max_row_count_drop": 10,
        "max_row_count_growth": 10,
        "forbid_value_changes": ["id"],
        "forbid_new_values": ["supplier"],
        "forbid_date_regression": ["date"],
    });
    let whole = |parts: [&str; 2]| grouped(&format!("{header}{}{}", parts[0], parts[1]));
    let result = gate_against(&whole(after), &side(&whole(before)), rules.clone());
    let table = PolicyDocument::from_json(rules.to_string()).unwrap();
    for (index, key) in ["A", "B"].into_iter().enumerate() {
        let alone = |parts: [&str; 2]| grouped(&format!("{header}{}", parts[index]));
        let expected = table
            .policy()
            .evaluate_against(&alone(after), &side(&alone(before)))
            .unwrap();
        let of_group: Vec<Value> = result
            .checks
            .iter()
            .filter(|check| check.group == Some(vec![Some(key.to_string())]))
            .map(|check| {
                let mut check = serde_json::to_value(check).unwrap();
                check.as_object_mut().unwrap().remove("group");
                check
            })
            .collect();
        let expected: Vec<Value> = expected
            .checks
            .iter()
            .map(|check| serde_json::to_value(check).unwrap())
            .collect();
        assert!(expected.len() >= 20, "{key}: {}", expected.len());
        assert_eq!(of_group, expected, "{key}");
        let failed = |check: &&Value| check["status"] == "failed";
        assert!(expected.iter().any(|check| failed(&check)), "{key}");
        assert!(!expected.iter().all(|check| failed(&check)), "{key}");
    }
}

#[test]
fn required_keys_are_read_as_the_cells_are() {
    let csv = "region,amount\n1,1\n01,1\ntrue,1\n2026-03-04,1\n,1\n";
    let result = gate(
        &grouped(csv),
        json!({"require": [1.0, "1", "01", true, "2026-03-04", null, "null", "001"]}),
    );
    assert_gate(
        &result,
        "fail",
        &[
            r#"require_group ["1"] passed"#,
            r#"require_group ["01"] passed"#,
            r#"require_group ["true"] passed"#,
            r#"require_group ["2026-03-04"] passed"#,
            "require_group [null] passed",
            r#"require_group ["null"] failed"#,
            r#"require_group ["001"] failed"#,
        ],
    );
    // The day and month order of the column decides what a slash key names.
    let day_first = "region,amount\n25/03/2026,1\n04/03/2026,1\n";
    assert_eq!(
        verdict(&gate(
            &grouped(day_first),
            json!({"require": ["04/03/2026", "2026-03-04"]})
        )),
        "pass"
    );
}

#[test]
fn date_keys_read_in_opposite_orders_are_not_paired() {
    // Nothing in the first file decides the order, so day first is assumed.
    let day_first = grouped("region,amount\n04/03/2026,1\n05/03/2026,1\n");
    let month_first = grouped("region,amount\n04/03/2026,1\n03/25/2026,1\n");
    let policy = json!({"forbid_removed": true, "max_row_count_drop": 0});
    let result = gate_against(&month_first, &side(&day_first), policy);
    assert_eq!(verdict(&result), "inconclusive");
    let mut undecided = 0;
    for line in lines(&result) {
        if line != "groups_listed passed" {
            assert!(
                line.ends_with("not_evaluated slash_order_conflict"),
                "{line}"
            );
            undecided += 1;
        }
    }
    assert_eq!(undecided, 4);

    let delta = serde_json::to_value(ReportDelta::between(&day_first, &month_first)).unwrap();
    let groups = &delta["groups"];
    assert_eq!(groups["added"], json!([]));
    assert_eq!(groups["removed"], json!([]));
    assert_eq!(groups["common"], json!([]));
    assert_eq!(groups["not_observed"]["a"].as_array().unwrap().len(), 2);
    assert_eq!(groups["not_observed"]["b"].as_array().unwrap().len(), 2);

    // Two orders that each file settles name different dates.
    let settled = grouped("region,amount\n04/03/2026,1\n25/03/2026,1\n");
    assert_gate(
        &gate_against(
            &month_first,
            &side(&settled),
            json!({"forbid_removed": true}),
        ),
        "fail",
        &[
            r#"forbid_removed_group ["2026-03-04"] failed"#,
            r#"forbid_removed_group ["2026-03-25"] passed"#,
        ],
    );

    // Part of a source does not settle the order its dates are read in.
    let partial = read(
        profiler("region").stop_when(StopCondition::MaxRows(1)),
        "region,amount\n04/03/2026,1\n25/03/2026,1\n",
    );
    assert_gate(
        &gate(&partial, json!({"require": ["2026-04-03"]})),
        "inconclusive",
        &[r#"require_group ["2026-04-03"] not_evaluated evidence_incomplete"#],
    );
}

#[test]
fn a_group_whose_date_key_may_still_split_is_undecided() {
    // Day first until the last row, which makes the first two rows two groups.
    let csv = "region,v\n01/02/2026,\n2026-02-01,\n12/31/2026,x\n";
    let policy = json!({"max_null_count": {"v": 1}, "min_rows": 2});
    assert_gate(
        &gate(&first_rows(csv, 2), policy.clone()),
        "inconclusive",
        &[
            "groups_listed not_evaluated evidence_incomplete",
            r#"min_rows ["2026-02-01"] not_evaluated evidence_incomplete"#,
            r#"max_null_count v ["2026-02-01"] not_evaluated evidence_incomplete"#,
        ],
    );
    // A key no date order changes is decided on the rows read.
    let text = "region,v\n2026-02-01 copy,\n2026-02-01 copy,\nx,x\n01/02/2026,x\n";
    assert_eq!(
        lines(&gate(&first_rows(text, 2), policy))[1..],
        [
            r#"min_rows ["2026-02-01 copy"] passed"#,
            r#"max_null_count v ["2026-02-01 copy"] failed"#,
        ],
    );
}

#[test]
fn text_that_starts_with_a_date_pairs_under_any_order() {
    let day_first = grouped("region,v\n2026-01-01suffix,1\n01/02/2026,1\n");
    let month_first = grouped("region,v\n2026-01-01suffix,1\n01/02/2026,1\n12/31/2026,1\n");
    let delta = serde_json::to_value(ReportDelta::between(&day_first, &month_first)).unwrap();
    let common = delta["groups"]["common"].as_array().unwrap();
    assert_eq!(common.len(), 1);
    assert_eq!(common[0]["key"], json!(["2026-01-01suffix"]));
}

#[test]
fn groups_read_under_other_null_rules_are_not_paired() {
    let csv = "region,v\nNA,1\nA,2\n";
    let before = grouped(csv);
    let after = read(
        profiler("region").null_values(NullValues::typed_only()),
        csv,
    );
    let delta = serde_json::to_value(ReportDelta::between(&before, &after)).unwrap();
    assert_eq!(delta["groups"]["added"], json!([]));
    assert_eq!(delta["groups"]["removed"], json!([]));
    assert_gate(
        &gate_against(&after, &side(&before), json!({"forbid_removed": true})),
        "inconclusive",
        &[
            r#"forbid_removed_group ["A"] not_evaluated definition_not_comparable"#,
            "forbid_removed_group [null] not_evaluated definition_not_comparable",
        ],
    );
}

#[test]
fn a_rule_about_the_table_is_refused_inside_groups() {
    for (rule, value) in [
        ("min_quality_score", json!(90)),
        ("min_dimension_scores", json!({"completeness": 90})),
        ("max_duplicate_rows", json!(0)),
        ("unique_columns", json!([["a", "b"]])),
        ("require_metrics", json!(["quality"])),
        ("max_quality_score_drop", json!(1)),
        ("max_dimension_score_drops", json!({"completeness": 1})),
        ("max_date_lag_increase", json!({"d": 1})),
        ("max_unchanged_days", json!(1)),
        ("require_columns", json!(["a"])),
        ("exact_columns", json!(["a"])),
        ("forbid_removed_columns", json!(true)),
        ("forbid_added_columns", json!(true)),
        ("forbid_findings", json!(["all_null"])),
        ("groups", json!({"min_rows": 1})),
        ("scope", json!("observed")),
        ("timeliness_clock", json!("rolling")),
        ("allow_missing_baseline", json!(true)),
        ("promote", json!("a.json")),
    ] {
        let error = PolicyDocument::from_json(json!({"groups": {rule: value}}).to_string())
            .expect_err(rule);
        assert_eq!(error.key(), Some("groups"), "{rule}");
        assert!(error.to_string().contains(rule), "{rule}: {error}");
    }
    let error = PolicyDocument::from_json(r#"{"groups": {"min_row": 1}}"#).unwrap_err();
    assert!(error.to_string().contains("no rule min_row"), "{error}");
}

#[test]
fn a_profile_is_asked_for_the_values_the_group_rules_read() {
    let values: Vec<u32> = (0..70).collect();
    let needed = |policy: Value| {
        let document = PolicyDocument::from_json(policy.to_string()).unwrap();
        serde_json::to_value(document.policy().value_counts_requirements()).unwrap()
    };
    assert_eq!(
        needed(json!({"groups": {"forbid_new_values": ["supplier"]}})),
        json!({"supplier": 64})
    );
    // The larger need of the two wins, whichever side states it.
    let (few, many) = (
        json!({"allowed_values": {"code": [1]}}),
        json!({"allowed_values": {"code": values}}),
    );
    let nested = |outer: &Value, inner: &Value| {
        let mut policy = outer.clone();
        policy["groups"] = inner.clone();
        needed(policy)
    };
    assert_eq!(nested(&few, &many), nested(&many, &few));
    assert_eq!(nested(&few, &many), needed(many.clone()));
}

#[test]
fn compare_lists_the_groups_apart() {
    let delta = |a: &ReportSide, b: &ReportSide| {
        serde_json::to_value(ReportDelta::between_sides(a, b)).unwrap()
    };
    let before = grouped("region,amount\nA,1\nA,2\nB,3\n");
    let after = grouped("region,amount\nA,10\nC,3\n");
    let groups = delta(&side(&before), &side(&after))["groups"].clone();
    assert_eq!(groups["added"], json!([["C"]]));
    assert_eq!(groups["removed"], json!([["B"]]));
    assert_eq!(groups["not_observed"], json!({"a": [], "b": []}));
    let common = groups["common"].as_array().unwrap();
    assert_eq!(common.len(), 1);
    assert_eq!(common[0]["key"], json!(["A"]));
    assert_eq!(common[0]["rows"], json!({"a": 2, "b": 1}));
    // The columns of a pair are those a comparison of the slices gives.
    let slices = delta(
        &side(&grouped("region,amount\nA,1\nA,2\n")),
        &side(&grouped("region,amount\nA,10\n")),
    );
    assert_eq!(common[0]["columns"], slices["columns"]);

    // A flat summary carries the same groups.
    let flat = FlatSummary::from_json(&before.summary_json().unwrap()).unwrap();
    assert_eq!(
        delta(&ReportSide::from_flat_summary(&flat), &side(&after))["groups"],
        groups
    );
    assert_eq!(
        lines(&gate_against(
            &after,
            &ReportSide::from_flat_summary(&flat),
            json!({"forbid_removed": true, "max_row_count_drop": 10})
        )),
        lines(&gate_against(
            &after,
            &side(&before),
            json!({"forbid_removed": true, "max_row_count_drop": 10})
        )),
    );

    // Not read is neither added nor removed.
    let partial = first_rows(TWO, 2);
    let missed = delta(&side(&grouped(TWO)), &side(&partial))["groups"].clone();
    assert_eq!(missed["removed"], json!([]));
    assert_eq!(missed["not_observed"], json!({"a": [], "b": [["EMEA"]]}));
    let missed = delta(&side(&partial), &side(&grouped(TWO)))["groups"].clone();
    assert_eq!(missed["added"], json!([]));
    assert_eq!(missed["not_observed"], json!({"a": [["EMEA"]], "b": []}));
    let exceeded = read(profiler("region").group_limit(1), TWO);
    let missed = delta(&side(&grouped(TWO)), &side(&exceeded))["groups"].clone();
    assert_eq!(missed["state"], json!({"a": "complete", "b": "exceeded"}));
    assert_eq!(
        missed["not_observed"],
        json!({"a": [], "b": [["APAC"], ["EMEA"]]})
    );

    // One side without groups gives its state, and no comparison.
    let plain = read(Profiler::new(), TWO);
    let one_sided = delta(&side(&plain), &side(&grouped(TWO)))["groups"].clone();
    assert_eq!(one_sided["state"], json!({"a": null, "b": "complete"}));
    assert_eq!(one_sided["added"], json!([]));
    assert!(delta(&side(&plain), &side(&plain)).get("groups").is_none());
}

#[test]
fn results_validate_against_the_committed_schema() {
    let schema: Value =
        serde_json::from_str(include_str!("../../docs/schema/gate-result.v1.schema.json")).unwrap();
    let validator = jsonschema::draft202012::options().build(&schema).unwrap();
    let policy = json!({
        "require": ["APAC", null, "LATAM"], "forbid_removed": true, "max_row_count_drop": 5
    });
    let before = side(&grouped(TWO));
    for (name, report) in [
        ("full", grouped(ONE)),
        ("partial", first_rows(TWO, 2)),
        ("not requested", read(Profiler::new(), TWO)),
    ] {
        let document =
            serde_json::to_value(gate_against(&report, &before, policy.clone())).unwrap();
        let errors: Vec<String> = validator
            .iter_errors(&document)
            .map(|error| format!("{}: {error}", error.instance_path()))
            .collect();
        assert!(errors.is_empty(), "{name}: {errors:?}");
    }
    // A policy without groups writes what it always did.
    let plain = PolicyDocument::from_json(r#"{"min_rows": 1}"#).unwrap();
    let document = serde_json::to_string(&plain.policy().evaluate(&grouped(TWO)).unwrap()).unwrap();
    assert!(!document.contains("group"), "{document}");
}
