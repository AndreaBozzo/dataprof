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
    let result = observed.policy().evaluate(&partial).unwrap();
    assert_eq!(
        result.checks[0].message,
        "the report lists every group in the rows read"
    );
    assert_gate(
        &result,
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
        "max_mean_change": {"amount": 10},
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
fn bounds_of_different_groups_that_cross_do_not_stop_the_profile() {
    let csv = "region,amount\nA,100\nA,200\nB,1\nB,60\n";
    // Two overrides whose bounds cross, then a shared bound and an override's.
    for (groups, counted, expected) in [
        (
            json!({"overrides": [
                {"group": "A", "min_value": {"amount": 100}},
                {"group": "B", "max_value": {"amount": 50}},
            ]}),
            None,
            vec![
                r#"min_value amount ["A"] passed"#,
                r#"max_value amount ["B"] failed"#,
            ],
        ),
        (
            json!({
                "min_value": {"amount": 100},
                "overrides": [
                    {"group": "B", "min_value": {"amount": 0}, "max_value": {"amount": 50}},
                ],
            }),
            Some((Some(100.0), None)),
            vec![
                "groups_listed passed",
                r#"min_value amount ["A"] passed"#,
                r#"min_value amount ["B"] passed"#,
                r#"max_value amount ["B"] failed"#,
            ],
        ),
    ] {
        let document = PolicyDocument::from_json(json!({"groups": groups}).to_string()).unwrap();
        let policy = document.policy();
        assert_eq!(
            policy
                .group_value_bounds_requirements()
                .get("amount")
                .copied(),
            counted
        );
        let report = read(profiler("region").value_bounds_from_policy(policy), csv);
        assert_gate(&policy.evaluate(&report).unwrap(), "fail", &expected);
    }
}

#[test]
fn an_excluded_group_is_skipped_unless_its_date_may_be_another_day() {
    // Different null tokens leave the groups unpaired, but not what is excluded.
    let baseline = read(
        profiler("region").null_values(NullValues::replace(["-"])),
        TWO,
    );
    let policy = json!({"forbid_removed": true, "exclude": ["EMEA"]});
    let result = gate_against(
        &grouped("region,amount\nAPAC,1\n"),
        &side(&baseline),
        policy,
    );
    let removed: Vec<_> = lines(&result)
        .into_iter()
        .filter(|line| line.starts_with("forbid_removed_group"))
        .collect();
    assert_eq!(removed.len(), 1, "{removed:?}");
    assert!(removed[0].contains("APAC"), "{removed:?}");

    // The baseline's 2026-03-04 is 04/03, which this report reads as April 3rd,
    // a group the policy does not exclude.
    let day_first = grouped("region,amount\n04/03/2026,1\n05/03/2026,1\n");
    let month_first = grouped("region,amount\n03/25/2026,1\n");
    let policy = json!({"forbid_removed": true, "exclude": ["2026-03-04"]});
    let result = gate_against(&month_first, &side(&day_first), policy);
    assert!(
        lines(&result).contains(
            &r#"forbid_removed_group ["2026-03-04"] not_evaluated slash_order_conflict"#
                .to_string()
        ),
        "{:?}",
        lines(&result)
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
        ("forbid_date_format_changes", json!(["d"])),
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
        "require": ["APAC", null, "LATAM"],
        "exclude": ["EMEA", "MISSING"],
        "overrides": [
            {"group": "APAC", "min_rows": 1},
            {"group": "TYPO", "min_rows": 1}
        ],
        "forbid_removed": true,
        "max_row_count_drop": 5
    });
    let before = side(&grouped(TWO));
    let conflict = gate(
        &grouped("region,amount\n25/03/2026,1\n04/03/2026,2\n"),
        json!({
            "min_rows": 1,
            "overrides": [
                {"group": "04/03/2026", "min_rows": 1},
                {"group": "2026-03-04", "min_rows": 2}
            ]
        }),
    );
    let mut wrong = Vec::new();
    for (name, result) in [
        ("full", gate_against(&grouped(ONE), &before, policy.clone())),
        (
            "partial",
            gate_against(&first_rows(TWO, 2), &before, policy.clone()),
        ),
        (
            "not requested",
            gate_against(&read(Profiler::new(), TWO), &before, policy),
        ),
        ("conflict", conflict),
    ] {
        let document = serde_json::to_value(result).unwrap();
        for error in validator.iter_errors(&document) {
            wrong.push(format!("{name}: {}: {error}", error.instance_path()));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    // A policy without groups writes what it always did.
    let plain = PolicyDocument::from_json(r#"{"min_rows": 1}"#).unwrap();
    let document = serde_json::to_string(&plain.policy().evaluate(&grouped(TWO)).unwrap()).unwrap();
    assert!(!document.contains("group"), "{document}");
}

#[test]
fn overrides_merge_every_group_rule_per_rule_and_per_column() {
    let header = "region,id,amount,date,seen,supplier\n";
    let before = grouped(&format!(
        "{header}\
         A,1,10,2026-06-18,2026-06-18,x\n\
         A,2,20,2026-06-19,2026-06-19,x\n\
         A,3,30,2026-06-20,2026-06-20,y\n\
         B,1,10,2026-06-18,2026-06-18,x\n\
         B,2,20,2026-06-19,2026-06-19,x\n\
         B,3,30,2026-06-20,2026-06-20,y\n"
    ));
    let after = grouped(&format!(
        "{header}\
         A,1,10,2026-06-19,2026-06-19,x\n\
         A,2,20,2026-06-20,2026-06-20,x\n\
         A,3,30,2026-06-20,2026-06-20,y\n\
         B,1,,2026-06-05,2026-06-10,x\n\
         B,1,900,2026-06-10,2026-06-18,q\n"
    ));
    let invalid_after = grouped(&format!(
        "{header}\
         A,1,10,2026-06-20,2026-06-20,x\n\
         A,2,20,2026-06-20,2026-06-20,y\n\
         B,1,10,2026-06-20,2026-06-20,x\n\
         B,2,20,2026-06-20,2026-06-20,y\n\
         B,3,30,2026-06-20,2026-06-20,x\n\
         B,4,40,2026-06-20,2026-06-20,y\n\
         B,5,50,2026-06-20,2026-06-20,x\n\
         B,6,oops,2026-06-20,2026-06-20,y\n"
    ));
    let growth_after = grouped(&format!(
        "{header}\
         A,1,10,2026-06-20,2026-06-20,x\n\
         A,2,20,2026-06-20,2026-06-20,y\n\
         A,3,30,2026-06-20,2026-06-20,x\n\
         B,1,10,2026-06-20,2026-06-20,x\n\
         B,2,20,2026-06-20,2026-06-20,y\n\
         B,3,30,2026-06-20,2026-06-20,x\n\
         B,4,40,2026-06-20,2026-06-20,y\n\
         B,5,50,2026-06-20,2026-06-20,x\n\
         B,6,60,2026-06-20,2026-06-20,y\n"
    ));
    let text_after = grouped(&format!(
        "{header}\
         A,1,10,2026-06-20,2026-06-20,x\n\
         B,1,alpha,2026-06-20,2026-06-20,x\n"
    ));
    let min_after = grouped(&format!(
        "{header}\
         A,1,10,2026-06-20,2026-06-20,x\n\
         B,1,-5,2026-06-20,2026-06-20,x\n"
    ));
    let base = side(&before);

    // Every one of the 21 GROUP_RULE_KEYS works in an override: either loosening
    // a shared limit so B passes, or adding a rule on B so B fails while A passes.
    let cases: Vec<(&str, &ProfileReport, Value, &str, &str)> = vec![
        (
            "min_rows",
            &after,
            json!({"min_rows": 3, "overrides": [{"group": "B", "min_rows": 2}]}),
            "fail",
            "pass",
        ),
        (
            "max_null_percentage",
            &after,
            json!({"max_null_percentage": {"amount": 0}, "overrides": [{"group": "B", "max_null_percentage": {"amount": 50}}]}),
            "fail",
            "pass",
        ),
        (
            "max_null_count",
            &after,
            json!({"max_null_count": {"amount": 0}, "overrides": [{"group": "B", "max_null_count": {"amount": 1}}]}),
            "fail",
            "pass",
        ),
        (
            "max_invalid_percentage",
            &invalid_after,
            json!({"max_invalid_percentage": {"amount": 0}, "overrides": [{"group": "B", "max_invalid_percentage": {"amount": 50}}]}),
            "fail",
            "pass",
        ),
        (
            "max_invalid_count",
            &invalid_after,
            json!({"max_invalid_count": {"amount": 0}, "overrides": [{"group": "B", "max_invalid_count": {"amount": 1}}]}),
            "fail",
            "pass",
        ),
        (
            "unique_columns",
            &after,
            json!({"min_rows": 1, "overrides": [{"group": "B", "unique_columns": ["id"]}]}),
            "pass",
            "fail",
        ),
        (
            "max_date_age",
            &after,
            json!({"max_date_age": {"date": 3}, "overrides": [{"group": "B", "max_date_age": {"date": 15}}]}),
            "fail",
            "pass",
        ),
        (
            "max_date_gap",
            &after,
            json!({"max_date_gap": {"date": 2}, "overrides": [{"group": "B", "max_date_gap": {"date": 10}}]}),
            "fail",
            "pass",
        ),
        (
            "min_value",
            &min_after,
            json!({"min_value": {"amount": 0}, "overrides": [{"group": "B", "min_value": {"amount": -10}}]}),
            "fail",
            "pass",
        ),
        (
            "max_value",
            &after,
            json!({"max_value": {"amount": 100}, "overrides": [{"group": "B", "max_value": {"amount": 1000}}]}),
            "fail",
            "pass",
        ),
        (
            "column_types",
            &text_after,
            json!({"column_types": {"amount": "integer"}, "overrides": [{"group": "B", "column_types": {"amount": "string"}}]}),
            "fail",
            "pass",
        ),
        (
            "allowed_values",
            &after,
            json!({"allowed_values": {"supplier": ["x", "y"]}, "overrides": [{"group": "B", "allowed_values": {"supplier": ["x", "y", "q"]}}]}),
            "fail",
            "pass",
        ),
        (
            "max_null_percentage_increase",
            &after,
            json!({"max_null_percentage_increase": {"amount": 0}, "overrides": [{"group": "B", "max_null_percentage_increase": {"amount": 50}}]}),
            "fail",
            "pass",
        ),
        (
            "max_null_count_increase",
            &after,
            json!({"max_null_count_increase": {"amount": 0}, "overrides": [{"group": "B", "max_null_count_increase": {"amount": 1}}]}),
            "fail",
            "pass",
        ),
        (
            "max_distinct_drop",
            &after,
            json!({"max_distinct_drop": {"id": 10}, "overrides": [{"group": "B", "max_distinct_drop": {"id": 80}}]}),
            "fail",
            "pass",
        ),
        (
            "max_mean_change",
            &after,
            json!({"max_mean_change": {"amount": 10}, "overrides": [{"group": "B", "max_mean_change": {"amount": 5000}}]}),
            "fail",
            "pass",
        ),
        (
            "max_row_count_drop",
            &after,
            json!({"max_row_count_drop": 10, "overrides": [{"group": "B", "max_row_count_drop": 50}]}),
            "fail",
            "pass",
        ),
        (
            "max_row_count_growth",
            &growth_after,
            json!({"max_row_count_growth": 10, "overrides": [{"group": "B", "max_row_count_growth": 100}]}),
            "fail",
            "pass",
        ),
        (
            "forbid_value_changes",
            &after,
            json!({"min_rows": 1, "overrides": [{"group": "B", "forbid_value_changes": ["id"]}]}),
            "pass",
            "fail",
        ),
        (
            "forbid_new_values",
            &after,
            json!({"min_rows": 1, "overrides": [{"group": "B", "forbid_new_values": ["supplier"]}]}),
            "pass",
            "fail",
        ),
        (
            "forbid_date_regression",
            &after,
            json!({"min_rows": 1, "overrides": [{"group": "B", "forbid_date_regression": ["date"]}]}),
            "pass",
            "fail",
        ),
    ];
    assert_eq!(
        cases.len(),
        dataprof_runtime::policy_document::GROUP_RULE_KEYS.len()
    );
    let mut wrong = Vec::new();
    for (rule, report, with_override, expected_shared, expected_override) in cases {
        let mut shared_only = with_override.clone();
        shared_only.as_object_mut().unwrap().remove("overrides");
        let shared_verdict = verdict(&gate_against(report, &base, shared_only));
        let override_verdict = verdict(&gate_against(report, &base, with_override));
        if (shared_verdict.as_str(), override_verdict.as_str())
            != (expected_shared, expected_override)
        {
            wrong.push(format!(
                "{rule}: shared={shared_verdict} (want {expected_shared}), \
                 override={override_verdict} (want {expected_override})"
            ));
        }
    }

    // Per-column merge keeps untouched columns of the same rule: B gets 15 for
    // `date` (passes) and keeps 3 for `seen` (passes since seen=2026-06-18, 2d;
    // fails when shared `seen` is 1d).
    let per_col = gate(
        &after,
        json!({
            "max_date_age": {"date": 3, "seen": 1},
            "overrides": [{"group": "B", "max_date_age": {"date": 15}}]
        }),
    );
    let b_date_checks: Vec<_> = lines(&per_col)
        .into_iter()
        .filter(|line| line.contains(r#"["B"]"#))
        .collect();
    if b_date_checks
        != [
            r#"max_date_age date ["B"] passed"#,
            r#"max_date_age seen ["B"] failed"#,
        ]
    {
        wrong.push(format!("per-column merge: {b_date_checks:?}"));
    }

    // Wildcard `"*"` merge: naming a column replaces only that column; `"*"` replaces `"*"`.
    let wild_csv = grouped("region,a,b\nA,1,1\nA,,\nB,1,\nB,,\n");
    let col_override = gate(
        &wild_csv,
        json!({
            "max_null_percentage": {"*": 50, "a": 0},
            "overrides": [{"group": "B", "max_null_percentage": {"a": 50}}]
        }),
    );
    let b_col_wild: Vec<_> = lines(&col_override)
        .into_iter()
        .filter(|line| line.contains(r#"["B"]"#))
        .collect();
    if b_col_wild
        != [
            r#"max_null_percentage a ["B"] passed"#,
            r#"max_null_percentage region ["B"] passed"#,
            r#"max_null_percentage b ["B"] failed"#,
        ]
    {
        wrong.push(format!("wildcard column override: {b_col_wild:?}"));
    }
    let star_override = gate(
        &wild_csv,
        json!({
            "max_null_percentage": {"*": 50, "a": 0},
            "overrides": [{"group": "B", "max_null_percentage": {"*": 100}}]
        }),
    );
    let b_star_wild: Vec<_> = lines(&star_override)
        .into_iter()
        .filter(|line| line.contains(r#"["B"]"#))
        .collect();
    if b_star_wild
        != [
            r#"max_null_percentage a ["B"] failed"#,
            r#"max_null_percentage region ["B"] passed"#,
            r#"max_null_percentage b ["B"] passed"#,
        ]
    {
        wrong.push(format!("wildcard star override: {b_star_wild:?}"));
    }

    // Profile requirements include rules stated only inside an override.
    let doc = PolicyDocument::from_json(
        json!({
            "groups": {
                "overrides": [{
                    "group": "B",
                    "allowed_values": {"supplier": ["x", "y"]},
                    "min_value": {"amount": 0}
                }]
            }
        })
        .to_string(),
    )
    .unwrap();
    if doc.policy().value_counts_requirements().get("supplier") != Some(&64) {
        wrong.push(format!(
            "value_counts_requirements: {:?}",
            doc.policy().value_counts_requirements()
        ));
    }
    if doc.policy().group_value_bounds_requirements().get("amount") != Some(&(Some(0.0), None)) {
        wrong.push(format!(
            "group_value_bounds_requirements: {:?}",
            doc.policy().group_value_bounds_requirements()
        ));
    }

    // Rust builder matches the JSON policy document.
    let rust_policy = dataprof::QualityPolicy::new().groups(
        dataprof::GroupPolicy::new(dataprof::QualityPolicy::new().max_date_age("date", 3))
            .override_group("B", dataprof::QualityPolicy::new().max_date_age("date", 15)),
    );
    let json_result = gate(
        &after,
        json!({"max_date_age": {"date": 3}, "overrides": [{"group": "B", "max_date_age": {"date": 15}}]}),
    );
    let rust_result = rust_policy.evaluate(&after).unwrap();
    if serde_json::to_value(&rust_result).unwrap() != serde_json::to_value(&json_result).unwrap() {
        wrong.push("Rust GroupPolicy::override_group diverged from JSON".to_string());
    }

    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn excluded_groups_skip_absolute_change_and_removed_rules_and_stay_visible() {
    let base_report = grouped(
        "region,amount\n\
         2019,\n\
         2020,\n\
         2021,10\n\
         2021,20\n",
    );
    // 2019 is gone (retired on purpose), 2020 stays in both with nulls, 2021 stays clean,
    // 2022 is new and excluded with nulls.
    let next_report = grouped(
        "region,amount\n\
         2020,\n\
         2021,10\n\
         2021,20\n\
         2022,\n",
    );
    let base = side(&base_report);
    let mut wrong = Vec::new();

    // Absolute + change + forbid_removed with excluded groups (gone, in both, new, never existed).
    let result = gate_against(
        &next_report,
        &base,
        json!({
            "max_null_count": {"amount": 0},
            "max_row_count_drop": 0,
            "forbid_removed": true,
            "exclude": ["2019", "2020", "2022", "2018"]
        }),
    );
    let expected = [
        "groups_listed passed",
        r#"forbid_removed_group ["2021"] passed"#,
        r#"exclude_group ["2020"] not_applicable"#,
        r#"max_null_count amount ["2021"] passed"#,
        r#"max_row_count_drop ["2021"] passed"#,
        r#"exclude_group ["2022"] not_applicable"#,
        r#"exclude_group ["2019"] not_applicable"#,
        r#"exclude_group ["2018"] not_applicable"#,
    ];
    if lines(&result) != expected || verdict(&result) != "pass" {
        wrong.push(format!(
            "exclude full matrix: verdict={}, lines={:?}",
            verdict(&result),
            lines(&result)
        ));
    }
    assert_eq!(
        result.checks[0].message,
        "the report lists every group in the rows read"
    );
    // Excluded groups are never `passed`, and messages distinguish present vs absent.
    for check in &result.checks {
        if check.code == dataprof::CheckCode::ExcludeGroup {
            if check.status != dataprof::CheckStatus::NotApplicable {
                wrong.push(format!("exclude status: {check:?}"));
            }
            let key = check.group.as_ref().unwrap()[0].as_deref().unwrap();
            let expect_msg = if matches!(key, "2020" | "2022") {
                "leaves this group out"
            } else {
                "no group in the rows read has this key"
            };
            if !check.message.contains(expect_msg) {
                wrong.push(format!("exclude message for {key}: {}", check.message));
            }
        }
    }

    // `require` still holds for an excluded group (present passes, absent fails).
    let req_present = gate(
        &next_report,
        json!({"max_null_count": {"amount": 0}, "require": ["2020"], "exclude": ["2020", "2022"]}),
    );
    if verdict(&req_present) != "pass"
        || !lines(&req_present).contains(&r#"require_group ["2020"] passed"#.to_string())
    {
        wrong.push(format!(
            "require+exclude present: {} {:?}",
            verdict(&req_present),
            lines(&req_present)
        ));
    }
    let req_absent = gate(
        &next_report,
        json!({"max_null_count": {"amount": 0}, "require": ["2019"], "exclude": ["2019", "2020", "2022"]}),
    );
    if verdict(&req_absent) != "fail"
        || !lines(&req_absent).contains(&r#"require_group ["2019"] failed"#.to_string())
    {
        wrong.push(format!(
            "require+exclude absent: {} {:?}",
            verdict(&req_absent),
            lines(&req_absent)
        ));
    }

    // `forbid_removed` alone with `exclude` (no shared rules) skips the retired group.
    let only_removed = gate_against(
        &next_report,
        &base,
        json!({"forbid_removed": true, "exclude": ["2019", "2020"]}),
    );
    if verdict(&only_removed) != "pass"
        || lines(&only_removed)
            != [
                r#"forbid_removed_group ["2021"] passed"#,
                r#"exclude_group ["2020"] not_applicable"#,
                r#"exclude_group ["2019"] not_applicable"#,
            ]
    {
        wrong.push(format!(
            "forbid_removed+exclude only: {} {:?}",
            verdict(&only_removed),
            lines(&only_removed)
        ));
    }

    // `evaluate_first_run` still excludes the group from change rules.
    let first_run = PolicyDocument::from_json(
        json!({"groups": {"max_row_count_drop": 0, "exclude": ["2020", "2022"]}}).to_string(),
    )
    .unwrap()
    .policy()
    .evaluate_first_run(&next_report)
    .unwrap();
    if lines(&first_run)
        != [
            "groups_listed passed",
            r#"exclude_group ["2020"] not_applicable"#,
            r#"max_row_count_drop ["2021"] not_applicable"#,
            r#"exclude_group ["2022"] not_applicable"#,
        ]
    {
        wrong.push(format!("first_run exclude: {:?}", lines(&first_run)));
    }

    // Rust builder `exclude` and `exclude_null`.
    let with_null = grouped("region,amount\n,1\nA,1\nA,2\n");
    let rust_excl = dataprof::QualityPolicy::new()
        .groups(
            dataprof::GroupPolicy::new(dataprof::QualityPolicy::new().min_rows(2)).exclude_null(),
        )
        .evaluate(&with_null)
        .unwrap();
    if verdict(&rust_excl) != "pass"
        || lines(&rust_excl)
            != [
                "groups_listed passed",
                r#"min_rows ["A"] passed"#,
                "exclude_group [null] not_applicable",
            ]
    {
        wrong.push(format!(
            "exclude_null: {} {:?}",
            verdict(&rust_excl),
            lines(&rust_excl)
        ));
    }

    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn unmatched_override_fails_full_scan_and_is_undecided_on_partial_scan() {
    let mut wrong = Vec::new();
    let full = grouped(TWO);
    let partial = first_rows(TWO, 2);

    // Full scan: typo in override fails.
    let full_res = gate(
        &full,
        json!({"min_rows": 1, "overrides": [{"group": "TYPO", "min_rows": 5}]}),
    );
    if verdict(&full_res) != "fail"
        || lines(&full_res).last().map(String::as_str) != Some(r#"override_group ["TYPO"] failed"#)
    {
        wrong.push(format!(
            "full unmatched: {} {:?}",
            verdict(&full_res),
            lines(&full_res)
        ));
    }

    // Partial scan under full_source: unmatched override is evidence_incomplete.
    let partial_res = gate(
        &partial,
        json!({"min_rows": 1, "overrides": [{"group": "EMEA", "min_rows": 5}]}),
    );
    if verdict(&partial_res) != "inconclusive"
        || lines(&partial_res).last().map(String::as_str)
            != Some(r#"override_group ["EMEA"] not_evaluated evidence_incomplete"#)
    {
        wrong.push(format!(
            "partial full_source unmatched: {} {:?}",
            verdict(&partial_res),
            lines(&partial_res)
        ));
    }

    // An unmatched exclude says what was read, not what the source holds: the
    // source has EMEA, the two rows read do not.
    let partial_exclude = gate(&partial, json!({"min_rows": 1, "exclude": ["EMEA"]}));
    let absent = partial_exclude
        .checks
        .iter()
        .find(|check| check.code == dataprof::CheckCode::ExcludeGroup)
        .map(|check| (check.status.clone(), check.message.as_str()));
    if absent
        != Some((
            dataprof::CheckStatus::NotApplicable,
            "no group in the rows read has this key",
        ))
    {
        wrong.push(format!("partial unmatched exclude: {absent:?}"));
    }

    // Partial scan under observed: unmatched override fails.
    let observed_res = PolicyDocument::from_json(
        json!({
            "scope": "observed",
            "groups": {"min_rows": 1, "overrides": [{"group": "EMEA", "min_rows": 5}]}
        })
        .to_string(),
    )
    .unwrap()
    .policy()
    .evaluate(&partial)
    .unwrap();
    if verdict(&observed_res) != "fail"
        || lines(&observed_res).last().map(String::as_str)
            != Some(r#"override_group ["EMEA"] failed"#)
    {
        wrong.push(format!(
            "partial observed unmatched: {} {:?}",
            verdict(&observed_res),
            lines(&observed_res)
        ));
    }

    // Overrides alone (no shared rules): evaluates only the named group; fails when missing.
    let alone_ok = gate(
        &full,
        json!({"overrides": [{"group": "APAC", "min_rows": 2}]}),
    );
    if verdict(&alone_ok) != "pass" || lines(&alone_ok) != [r#"min_rows ["APAC"] passed"#] {
        wrong.push(format!(
            "overrides alone ok: {} {:?}",
            verdict(&alone_ok),
            lines(&alone_ok)
        ));
    }
    let alone_miss = gate(
        &full,
        json!({"overrides": [{"group": "TYPO", "min_rows": 2}]}),
    );
    if verdict(&alone_miss) != "fail" || lines(&alone_miss) != [r#"override_group ["TYPO"] failed"#]
    {
        wrong.push(format!(
            "overrides alone miss: {} {:?}",
            verdict(&alone_miss),
            lines(&alone_miss)
        ));
    }

    // Null vocabulary message applies to unmatched override (and exclude hint).
    let with_na = grouped("region,amount\nNA,1\nIT,2\n");
    let na_override = gate(
        &with_na,
        json!({"overrides": [{"group": "NA", "min_rows": 1}]}),
    );
    if verdict(&na_override) != "fail"
        || !na_override.checks[0]
            .message
            .starts_with("the report reads this key as null")
    {
        wrong.push(format!("NA override: {:?}", na_override.checks));
    }
    let na_exclude = gate(&with_na, json!({"min_rows": 1, "exclude": ["NA"]}));
    let na_ex_check = na_exclude
        .checks
        .iter()
        .find(|c| c.code == dataprof::CheckCode::ExcludeGroup)
        .unwrap();
    if !na_ex_check
        .message
        .contains("the report reads this key as null")
    {
        wrong.push(format!("NA exclude message: {}", na_ex_check.message));
    }

    // Unlisted reports (not_requested, exceeded, withheld) leave overrides and exclude undecided.
    let emails = "region,amount\na@example.com,1\nb@example.com,2\n";
    let policy = json!({
        "min_rows": 1,
        "exclude": ["2019"],
        "overrides": [{"group": "APAC", "min_rows": 5}]
    });
    for (state, report) in [
        ("not_requested", read(Profiler::new(), TWO)),
        ("exceeded", read(profiler("region").group_limit(1), TWO)),
        ("withheld", grouped(emails)),
    ] {
        let res = gate(&report, policy.clone());
        let expected = [
            format!("groups_listed not_evaluated groups_unavailable {state}"),
            format!(r#"exclude_group ["2019"] not_evaluated groups_unavailable {state}"#),
            format!(r#"override_group ["APAC"] not_evaluated groups_unavailable {state}"#),
        ];
        if verdict(&res) != "inconclusive" || lines(&res) != expected {
            wrong.push(format!(
                "unlisted {state}: {} {:?}",
                verdict(&res),
                lines(&res)
            ));
        }
    }

    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn override_and_exclude_match_every_key_kind_and_report_form() {
    let mut wrong = Vec::new();
    // Keys: text, integer, decimal, boolean, date with slashes, null, null token, other spelling.
    let mixed = grouped(
        "region,amount\n\
         west,1\n\
         1,1\n\
         1.5,1\n\
         true,1\n\
         ,1\n",
    );
    let res = gate(
        &mixed,
        json!({
            "min_rows": 2,
            "exclude": ["west", 1.50, true],
            "overrides": [
                {"group": 1.0, "min_rows": 1},
                {"group": null, "min_rows": 1}
            ]
        }),
    );
    if verdict(&res) != "pass" {
        wrong.push(format!(
            "mixed key kinds: {} {:?}",
            verdict(&res),
            lines(&res)
        ));
    }

    // Slash dates respect the column's day-first vs month-first order.
    let day_first = grouped("region,amount\n25/03/2026,1\n25/03/2026,2\n04/03/2026,3\n");
    let df_res = gate(
        &day_first,
        json!({"min_rows": 2, "overrides": [{"group": "04/03/2026", "min_rows": 1}]}),
    );
    if verdict(&df_res) != "pass" {
        wrong.push(format!(
            "slash day-first: {} {:?}",
            verdict(&df_res),
            lines(&df_res)
        ));
    }
    let month_first = grouped("region,amount\n03/25/2026,1\n03/25/2026,2\n04/03/2026,3\n");
    let mf_res = gate(
        &month_first,
        json!({"min_rows": 2, "exclude": ["2026-04-03"]}),
    );
    if verdict(&mf_res) != "pass" {
        wrong.push(format!(
            "slash month-first: {} {:?}",
            verdict(&mf_res),
            lines(&mf_res)
        ));
    }

    // Baseline needed ONLY because of an override: asked for, works across live/document/summary.
    let change_only_doc = PolicyDocument::from_json(
        json!({"groups": {"overrides": [{"group": "APAC", "max_row_count_drop": 0}]}}).to_string(),
    )
    .unwrap();
    if !change_only_doc.needs_baseline() {
        wrong.push("needs_baseline was false for change rule only in override".to_string());
    }
    if change_only_doc
        .policy()
        .evaluate(&grouped(TWO))
        .unwrap_err()
        != dataprof::PolicyError::BaselineRequired
    {
        wrong.push("evaluate did not return BaselineRequired".to_string());
    }
    let first_run = change_only_doc
        .policy()
        .evaluate_first_run(&grouped(TWO))
        .unwrap();
    if verdict(&first_run) != "pass"
        || lines(&first_run) != [r#"max_row_count_drop ["APAC"] not_applicable"#]
    {
        wrong.push(format!("override-only first_run: {:?}", lines(&first_run)));
    }
    let before = grouped("region,amount\nAPAC,1\nAPAC,2\nEMEA,3\nEMEA,4\n");
    let after = grouped("region,amount\nAPAC,1\nEMEA,3\n");
    let saved: ProfileReport =
        serde_json::from_str(&serde_json::to_string(&before).unwrap()).unwrap();
    let summary = ReportSide::from_summary_json(&before.summary_json().unwrap()).unwrap();
    for (form, base) in [
        ("live", side(&before)),
        ("document", side(&saved)),
        ("summary", summary),
    ] {
        let out = change_only_doc
            .policy()
            .evaluate_against(&after, &base)
            .unwrap();
        if verdict(&out) != "fail" || lines(&out) != [r#"max_row_count_drop ["APAC"] failed"#] {
            wrong.push(format!("{form}: {} {:?}", verdict(&out), lines(&out)));
        }
    }
    // Baseline without groups when only an override has change rules -> not_in_baseline.
    let ungrouped_base = side(&read(Profiler::new(), TWO));
    let missing_base = change_only_doc
        .policy()
        .evaluate_against(&after, &ungrouped_base)
        .unwrap();
    if verdict(&missing_base) != "inconclusive"
        || lines(&missing_base) != ["groups_listed not_evaluated not_in_baseline"]
    {
        wrong.push(format!(
            "override-only ungrouped baseline: {} {:?}",
            verdict(&missing_base),
            lines(&missing_base)
        ));
    }

    // Policy without exclude/overrides produces byte-for-byte identical output to Rust builder.
    let legacy_json = gate(&grouped(TWO), json!({"min_rows": 2, "require": ["APAC"]}));
    let legacy_rust = dataprof::QualityPolicy::new()
        .groups(
            dataprof::GroupPolicy::new(dataprof::QualityPolicy::new().min_rows(2))
                .require(["APAC"]),
        )
        .evaluate(&grouped(TWO))
        .unwrap();
    if serde_json::to_string(&legacy_json).unwrap() != serde_json::to_string(&legacy_rust).unwrap()
    {
        wrong.push("legacy policy output changed".to_string());
    }

    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn conflicts_and_bad_inputs_are_refused_and_runtime_slash_conflicts_are_order_independent() {
    let mut wrong = Vec::new();

    // Build-time conflicts and bad inputs.
    let bad_cases: [(&str, Value, &str); 20] = [
        (
            "exclude+override same text",
            json!({"min_rows": 1, "exclude": ["west"], "overrides": [{"group": "west", "min_rows": 2}]}),
            "groups.exclude",
        ),
        (
            "exclude+override 1 vs 1.0",
            json!({"min_rows": 1, "exclude": ["1"], "overrides": [{"group": 1.0, "min_rows": 2}]}),
            "groups.overrides",
        ),
        (
            "exclude+override null",
            json!({"min_rows": 1, "exclude": [null], "overrides": [{"group": null, "min_rows": 2}]}),
            "groups.exclude",
        ),
        (
            "duplicate override 1 vs 1.0",
            json!({"overrides": [{"group": "1", "min_rows": 1}, {"group": 1.0, "min_rows": 2}]}),
            "groups.overrides",
        ),
        (
            "duplicate override null",
            json!({"overrides": [{"group": null, "min_rows": 1}, {"group": null, "min_rows": 2}]}),
            "groups.overrides",
        ),
        (
            "exclude alone",
            json!({"exclude": ["2019"]}),
            "groups.exclude",
        ),
        (
            "exclude with only require",
            json!({"require": ["2020"], "exclude": ["2019"]}),
            "groups.exclude",
        ),
        (
            "exclude with only overrides",
            json!({"overrides": [{"group": "2020", "min_rows": 1}], "exclude": ["2019"]}),
            "groups.exclude",
        ),
        (
            "empty exclude",
            json!({"min_rows": 1, "exclude": []}),
            "groups.exclude",
        ),
        (
            "exclude non-list",
            json!({"min_rows": 1, "exclude": "2019"}),
            "groups.exclude",
        ),
        (
            "exclude nested list",
            json!({"min_rows": 1, "exclude": [["2019"]]}),
            "groups.exclude",
        ),
        (
            "overrides non-list",
            json!({"overrides": {"group": "west", "min_rows": 1}}),
            "groups.overrides",
        ),
        (
            "overrides nested list",
            json!({"overrides": [[{"group": "west", "min_rows": 1}]]}),
            "groups.overrides",
        ),
        (
            "override missing group",
            json!({"overrides": [{"min_rows": 1}]}),
            "groups.overrides",
        ),
        (
            "override no rules",
            json!({"overrides": [{"group": "west"}]}),
            "groups.overrides",
        ),
        (
            "override null rule only",
            json!({"overrides": [{"group": "west", "min_rows": null}]}),
            "groups.overrides",
        ),
        (
            "override unknown rule",
            json!({"overrides": [{"group": "west", "min_row": 1}]}),
            "groups.overrides",
        ),
        (
            "override table rule",
            json!({"overrides": [{"group": "west", "min_quality_score": 90}]}),
            "groups.overrides",
        ),
        (
            "override list rule",
            json!({"overrides": [{"group": "west", "require": ["east"]}]}),
            "groups.overrides",
        ),
        (
            "override merged bounds conflict",
            json!({"min_value": {"amount": 100}, "overrides": [{"group": "west", "max_value": {"amount": 50}}]}),
            "min_value",
        ),
    ];
    for (name, groups_val, expected_fragment) in bad_cases {
        match PolicyDocument::from_json(json!({"groups": groups_val}).to_string()) {
            Ok(_) => wrong.push(format!("{name}: unexpectedly accepted")),
            Err(error) => {
                if error.key() != Some("groups") {
                    wrong.push(format!(
                        "{name}: key was {:?}, want Some(\"groups\")",
                        error.key()
                    ));
                }
                if !error.to_string().contains(expected_fragment) {
                    wrong.push(format!(
                        "{name}: message {:?} missing {:?}",
                        error.to_string(),
                        expected_fragment
                    ));
                }
            }
        }
    }

    // Exclude with top-level rule but no group rules is also refused.
    if PolicyDocument::from_json(r#"{"min_rows": 1, "groups": {"exclude": ["2019"]}}"#).is_ok() {
        wrong.push("top-level min_rows + groups.exclude alone was accepted".to_string());
    }

    // Runtime slash-date conflicts: distinct on month-first, order-independent conflict on day-first.
    let month_first = grouped("region,amount\n03/25/2026,1\n04/03/2026,1\n2026-03-04,1\n");
    let day_first = grouped("region,amount\n25/03/2026,1\n04/03/2026,1\n");
    let day_first_absent = grouped("region,amount\n25/03/2026,1\n25/03/2026,2\n");

    let mf_both = gate(
        &month_first,
        json!({
            "min_rows": 2,
            "overrides": [
                {"group": "04/03/2026", "min_rows": 1},
                {"group": "2026-03-04", "min_rows": 1},
                {"group": "2026-03-25", "min_rows": 1}
            ]
        }),
    );
    if verdict(&mf_both) != "pass" {
        wrong.push(format!(
            "month-first distinct dates: {} {:?}",
            verdict(&mf_both),
            lines(&mf_both)
        ));
    }

    // Two overrides colliding on day-first: identical regardless of list order.
    let df_order_a = gate(
        &day_first,
        json!({
            "min_rows": 1,
            "overrides": [
                {"group": "04/03/2026", "min_rows": 1},
                {"group": "2026-03-04", "min_rows": 99}
            ]
        }),
    );
    let df_order_b = gate(
        &day_first,
        json!({
            "min_rows": 1,
            "overrides": [
                {"group": "2026-03-04", "min_rows": 99},
                {"group": "04/03/2026", "min_rows": 1}
            ]
        }),
    );
    if lines(&df_order_a) != lines(&df_order_b)
        || verdict(&df_order_a) != "inconclusive"
        || !lines(&df_order_a).contains(
            &r#"override_group ["2026-03-04"] not_evaluated group_key_conflict"#.to_string(),
        )
    {
        wrong.push(format!(
            "day-first override conflict: a={:?}, b={:?}",
            lines(&df_order_a),
            lines(&df_order_b)
        ));
    }

    // Exclude + override colliding on day-first (present and absent).
    for (label, report) in [("present", &day_first), ("absent", &day_first_absent)] {
        let ex_ov = gate(
            report,
            json!({
                "min_rows": 1,
                "exclude": ["04/03/2026"],
                "overrides": [{"group": "2026-03-04", "min_rows": 99}]
            }),
        );
        if verdict(&ex_ov) != "inconclusive"
            || !lines(&ex_ov).contains(
                &r#"override_group ["2026-03-04"] not_evaluated group_key_conflict"#.to_string(),
            )
        {
            wrong.push(format!(
                "day-first exclude+override ({label}): {} {:?}",
                verdict(&ex_ov),
                lines(&ex_ov)
            ));
        }
    }

    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A name in the policy is the same group on both sides, whichever of them
/// shows the order its slash dates are in (#1716).
#[test]
fn a_named_date_is_read_in_the_order_of_each_side() {
    const MONTH: &str = "region,v\n01/15/2026,1\n01/02/2026,1\n";
    const DAY: &str = "region,v\n15/01/2026,1\n01/02/2026,1\n";
    const KEPT: &str = "region,v\n2026-01-15,1\n";
    let names = json!({"min_rows": 1, "forbid_removed": true, "exclude": ["01/02/2026"]});
    let iso = json!({"min_rows": 1, "forbid_removed": true, "exclude": ["2026-01-02"]});
    let mut wrong = Vec::new();
    for (label, baseline, current, policy, removed, excluded) in [
        // The new data has no slash dates of its own.
        (
            "month then none",
            MONTH,
            KEPT,
            &names,
            vec!["2026-01-15"],
            "2026-01-02",
        ),
        (
            "day then none",
            DAY,
            KEPT,
            &names,
            vec!["2026-01-15"],
            "2026-02-01",
        ),
        (
            "month then none, ISO name",
            MONTH,
            KEPT,
            &iso,
            vec!["2026-01-15"],
            "2026-01-02",
        ),
        // The baseline has none, so the new data's order reads the name.
        (
            "none then month",
            "region,v\n2026-01-15,1\n2026-01-02,1\n",
            "region,v\n01/15/2026,1\n",
            &names,
            vec!["2026-01-15"],
            "2026-01-02",
        ),
        // Two settled orders: the baseline's group is named in its own order.
        (
            "month then day",
            MONTH,
            "region,v\n15/01/2026,1\n",
            &names,
            vec!["2026-01-15"],
            "2026-02-01",
        ),
        // Neither side has slash dates: day first, as without a baseline.
        (
            "none then none",
            "region,v\n2026-01-15,1\n2026-02-01,1\n",
            KEPT,
            &names,
            vec!["2026-01-15"],
            "2026-02-01",
        ),
    ] {
        let baseline = grouped(baseline);
        let summary = ReportSide::from_summary_json(&baseline.summary_json().unwrap()).unwrap();
        for (form, baseline) in [("live", side(&baseline)), ("summary", summary)] {
            let result = gate_against(&grouped(current), &baseline, policy.clone());
            let got = lines(&result);
            let mut expected = vec!["groups_listed passed".to_string()];
            expected.extend(
                removed
                    .iter()
                    .map(|key| format!(r#"forbid_removed_group ["{key}"] passed"#)),
            );
            expected.push(r#"min_rows ["2026-01-15"] passed"#.to_string());
            expected.push(format!(r#"exclude_group ["{excluded}"] not_applicable"#));
            if got != expected {
                wrong.push(format!("{label}/{form}: {got:?}, expected {expected:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");

    // An override meets the group the baseline's order names.
    let result = gate_against(
        &grouped("region,v\n2026-01-02,1\n"),
        &side(&grouped(MONTH)),
        json!({
            "max_row_count_drop": 0,
            "overrides": [{"group": "01/02/2026", "min_rows": 2}]
        }),
    );
    assert!(
        lines(&result).contains(&r#"min_rows ["2026-01-02"] failed"#.to_string()),
        "{:?}",
        lines(&result)
    );
    // So does a required group.
    let result = gate_against(
        &grouped("region,v\n2026-01-02,1\n"),
        &side(&grouped(MONTH)),
        json!({"max_row_count_drop": 0, "require": ["01/02/2026"]}),
    );
    assert!(
        lines(&result).contains(&r#"require_group ["2026-01-02"] passed"#.to_string()),
        "{:?}",
        lines(&result)
    );
}

/// Spellings that name one group give one check (#1716).
#[test]
fn a_group_required_under_two_spellings_is_checked_once() {
    let month = grouped("region,v\n01/15/2026,1\n01/02/2026,1\n");
    assert_gate(
        &gate(
            &month,
            json!({"require": ["01/02/2026", "2026-01-02", "2026-03-04", "03/04/2026"]}),
        ),
        "fail",
        &[
            r#"require_group ["2026-01-02"] passed"#,
            r#"require_group ["2026-03-04"] failed"#,
        ],
    );
    // Day first, the two are two groups.
    let day = grouped("region,v\n15/01/2026,1\n01/02/2026,1\n");
    assert_gate(
        &gate(&day, json!({"require": ["01/02/2026", "2026-01-02"]})),
        "fail",
        &[
            r#"require_group ["2026-02-01"] passed"#,
            r#"require_group ["2026-01-02"] failed"#,
        ],
    );
}

/// The first batch fixes the column as an integer, so an object in a later one
/// is read as a null and is no value of the group (#1716).
#[cfg(feature = "arrow")]
#[test]
fn a_container_read_as_null_leaves_a_group_its_type() {
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    let batch = |keys: Vec<&str>, values: ArrayRef| {
        let keys: ArrayRef = Arc::new(StringArray::from(keys));
        RecordBatch::try_from_iter_with_nullable([("k", keys, true), ("v", values, true)]).unwrap()
    };
    // The group fills the batch, then shares it with another.
    for (keys, text, marked) in [
        (vec!["A"], vec!["{}"], vec![true]),
        (vec!["A", "B"], vec!["{}", "2"], vec![true, false]),
    ] {
        let options = dataprof::AnalysisOptions::default().with_group_by(Some("k".into()));
        let mut analyzer =
            dataprof_parquet::RecordBatchAnalyzer::new().with_analysis_options(&options);
        let first: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        analyzer.process_batch(&batch(vec!["A"], first)).unwrap();
        let second: ArrayRef = Arc::new(StringArray::from(text));
        analyzer
            .process_batch_with_container_markers(&batch(keys, second), &[None, Some(&marked)])
            .unwrap();
        let source = dataprof::DataSource::File {
            path: "mixed".into(),
            format: FileFormat::Parquet,
            size_bytes: 0,
            modified_at: None,
            parquet_metadata: None,
            csv_metadata: None,
        };
        let execution = dataprof::ExecutionMetadata::new(1 + marked.len(), 2, 0);
        let evidence = analyzer.finish(true).unwrap().1;
        let report = evidence.report(source, execution, &options, None);
        let Some(dataprof::ProfileGroups::Complete { items, .. }) = &report.groups else {
            panic!("expected every group");
        };
        let value = &items[0].column_profiles[1];
        assert_eq!(value.data_type, dataprof::DataType::Integer, "{marked:?}");
        assert_eq!(value.null_count, 1, "{marked:?}");
    }
}
