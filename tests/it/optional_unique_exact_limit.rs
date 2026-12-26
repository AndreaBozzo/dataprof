//! Best-effort exact distinct limits (`optional_unique_count_exact_limits`)
//! used by `python -m dataprof.check` for named `unique_columns` (#1673).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write as _;

use dataprof::{CheckStatus, NotEvaluated, ProfileReport, Profiler, QualityPolicy};
use tempfile::NamedTempFile;

fn write_temp(suffix: &str, contents: impl AsRef<[u8]>) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    file.write_all(contents.as_ref()).unwrap();
    file.flush().unwrap();
    file
}

fn limits(entries: &[(&str, usize)]) -> BTreeMap<String, usize> {
    entries
        .iter()
        .map(|(name, limit)| ((*name).to_owned(), *limit))
        .collect()
}

fn recorded_limits(report: &ProfileReport) -> &BTreeMap<String, usize> {
    &report
        .analysis_settings
        .as_ref()
        .expect("analysis_settings recorded")
        .unique_count_exact_limits
}

#[test]
fn optional_limit_applies_to_present_columns_and_skips_absent_excluded_and_nested() {
    let mut csv = String::from("id,label\n");
    for i in 0..40 {
        writeln!(&mut csv, "O{i},L{i}").unwrap();
    }
    let csv_file = write_temp(".csv", &csv);

    let json_rows: Vec<String> = (0..40)
        .map(|i| format!(r#"{{"id":"O{i}","label":"L{i}","meta":{{"k":{i}}}}}"#))
        .collect();
    let json_file = write_temp(".json", format!("[{}]", json_rows.join(",")));
    let jsonl_file = write_temp(".jsonl", format!("{{}}\n{}\n", json_rows.join("\n")));

    let mut paths: Vec<(&str, &std::path::Path, bool)> = vec![
        ("csv", csv_file.path(), false),
        ("json", json_file.path(), true),
        ("jsonl", jsonl_file.path(), true),
    ];

    #[cfg(feature = "parquet")]
    let _parquet_guard = {
        use std::sync::Arc;

        use arrow::array::{Int64Array, StringArray, StructArray};
        use arrow::datatypes::{DataType, Field};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        let id = StringArray::from_iter_values((0..40).map(|i| format!("O{i}")));
        let label = StringArray::from_iter_values((0..40).map(|i| format!("L{i}")));
        let meta = StructArray::from(vec![(
            Arc::new(Field::new("k", DataType::Int64, false)),
            Arc::new(Int64Array::from_iter_values(0..40)) as arrow::array::ArrayRef,
        )]);
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(id) as arrow::array::ArrayRef),
            ("label", Arc::new(label) as arrow::array::ArrayRef),
            ("meta", Arc::new(meta) as arrow::array::ArrayRef),
        ])
        .unwrap();
        let parquet = NamedTempFile::with_suffix(".parquet").unwrap();
        let mut writer =
            ArrowWriter::try_new(parquet.reopen().unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        parquet
    };
    #[cfg(feature = "parquet")]
    paths.push(("parquet", _parquet_guard.path(), true));

    for (route, path, has_nested) in paths {
        // Optional limit lower than 40 forces an approximate count on `id`, proving
        // the optional limit actually reached the column estimator; absent and
        // nested columns neither error nor appear in analysis_settings.
        let low = Profiler::new()
            .optional_unique_count_exact_limits(limits(&[
                ("id", 10),
                ("missing", 10),
                ("meta", 10),
                ("meta.k", 10),
            ]))
            .analyze_file(path)
            .unwrap_or_else(|e| panic!("{route}: unexpected error: {e}"));
        let id_col = low.column_profiles.iter().find(|c| c.name == "id").unwrap();
        assert_eq!(id_col.unique_count_is_approximate, Some(true), "{route}");
        assert_eq!(recorded_limits(&low), &limits(&[("id", 10)]), "{route}");

        // Excluded column: no error, not recorded, gate ends column_not_profiled.
        let excluded = Profiler::new()
            .columns(vec!["label".into()])
            .optional_unique_count_exact_limits(limits(&[("id", 100)]))
            .analyze_file(path)
            .unwrap_or_else(|e| panic!("{route} excluded: unexpected error: {e}"));
        assert!(recorded_limits(&excluded).is_empty(), "{route} excluded");
        let gate = QualityPolicy::new()
            .unique_columns(["id"])
            .evaluate(&excluded)
            .unwrap();
        assert_eq!(
            gate.checks[0].status,
            CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled),
            "{route} excluded"
        );

        if has_nested {
            let nested_gate = QualityPolicy::new()
                .unique_columns(["meta"])
                .evaluate(&low)
                .unwrap();
            assert_eq!(
                nested_gate.checks[0].status,
                CheckStatus::NotEvaluated(NotEvaluated::NotAssessed),
                "{route} nested"
            );
        }
    }
}

#[test]
fn explicit_limit_wins_over_optional_in_both_directions() {
    let mut csv = String::from("id\n");
    for i in 0..40 {
        writeln!(&mut csv, "O{i}").unwrap();
    }
    let csv_file = write_temp(".csv", &csv);

    // Explicit smaller than optional: spills at 10 despite optional 100.
    let smaller = Profiler::new()
        .unique_count_exact_limits(limits(&[("id", 10)]))
        .optional_unique_count_exact_limits(limits(&[("id", 100)]))
        .analyze_file(csv_file.path())
        .unwrap();
    assert_eq!(
        smaller.column_profiles[0].unique_count_is_approximate,
        Some(true)
    );
    assert_eq!(recorded_limits(&smaller), &limits(&[("id", 10)]));

    // Explicit larger than optional: exact up to 100 despite optional 10.
    let larger = Profiler::new()
        .unique_count_exact_limits(limits(&[("id", 100)]))
        .optional_unique_count_exact_limits(limits(&[("id", 10)]))
        .analyze_file(csv_file.path())
        .unwrap();
    assert_eq!(
        larger.column_profiles[0].unique_count_is_approximate,
        Some(false)
    );
    assert_eq!(larger.column_profiles[0].unique_count, Some(40));
    assert_eq!(recorded_limits(&larger), &limits(&[("id", 100)]));

    // Explicit absent column still errors even alongside valid optional limits.
    let err = Profiler::new()
        .unique_count_exact_limits(limits(&[("missing", 10)]))
        .optional_unique_count_exact_limits(limits(&[("id", 100)]))
        .analyze_file(csv_file.path())
        .unwrap_err()
        .to_string();
    assert!(err.contains("absent from the source"), "{err}");
}

#[test]
fn optional_limit_applies_to_the_table_and_not_to_its_groups() {
    let rows = dataprof::GROUP_EXACT_DISTINCT_LIMIT + 1;
    let mut csv = String::from("region,id\n");
    let mut jsonl = String::new();
    for i in 0..rows {
        writeln!(&mut csv, "EMEA,O{i}").unwrap();
        writeln!(&mut jsonl, r#"{{"region":"EMEA","id":"O{i}"}}"#).unwrap();
    }
    let csv_file = write_temp(".csv", &csv);
    let jsonl_file = write_temp(".jsonl", &jsonl);
    let mut paths = vec![("csv", csv_file.path()), ("jsonl", jsonl_file.path())];

    #[cfg(feature = "parquet")]
    let parquet_file = {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use std::sync::Arc;

        let region = StringArray::from_iter_values((0..rows).map(|_| "EMEA"));
        let id = StringArray::from_iter_values((0..rows).map(|i| format!("O{i}")));
        let batch = RecordBatch::try_from_iter([
            ("region", Arc::new(region) as ArrayRef),
            ("id", Arc::new(id) as ArrayRef),
        ])
        .unwrap();
        let file = NamedTempFile::with_suffix(".parquet").unwrap();
        let mut writer =
            ArrowWriter::try_new(file.reopen().unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        file
    };
    #[cfg(feature = "parquet")]
    paths.push(("parquet", parquet_file.path()));

    let group_is_approximate = |report: &ProfileReport| {
        let Some(dataprof::ProfileGroups::Complete { items, .. }) = &report.groups else {
            panic!("groups complete");
        };
        let id = items[0]
            .column_profiles
            .iter()
            .find(|column| column.name == "id")
            .unwrap();
        id.unique_count_is_approximate
    };
    for (route, path) in paths {
        // A limit below the row count makes the table's count approximate, so
        // it reached the table. The larger one leaves the group's cap alone.
        for (limit, table) in [(10, Some(true)), (rows, Some(false))] {
            let report = Profiler::new()
                .group_by("region")
                .optional_unique_count_exact_limits(limits(&[("id", limit)]))
                .analyze_file(path)
                .unwrap();
            let id = report
                .column_profiles
                .iter()
                .find(|c| c.name == "id")
                .unwrap();
            assert_eq!(id.unique_count_is_approximate, table, "{route} {limit}");
            assert_eq!(group_is_approximate(&report), Some(true), "{route} {limit}");
        }
        // An explicit limit still reaches both.
        let explicit = Profiler::new()
            .group_by("region")
            .unique_count_exact_limits(limits(&[("id", rows)]))
            .analyze_file(path)
            .unwrap();
        assert_eq!(group_is_approximate(&explicit), Some(false), "{route}");
    }
}

#[test]
fn policy_unique_column_names_holds_the_table_rule_only() {
    let policy = QualityPolicy::new()
        .unique_columns(["order_id"])
        .unique_keys([vec!["country", "year"], vec!["single_group"]])
        .groups(dataprof::GroupPolicy::new(
            QualityPolicy::new().unique_columns(["line_id"]),
        ));
    assert_eq!(
        policy.unique_column_names().collect::<Vec<_>>(),
        ["order_id"]
    );
}
