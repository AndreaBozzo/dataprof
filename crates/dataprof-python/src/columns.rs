//! Dicts and lists of records arrive as named columns of optional strings.
//! The Python adapter supplies the source shape and original cell kinds.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use dataprof::{DataFrameLibrary, DataSource};
use dataprof_core::ingested::{CellKind, IngestedCell, MissingReason};

use super::config::PyProfilerConfig;
use super::types::PyProfileReport;

/// One column as handed over from Python: a name, its cells (`None` for null),
/// the ascending row indices of the cells that were a dict or a list, and
/// those of the cells that were a typed scalar (a boolean or temporal value).
///
/// A container reaches Rust as its JSON text, which on its own is
/// indistinguishable from a string that happens to hold JSON. The indices keep
/// the difference, so a column of containers is reported as the typed paths
/// report it (#637).
pub type PyColumn = (String, Vec<Option<String>>, Vec<usize>, Vec<usize>);

/// Profile named columns of optional strings.
///
/// Python `None` and values matching the column's null rule are null.
/// The scan samples up to 10,000 present values per column for distribution
/// statistics and sampled quality checks.
///
/// `row_count` states how many rows the source held. It is only needed when
/// `columns` is empty and the source still had rows -- JSON records with no
/// fields, which the file scanner counts as rows against no columns. When
/// columns are present their cell count already carries the row count, and a
/// `row_count` that disagrees with it is rejected rather than silently ignored.
///
/// A column whose every non-null cell within the analyzed rows is a container
/// is profiled as `nested`: its counts, and nothing measured on the JSON text.
///
/// Raises `ValueError` when the columns do not all have the same length, or
/// when a column's container indices are not ascending row indices.
#[pyfunction]
#[pyo3(signature = (columns, name = "dataframe".to_string(), max_rows = None, config = None, row_count = None, columns_declared = true))]
pub fn profile_columns(
    py: Python<'_>,
    columns: Vec<PyColumn>,
    name: String,
    max_rows: Option<usize>,
    config: Option<&PyProfilerConfig>,
    row_count: Option<usize>,
    columns_declared: bool,
) -> PyResult<PyProfileReport> {
    // This function is reachable from Python without going through `dp.profile`,
    // so ragged input must raise rather than panic across the FFI boundary --
    // and a short first column must not silently truncate the rest.
    let source_rows = match columns.first() {
        Some((_, cells, _, _)) => cells.len(),
        // No columns: the cells cannot carry a row count, so the caller states it.
        None => row_count.unwrap_or(0),
    };
    if let Some((name, cells, _, _)) = columns.iter().find(|(_, c, _, _)| c.len() != source_rows) {
        return Err(PyValueError::new_err(format!(
            "profile_columns: every column must have the same number of cells; \
             column {name:?} has {}, expected {source_rows}",
            cells.len()
        )));
    }
    let invalid_rows = |rows: &[usize]| {
        !rows.windows(2).all(|pair| pair[0] < pair[1])
            || rows.last().is_some_and(|&last| last >= source_rows)
    };
    if let Some((name, _, _, _)) = columns
        .iter()
        .find(|(_, _, containers, _)| invalid_rows(containers))
    {
        return Err(PyValueError::new_err(format!(
            "profile_columns: column {name:?} lists container cells that are not \
             ascending row indices below {source_rows}"
        )));
    }
    if let Some((name, _, _, _)) = columns
        .iter()
        .find(|(_, _, _, scalars)| invalid_rows(scalars))
    {
        return Err(PyValueError::new_err(format!(
            "profile_columns: column {name:?} lists typed scalar cells that are not \
             ascending row indices below {source_rows}"
        )));
    }
    if let Some(stated) = row_count
        && !columns.is_empty()
        && stated != source_rows
    {
        return Err(PyValueError::new_err(format!(
            "profile_columns: row_count is {stated} but the columns hold {source_rows} cells each"
        )));
    }

    // Backstop: the Python transport wrappers reject collisions with a precise
    // source label, but this entry is reachable directly, so keep the invariant
    // (one profile per name, never merged or shadowed) enforced here too.
    let column_names: Vec<String> = columns.iter().map(|(n, _, _, _)| n.clone()).collect();
    dataprof::validate_unique_column_names(&column_names, "columns")
        .map_err(|e| PyValueError::new_err(e.to_string()))?;

    // Source metadata describes the whole materialised input, not just the
    // columns selected for analysis. Capture it before projection filters the
    // owned transport vector.
    let source_memory_bytes: u64 = columns
        .iter()
        .flat_map(|(_, cells, _, _)| cells.iter())
        .flatten()
        .map(|value| value.len() as u64)
        .sum();

    let profiler = config.cloned().unwrap_or_default().batch_profiler(max_rows);
    py.detach(move || {
        profiler.analyze_rows(
            column_names,
            columns,
            source_rows,
            python_cell,
            |row_count, column_count| DataSource::DataFrame {
                name,
                source_library: DataFrameLibrary::Custom("python".to_string()),
                row_count,
                column_count,
                memory_bytes: Some(source_memory_bytes),
                columns_declared: Some(columns_declared),
            },
        )
    })
    .map(PyProfileReport::new)
    .map_err(|error| super::errors::analysis_error_to_py(&error))
}

/// A Python boolean or temporal value arrives rendered as text; its kind keeps
/// a text null vocabulary off it, as on a typed Arrow column. The kind matters
/// only to that vocabulary, so one marker serves both.
fn python_cell(column: &mut PyColumn, row: usize) -> IngestedCell<'_> {
    let (_, cells, containers, scalars) = column;
    if row > 0 {
        cells[row - 1] = None;
    }
    let is_container = containers.binary_search(&row).is_ok();
    match cells[row].as_deref() {
        None if is_container => IngestedCell::Missing(MissingReason::NullContainer),
        None => IngestedCell::null(),
        Some(value) if is_container => IngestedCell::container(value),
        Some(value) if scalars.binary_search(&row).is_ok() => {
            IngestedCell::present(value, CellKind::OtherScalar)
        }
        Some(value) => IngestedCell::present_text(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dataprof::AnalysisOptions;
    use dataprof_runtime::{StreamingColumnCollection, scan::Scan};

    fn scan_columns(
        mut columns: Vec<PyColumn>,
        rows: usize,
        options: &AnalysisOptions,
    ) -> StreamingColumnCollection {
        let names: Vec<_> = columns.iter().map(|column| column.0.clone()).collect();
        let mut collection = StreamingColumnCollection::from_options(options);
        collection.init_columns(&names);
        let mut scan = Scan::new(None);
        for row in 0..rows {
            scan.row(
                &mut collection,
                &names,
                columns.iter_mut().map(|c| python_cell(c, row)),
            );
        }
        collection
    }

    #[test]
    fn python_columns_keep_none_distinct_from_empty_and_null_text() {
        let columns: Vec<PyColumn> = vec![(
            "v".to_string(),
            vec![
                None,
                Some(String::new()),
                Some(" ".to_string()),
                Some("NA".to_string()),
                Some("null".to_string()),
                Some("ok".to_string()),
            ],
            vec![],
            vec![],
        )];
        let options = AnalysisOptions::default().with_unique_keys(vec![vec!["v".into()]]);
        let analyzed = scan_columns(columns.clone(), 6, &options);

        // Only the Python `None` (or float NaN mapped to `None`) is missing at
        // ingestion; explicit `""`, `" "`, `"NA"`, `"null"`, and `"ok"` are all
        // present before text null matching runs.
        assert_eq!(analyzed.get_column_stats("v").unwrap().missing_count(), 1);
        let typed = analyzed
            .typed_row_completeness_summary()
            .expect("typed completeness tracked");
        assert_eq!((typed.complete_rows, typed.rows_checked), (5, 6));

        // Default report semantics remain unchanged.
        let analyzed = analyzed.finish_with_options(&options).unwrap();
        let default = analyzed
            .row_completeness
            .expect("default completeness tracked");
        assert_eq!((default.complete_rows, default.rows_checked), (1, 6));
        assert_eq!(analyzed.profiles[0].total_count, 6);
        assert_eq!(analyzed.profiles[0].null_count, 5);

        let keys = analyzed.composite_keys;
        assert_eq!(keys[0].rows_counted, 1);
        assert_eq!(keys[0].rows_skipped_all_null, 5);

        let options = options.with_null_values(dataprof::NullValues::typed_only());
        let retained = scan_columns(columns, 6, &options)
            .finish_with_options(&options)
            .unwrap();
        assert_eq!(retained.profiles[0].null_count, 1);
        assert_eq!(retained.row_completeness.unwrap().complete_rows, 5);
        assert_eq!(retained.composite_keys[0].rows_counted, 5);
        assert_eq!(retained.row_duplicates.unwrap().duplicate_rows, 0);
        assert_eq!(retained.lexical_tallies["v"].values_checked(), 5);
        assert_eq!(retained.samples["v"], ["", " ", "NA", "null", "ok"]);
    }

    #[test]
    fn null_container_marker_rejects_keys_without_making_the_column_nested() {
        let columns = vec![(
            "v".into(),
            vec![None, Some("plain".into())],
            vec![0],
            vec![],
        )];
        let options = AnalysisOptions::default().with_unique_keys(vec![vec!["v".into()]]);
        let scanned = scan_columns(columns, 2, &options);
        assert!(scanned.composite_key_summaries().is_err());
        let state = scanned.get_column_state("v").unwrap();
        assert_eq!(state.container_count(), 0);
        assert_eq!(state.null_count(), 1);
        assert!(state.fingerprint().is_some());
    }

    #[test]
    fn temporal_pairs_skip_a_container_even_when_its_text_parses() {
        let columns = vec![
            (
                "start".into(),
                vec![Some("2024-01-03".into()), Some("2024-01-01".into())],
                vec![0],
                vec![],
            ),
            (
                "end".into(),
                vec![Some("2024-01-02".into()); 2],
                vec![],
                vec![],
            ),
        ];
        let scanned = scan_columns(columns, 2, &AnalysisOptions::default());
        let pairs = scanned.timeliness_tallies().pairs;
        let counts = &pairs[&("start".into(), "end".into())];
        assert_eq!(counts.pairs_checked, 1);
        assert_eq!(counts.violations, [[0; 2]; 2]);
    }

    #[test]
    fn marked_none_still_signs_as_an_empty_container() {
        // A container marker on `None` signed like a marked `""` before typed
        // nulls, so these two rows were duplicates; they still are.
        let columns: Vec<PyColumn> = vec![
            (
                "v".to_string(),
                vec![None, Some(String::new())],
                vec![0, 1],
                vec![],
            ),
            (
                "id".to_string(),
                vec![Some("x".to_string()), Some("x".to_string())],
                vec![],
                vec![],
            ),
        ];
        let analyzed = scan_columns(columns, 2, &AnalysisOptions::default());

        let duplicates = analyzed
            .row_duplicate_summary()
            .expect("duplicates tracked");
        assert_eq!(duplicates.duplicate_rows, 1);
        assert_eq!(analyzed.get_column_stats("v").unwrap().missing_count(), 1);
    }
}
