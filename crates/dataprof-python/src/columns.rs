//! Native profiling of columnar Python data, with no third-party dependency.
//!
//! `dict`, list-of-dicts, and decoded byte buffers all reduce to "named columns
//! of optional strings". Routing them through this module keeps the base wheel's
//! promise -- ad-hoc inputs profile with zero Python dependencies -- and makes
//! the result independent of whether pandas happens to be installed.

use std::collections::HashSet;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use dataprof::{
    AnalysisOptions, ColumnProfile, CsvSourceMetadata, DataFrameLibrary, DataSource,
    DelimiterDetection, ExecutionMetadata, FileFormat, IsoQualityConfig, MetricPack,
    TruncationReason,
};
use dataprof_core::ingested::{CellKind, IngestedCell};
use dataprof_metrics::stats::canonical_value::ColumnFingerprint;
use dataprof_metrics::{
    ColumnProfileInput, DateTimeAccumulator, RowCompletenessSummary, RowDuplicateSummary,
    build_column_profile, nested_column_profile,
};
use dataprof_runtime::{
    LexicalTally, ReportAssembler, RowCompletenessTracker, RowSignature, RowUniquenessTracker,
    TemporalPairTracker, TimelinessTallies, TimelinessWindow,
};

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
/// A cell is null when Python handed us `None` *or* when it is a null-like token
/// (see `dataprof_core::is_null_like_token`), which is the same rule the Arrow
/// string path and the CSV engine apply. Nulls take no part in statistics, uniqueness, or inference.
///
/// Column order is preserved as given, so reports over the same input are
/// byte-identical across processes.
///
/// `row_count` states how many rows the source held. It is only needed when
/// `columns` is empty and the source still had rows -- JSON records with no
/// fields, which the file scanner counts as rows against no columns. When
/// columns are present their cell count already carries the row count, and a
/// `row_count` that disagrees with it is rejected rather than silently ignored.
///
/// `source_bytes` is the length of the original buffer, required when
/// `source_type` is `"bytes"`: the decoded cells are a different size from the
/// bytes they came out of, so the caller is the only one who knows it.
///
/// A column whose every non-null cell within the analyzed rows is a container
/// is profiled as `nested`: its counts, and nothing measured on the JSON text.
///
/// Raises `ValueError` when the columns do not all have the same length, or
/// when a column's container indices are not ascending row indices.
// One flat parameter per Python keyword argument: the pyo3 signature is the
// call surface, so grouping them into a struct would only move the list into
// `#[derive(FromPyObject)]`. Same reasoning as `PyProfilerConfig::new`.
#[allow(clippy::too_many_arguments)]
#[pyfunction]
#[pyo3(signature = (columns, name = "dataframe".to_string(), max_rows = None, config = None, error_count = 0, row_count = None, source_type = "dataframe".to_string(), source_format = None, source_bytes = None, csv_source = None, columns_declared = true))]
pub fn profile_columns(
    py: Python<'_>,
    mut columns: Vec<PyColumn>,
    name: String,
    max_rows: Option<usize>,
    config: Option<&PyProfilerConfig>,
    error_count: usize,
    row_count: Option<usize>,
    source_type: String,
    source_format: Option<String>,
    source_bytes: Option<u64>,
    csv_source: Option<CsvSourceArg>,
    columns_declared: bool,
) -> PyResult<PyProfileReport> {
    let start = std::time::Instant::now();

    let options = config
        .map(PyProfilerConfig::analysis_options)
        .unwrap_or_default();
    let resolved_packs = options.effective_metric_packs();
    let packs = resolved_packs.as_deref();
    let include_quality = MetricPack::include_quality(packs);
    let semantic_hints = options.semantic_hints().clone();

    let effective_max_rows =
        max_rows.or_else(|| config.and_then(|c| c.max_rows.map(|v| v as usize)));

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

    if let Some(indices) = options
        .column_indices(&column_names)
        .map_err(|error| PyValueError::new_err(error.to_string()))?
    {
        let selected = indices.into_iter().collect::<HashSet<_>>();
        columns = columns
            .into_iter()
            .enumerate()
            .filter_map(|(index, column)| selected.contains(&index).then_some(column))
            .collect();
    }

    let num_rows = effective_max_rows
        .map(|cap| cap.min(source_rows))
        .unwrap_or(source_rows);
    let truncated = num_rows < source_rows;
    let num_cols = columns.len();

    // Analysis is pure Rust over owned data, so the GIL buys us nothing here.
    let analyzed = py.detach(|| analyze_python_columns(columns, num_rows, &options));
    let AnalyzedColumns {
        profiles: column_profiles,
        samples: sample_columns,
        tallies: lexical_tallies,
        timeliness: timeliness_tallies,
        row_duplicates,
        row_completeness,
        composite_keys,
        ..
    } = analyzed;

    let mut exec = ExecutionMetadata::new(num_rows, num_cols, start.elapsed().as_millis())
        .with_engine("columnar")
        // Malformed records skipped upstream (e.g. tolerant JSONL byte parsing)
        // are reported here so a partial profile is distinguishable from a clean one.
        .with_error_count(error_count);
    if truncated {
        exec = exec.with_truncation(TruncationReason::MaxRows(
            effective_max_rows.unwrap_or(0) as u64
        ));
    }

    let data_source = if source_type == "bytes" {
        let format = match source_format.as_deref() {
            Some("csv") => FileFormat::Csv,
            Some("json") => FileFormat::Json,
            Some("jsonl") => FileFormat::Jsonl,
            Some("parquet") => FileFormat::Parquet,
            other => FileFormat::Unknown(other.unwrap_or_default().to_string()),
        };
        // `memory_bytes` is the decoded cells added up, which is not the size of
        // the buffer they were parsed from -- delimiters, quoting and encoding
        // all move it, and for Parquet it is off by the compression ratio.
        // Reporting it as the buffer size would be a plausible wrong number.
        let size_bytes = source_bytes.ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err(
                "source_type='bytes' requires source_bytes, the length of the original buffer",
            )
        })?;
        DataSource::Bytes {
            name,
            format,
            size_bytes,
            csv_metadata: csv_source
                .map(csv_source_metadata)
                .transpose()?
                .map(|metadata| {
                    metadata.with_encoding(config.and_then(|config| config.csv_encoding))
                }),
        }
    } else {
        DataSource::DataFrame {
            name,
            source_library: DataFrameLibrary::Custom("python".to_string()),
            row_count: num_rows,
            column_count: num_cols,
            memory_bytes: Some(source_memory_bytes),
            columns_declared: Some(columns_declared),
        }
    };

    let mut assembler = ReportAssembler::new(data_source, exec)
        .columns(column_profiles)
        .with_row_duplicates(row_duplicates)
        .with_composite_keys(
            composite_keys.map_err(|error| PyValueError::new_err(error.to_string()))?,
        )
        .with_row_completeness(row_completeness)
        .with_analysis_options(&options);

    if include_quality {
        assembler = assembler
            .with_quality_data(sample_columns)
            .with_lexical_tallies(lexical_tallies)
            .with_timeliness_tallies(timeliness_tallies);
    }

    let report = assembler.build();
    super::errors::validate_report_hints(&report, &semantic_hints, include_quality)?;

    Ok(PyProfileReport::new(report))
}

/// How Python-decoded CSV bytes were split: the delimiter, with
/// `(header_fields, runner_up, unlisted_delimiter)` from detection when the
/// delimiter was not set explicitly.
type CsvSourceArg = (String, Option<(usize, Option<String>, Option<String>)>);

/// The CSV source metadata of Python-decoded CSV bytes.
fn csv_source_metadata((delimiter, detection): CsvSourceArg) -> PyResult<CsvSourceMetadata> {
    let byte = |text: &str| match text.as_bytes() {
        [byte] => Ok(*byte),
        _ => Err(PyValueError::new_err(format!(
            "csv_source delimiter must be one ASCII character, got {text:?}"
        ))),
    };
    Ok(match detection {
        // Python's csv reader splits on one character, not one byte, so a
        // configured `§` is recorded as itself (#1215 review).
        None => {
            let mut chars = delimiter.chars();
            match (chars.next(), chars.next()) {
                (Some(character), None) => CsvSourceMetadata::configured_char(character),
                _ => {
                    return Err(PyValueError::new_err(format!(
                        "csv_source delimiter must be one character, got {delimiter:?}"
                    )));
                }
            }
        }
        // Detection only chooses an ASCII candidate.
        Some((header_fields, runner_up, unlisted)) => CsvSourceMetadata::detected(
            DelimiterDetection::new(
                byte(&delimiter)?,
                header_fields,
                runner_up.as_deref().map(byte).transpose()?,
            )
            .with_unlisted_delimiter(unlisted.as_deref().map(byte).transpose()?),
        ),
    })
}

/// A Python boolean or temporal value arrives rendered as text; its kind keeps
/// a text null vocabulary off it, as on a typed Arrow column. The kind matters
/// only to that vocabulary, so one marker serves both.
fn python_cell(raw: Option<&str>, is_container: bool, is_scalar: bool) -> IngestedCell<'_> {
    match raw {
        None => IngestedCell::null(),
        Some(value) if is_container => IngestedCell::container(value),
        Some(value) if is_scalar => IngestedCell::present(value, CellKind::OtherScalar),
        Some(value) => IngestedCell::present_text(value),
    }
}

struct AnalyzedColumns {
    profiles: Vec<ColumnProfile>,
    samples: std::collections::HashMap<String, Vec<String>>,
    tallies: std::collections::HashMap<String, LexicalTally>,
    timeliness: TimelinessTallies,
    row_duplicates: Option<RowDuplicateSummary>,
    row_completeness: Option<RowCompletenessSummary>,
    #[cfg_attr(not(test), allow(dead_code))]
    typed_row_completeness: Option<RowCompletenessSummary>,
    #[cfg_attr(not(test), allow(dead_code))]
    column_missing_counts: std::collections::HashMap<String, usize>,
    composite_keys: Result<Vec<dataprof_runtime::CompositeKeySummary>, dataprof::DataProfilerError>,
}

fn analyze_python_columns(
    mut columns: Vec<PyColumn>,
    num_rows: usize,
    options: &AnalysisOptions,
) -> AnalyzedColumns {
    let resolved_packs = options.effective_metric_packs();
    let packs = resolved_packs.as_deref();
    let skip_statistics = !MetricPack::include_statistics(packs);
    let skip_patterns = !MetricPack::include_patterns(packs);
    let include_quality = MetricPack::include_quality(packs);
    let locale = options.locale();
    let semantic_hints = options.semantic_hints();

    let num_cols = columns.len();
    let mut profiles = Vec::with_capacity(num_cols);
    let mut samples = std::collections::HashMap::new();
    let mut tallies = std::collections::HashMap::new();
    let mut date_accumulators = std::collections::HashMap::new();
    let mut column_missing_counts = std::collections::HashMap::with_capacity(num_cols);
    let (timeliness_window, timeliness_clock_mode) =
        TimelinessWindow::from_config(&IsoQualityConfig::default(), options.reference_date());

    // Full-stream duplicate-row tracking over the row-aligned input, through
    // the same `RowSignature` encoding the file engines use, keeping the
    // original `Option` distinct from an explicit empty string `""`.
    let mut row_tracker =
        RowUniquenessTracker::with_exact_limit(options.duplicate_rows_exact_limit());
    let mut completeness_tracker = RowCompletenessTracker::default();
    let mut typed_completeness_tracker = RowCompletenessTracker::default();
    let mut key_tracker = dataprof_runtime::CompositeKeyTracker::new(options);
    let mut temporal_pairs = TemporalPairTracker::new(&semantic_hints.temporal_pairs);
    let projected_names: Vec<String> = columns.iter().map(|(n, _, _, _)| n.clone()).collect();
    temporal_pairs.register_columns(&projected_names);
    let mut missing_counts = vec![0; num_cols];
    let matchers: Vec<_> = projected_names
        .iter()
        .map(|name| options.null_values().for_column(name))
        .collect();
    if num_cols > 0 {
        for row_index in 0..num_rows {
            let mut row_signature = RowSignature::default();
            let mut row_has_null = false;
            let mut row_has_missing = false;
            for (i, (name, cells, containers, scalars)) in columns.iter_mut().enumerate() {
                // Validated above as ascending, so a binary search holds.
                let is_container = containers.binary_search(&row_index).is_ok();
                let is_scalar = scalars.binary_search(&row_index).is_ok();
                let cell = python_cell(cells[row_index].as_deref(), is_container, is_scalar);
                let present = matchers[i].as_present(cell);
                row_has_missing |= cell.is_missing();
                row_has_null |= present.is_none();
                missing_counts[i] += usize::from(cell.is_missing());
                if is_container {
                    // A marker on None historically signs as an empty container.
                    row_signature.push_container_field(cell.as_present().unwrap_or(""));
                    key_tracker.unsupported_field(name);
                } else {
                    row_signature.push_cell(cell, present.is_some());
                    if key_tracker.is_enabled() {
                        key_tracker.present_text_field(name, present, false);
                    }
                }
                if temporal_pairs.is_enabled() {
                    temporal_pairs.record_present_text(name, present.filter(|_| !is_container));
                }
                // Sign the original cell first, then reuse the owned strings
                // for the column calculations and quality sample.
                if present.is_none() {
                    cells[row_index] = None;
                }
            }
            row_tracker.observe(row_signature.finish());
            completeness_tracker.observe(row_has_null);
            typed_completeness_tracker.observe(row_has_missing);
            key_tracker.finish_row();
            temporal_pairs.finish_row();
        }
    }

    for ((ref col_name, cells, containers, _), missing_count) in
        columns.into_iter().zip(missing_counts)
    {
        column_missing_counts.insert(col_name.clone(), missing_count);

        // Counted against the same null rule as `present`, so a container
        // index on a null cell cannot make a column look fully nested.
        let analyzed_containers = containers
            .iter()
            .take_while(|&&row| row < num_rows)
            .filter(|&&row| cells[row].is_some())
            .count();
        let present: Vec<_> = cells.into_iter().take(num_rows).flatten().collect();
        let null_count = num_rows - present.len();
        if analyzed_containers > 0 && analyzed_containers == present.len() {
            profiles.push(nested_column_profile(
                col_name.clone(),
                num_rows,
                null_count,
            ));
            if include_quality {
                samples.insert(col_name.clone(), Vec::new());
                date_accumulators.insert(
                    col_name.clone(),
                    DateTimeAccumulator::with_timeliness_window(timeliness_window),
                );
            }
            continue;
        }
        let (unique_count, approximate, lower_bound) =
            dataprof_metrics::CardinalityEstimator::count_materialized(
                present.iter().map(String::as_str),
                options.unique_count_exact_limit(col_name),
            );
        let mut lexical = LexicalTally::new();
        let mut date_acc = DateTimeAccumulator::with_timeliness_window(timeliness_window);
        let mut fingerprint = ColumnFingerprint::default();
        for value in &present {
            let class = Some(lexical.record_present(value));
            date_acc.update_present(value);
            if analyzed_containers == 0 {
                fingerprint.update_classified_text(value, class);
            }
        }

        let data_type = if semantic_hints.is_identifier_column(col_name) {
            dataprof::DataType::Identifier
        } else {
            lexical.data_type()
        };

        let profile = build_column_profile(
            ColumnProfileInput {
                name: col_name.clone(),
                data_type,
                total_count: num_rows,
                null_count,
                unique_count: Some(unique_count),
                unique_count_is_approximate: Some(approximate),
                unique_count_lower_bound: lower_bound,
                sample_values: &present,
                text_lengths: None,
                boolean_counts: None,
                skip_statistics,
                skip_patterns,
                locale,
                // `present` is the full column, so the sample-derived stats
                // are already exact.
                exact_numeric: None,
                exact_date_matches: Some(lexical.temporal_match_count()),
                exact_dates: Some(&date_acc),
                exact_lexical: Some(&lexical),
                decimal_values: false,
            }
            .with_fingerprint(
                (analyzed_containers == 0)
                    .then(|| fingerprint.finish(num_rows, null_count))
                    .flatten(),
            ),
        );
        profiles.push(profile);

        if include_quality {
            samples.insert(col_name.clone(), present);
            tallies.insert(col_name.clone(), lexical);
            date_accumulators.insert(col_name.clone(), date_acc);
        }
    }

    let timeliness = TimelinessTallies {
        columns: date_accumulators,
        pairs: temporal_pairs.finish(),
        clock_mode: timeliness_clock_mode,
        window: timeliness_window,
    };

    AnalyzedColumns {
        profiles,
        samples,
        tallies,
        timeliness,
        row_duplicates: row_tracker.summary(),
        row_completeness: completeness_tracker.summary(),
        typed_row_completeness: typed_completeness_tracker.summary(),
        column_missing_counts,
        composite_keys: key_tracker.summaries(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let analyzed = analyze_python_columns(columns.clone(), 6, &options);

        // Only the Python `None` (or float NaN mapped to `None`) is missing at
        // ingestion; explicit `""`, `" "`, `"NA"`, `"null"`, and `"ok"` are all
        // present before text null matching runs.
        assert_eq!(analyzed.column_missing_counts.get("v"), Some(&1));
        let typed = analyzed
            .typed_row_completeness
            .expect("typed completeness tracked");
        assert_eq!((typed.complete_rows, typed.rows_checked), (5, 6));

        // Default report semantics remain unchanged.
        let default = analyzed
            .row_completeness
            .expect("default completeness tracked");
        assert_eq!((default.complete_rows, default.rows_checked), (1, 6));
        assert_eq!(analyzed.profiles[0].total_count, 6);
        assert_eq!(analyzed.profiles[0].null_count, 5);

        let keys = analyzed.composite_keys.expect("composite keys");
        assert_eq!(keys[0].rows_counted, 1);
        assert_eq!(keys[0].rows_skipped_all_null, 5);

        let options = options.with_null_values(dataprof::NullValues::typed_only());
        let retained = analyze_python_columns(columns, 6, &options);
        assert_eq!(retained.profiles[0].null_count, 1);
        assert_eq!(retained.row_completeness.unwrap().complete_rows, 5);
        assert_eq!(retained.composite_keys.unwrap()[0].rows_counted, 5);
        assert_eq!(retained.row_duplicates.unwrap().duplicate_rows, 0);
        assert_eq!(retained.tallies["v"].values_checked(), 5);
        assert_eq!(retained.samples["v"], ["", " ", "NA", "null", "ok"]);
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
        let analyzed = analyze_python_columns(columns, 2, &AnalysisOptions::default());

        let duplicates = analyzed.row_duplicates.expect("duplicates tracked");
        assert_eq!(duplicates.duplicate_rows, 1);
        assert_eq!(analyzed.column_missing_counts.get("v"), Some(&1));
    }
}
