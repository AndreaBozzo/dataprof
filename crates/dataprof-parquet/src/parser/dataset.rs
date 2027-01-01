use super::*;
use arrow::datatypes::{DataType, Field, SchemaRef};
use dataprof_core::content_digest::ContentHasher;
use std::{collections::HashMap, path::PathBuf};

fn invalid(message: impl AsRef<str>) -> DataProfilerError {
    DataProfilerError::invalid_config(
        message.as_ref(),
        "Use a flat dataset of matching .parquet files.",
    )
}

fn part_error(
    path: &Path,
    error: impl std::error::Error + Send + Sync + 'static,
) -> DataProfilerError {
    DataProfilerError::parquet_with_source(format!("{}: {error}", path.display()), error)
}

/// Analyze the direct, visible Parquet files of a directory as one stream.
pub fn analyze_parquet_directory(
    directory: &Path,
    config: &ParquetConfig,
    options: &AnalysisOptions,
) -> Result<ProfileReport, DataProfilerError> {
    let mut paths = Vec::new();
    for entry in directory.read_dir().map_err(|e| part_error(directory, e))? {
        let entry = entry.map_err(|e| part_error(directory, e))?;
        let path = entry.path();
        // Links are followed, as they are for a single file: a download cache
        // can hold every part as a link to a blob.
        if path.is_dir() {
            return Err(invalid(format!(
                "{}: partition directories are not supported",
                path.display()
            )));
        }
        if !entry.file_name().to_string_lossy().starts_with(['.', '_']) {
            paths.push(path);
        }
    }
    analyze(paths, directory.display().to_string(), config, options)
}

/// Analyze explicitly named parts in lexical filename order, breaking ties by path.
pub fn analyze_parquet_parts(
    paths: &[PathBuf],
    config: &ParquetConfig,
    options: &AnalysisOptions,
) -> Result<ProfileReport, DataProfilerError> {
    analyze(paths.to_vec(), "<parquet parts>".into(), config, options)
}

// Arrow field equality includes arbitrary writer metadata. Compare nested
// fields explicitly so their names and nullability still participate.
fn same_field(a: &Field, b: &Field) -> bool {
    a.name() == b.name()
        && a.is_nullable() == b.is_nullable()
        && same_type(a.data_type(), b.data_type())
}

fn same_type(a: &DataType, b: &DataType) -> bool {
    use DataType::*;
    match (a, b) {
        (Struct(x), Struct(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(l, r)| same_field(l, r))
        }
        (List(x), List(y))
        | (LargeList(x), LargeList(y))
        | (ListView(x), ListView(y))
        | (LargeListView(x), LargeListView(y)) => same_field(x, y),
        (FixedSizeList(x, n), FixedSizeList(y, m)) => n == m && same_field(x, y),
        (Map(x, n), Map(y, m)) => n == m && same_field(x, y),
        (Dictionary(k, x), Dictionary(l, y)) => k == l && same_type(x, y),
        _ => a == b,
    }
}

fn check_schema(
    path: &Path,
    expected: &SchemaRef,
    actual: &SchemaRef,
) -> Result<(), DataProfilerError> {
    for index in 0..expected.fields.len().max(actual.fields.len()) {
        let left = expected.fields.get(index);
        let right = actual.fields.get(index);
        if matches!((left, right), (Some(a), Some(b)) if same_field(a, b)) {
            continue;
        }
        let describe = |field: &Field| {
            format!(
                "{:?} ({}, nullable={})",
                field.name(),
                field.data_type(),
                field.is_nullable()
            )
        };
        return Err(invalid(format!(
            "{}: schema mismatch at field {}: expected {}, got {}",
            path.display(),
            index + 1,
            left.map_or_else(|| "<absent>".to_owned(), |f| describe(f)),
            right.map_or_else(|| "<absent>".to_owned(), |f| describe(f)),
        )));
    }
    Ok(())
}

struct Part {
    path: PathBuf,
    size: u64,
    rows: usize,
}

fn open(path: &Path) -> Result<(ParquetRecordBatchReaderBuilder<File>, u64), DataProfilerError> {
    let metadata = path.metadata().map_err(|e| part_error(path, e))?;
    if !metadata.is_file()
        || path
            .extension()
            .is_none_or(|ext| !ext.eq_ignore_ascii_case("parquet"))
    {
        return Err(invalid(format!(
            "{}: expected a regular .parquet file",
            path.display()
        )));
    }
    let file = File::open(path).map_err(|e| part_error(path, e))?;
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| part_error(path, e))?;
    Ok((builder, metadata.len()))
}

fn analyze(
    mut paths: Vec<PathBuf>,
    label: String,
    config: &ParquetConfig,
    options: &AnalysisOptions,
) -> Result<ProfileReport, DataProfilerError> {
    let start = std::time::Instant::now();
    options.null_values().validate()?;
    if config.content_digest {
        return Err(invalid(
            "content_digest (--content-digest) is unsupported for Parquet datasets",
        ));
    }
    paths.sort_by(|a, b| a.file_name().cmp(&b.file_name()).then_with(|| a.cmp(b)));
    // A link beside its target, or two spellings of one path, is one file.
    let mut seen = HashMap::with_capacity(paths.len());
    for path in &paths {
        let real = path.canonicalize().map_err(|e| part_error(path, e))?;
        if let Some(first) = seen.insert(real, path) {
            return Err(invalid(format!(
                "{} and {}: the same file is listed twice, so its rows would count twice",
                first.display(),
                path.display()
            )));
        }
    }
    let mut schema = None;
    let mut total = 0i64;
    let mut size_bytes = 0u64;
    let mut digest = ContentHasher::new();
    let mut parts = Vec::with_capacity(paths.len());
    // Bound open handles and footer memory independently of the part count.
    for path in paths {
        let (builder, size) = open(&path)?;
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| invalid(format!("Invalid UTF-8 part name: {}", path.display())))?;
        digest.update(&(name.len() as u64).to_le_bytes());
        digest.update(name.as_bytes());
        digest.update(&size.to_le_bytes());
        check_schema(
            &path,
            schema.get_or_insert_with(|| builder.schema().clone()),
            builder.schema(),
        )?;
        let count = builder.metadata().file_metadata().num_rows();
        let rows = usize::try_from(count).map_err(|e| part_error(&path, e))?;
        total = total
            .checked_add(count)
            .ok_or_else(|| invalid("Dataset row count overflow"))?;
        size_bytes = size_bytes
            .checked_add(size)
            .ok_or_else(|| invalid("Dataset size overflow"))?;
        parts.push(Part { path, size, rows });
    }
    let schema = schema.ok_or_else(|| invalid(format!("{label}: no .parquet parts found")))?;
    // An unknown column is the caller's mistake, not a fault of one part.
    let names: Vec<_> = schema.fields.iter().map(|f| f.name().clone()).collect();
    options.column_indices(&names)?;
    let mut scan = Scan::new(config.max_rows);
    let sample = ParquetRowSample::new(total, &mut scan)?;
    let mut analyzer = RecordBatchAnalyzer::new()
        .with_analysis_options(options)
        .with_scan(scan);
    let mut offset = 0;
    for (index, part) in parts.iter().enumerate() {
        let selection = sample.as_ref().map(|plan| {
            let ranges = plan.ranges.iter().filter_map(|range| {
                let start = range.start.max(offset);
                let end = range.end.min(offset + part.rows);
                (start < end).then(|| start - offset..end - offset)
            });
            RowSelection::from_consecutive_ranges(ranges, part.rows)
        });
        read_checked(
            part,
            &schema,
            selection,
            config,
            options,
            &mut analyzer,
            index == 0,
        )?;
        offset += part.rows;
    }
    let (scan, finished) = analyzer.finish(true)?;
    let mut execution = scan
        .execution(finished.column_count(), start.elapsed().as_millis())
        .with_engine("parquet");
    if let Some(plan) = sample {
        execution = plan.record(execution);
    }
    let source = DataSource::File {
        path: label,
        format: FileFormat::Parquet,
        size_bytes,
        modified_at: None,
        parquet_metadata: None,
        csv_metadata: None,
    };
    let mut report = finished.report(source, execution, options, None);
    let identity = report
        .source_identity
        .get_or_insert_with(SourceIdentity::default);
    identity.part_count = Some(parts.len());
    identity.parts_size_bytes = Some(size_bytes);
    identity.parts_sha256 = Some(digest.finalize_hex());
    Ok(report)
}

fn read_checked(
    part: &Part,
    schema: &SchemaRef,
    selection: Option<RowSelection>,
    config: &ParquetConfig,
    options: &AnalysisOptions,
    analyzer: &mut RecordBatchAnalyzer,
    initialize: bool,
) -> Result<(), DataProfilerError> {
    let (builder, size) = open(&part.path)?;
    check_schema(&part.path, schema, builder.schema())?;
    if size != part.size || builder.metadata().file_metadata().num_rows() != part.rows as i64 {
        return Err(invalid(format!(
            "{} changed during profiling",
            part.path.display()
        )));
    }
    read_part(builder, config, options, selection, analyzer, initialize).map_err(|e| match e {
        // An option this schema cannot serve is no fault of the part.
        DataProfilerError::InvalidConfiguration { .. } => e,
        e => part_error(&part.path, e),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{array::Int32Array, record_batch::RecordBatch};
    use parquet::arrow::ArrowWriter;

    #[test]
    fn removed_after_footer_check_names_the_part() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("removed.parquet");
        let batch = RecordBatch::try_from_iter([(
            "id",
            std::sync::Arc::new(Int32Array::from(vec![1])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let (builder, size) = open(&path).unwrap();
        let schema = builder.schema().clone();
        drop(builder);
        std::fs::remove_file(&path).unwrap();
        let error = read_checked(
            &Part {
                path,
                size,
                rows: 1,
            },
            &schema,
            None,
            &ParquetConfig::default(),
            &AnalysisOptions::default(),
            &mut RecordBatchAnalyzer::new(),
            true,
        )
        .unwrap_err();
        assert!(error.to_string().contains("removed.parquet"), "{error}");
    }
}
