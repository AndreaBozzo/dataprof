//! Parquet and Arrow profiling for `dataprof`.
//!
//! Most callers use the [`dataprof` facade](https://docs.rs/dataprof).
//! Its `parquet` feature re-exports `ParquetConfig` and the file and
//! byte-buffer functions.
//! This crate's default feature set is empty.
//!
//! To profile record batches into a full report, use the facade's
//! `Profiler::analyze_batches`. With this crate's `arrow` feature,
//! `RecordBatchAnalyzer` gives the column profiles alone. `ArrowProfiler` instead uses
//! Arrow to read a CSV file. See
//! [#720](https://github.com/AndreaBozzo/dataprof/issues/720) for the facade
//! tiers.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]
#![cfg_attr(
    feature = "arrow",
    doc = "See [`RecordBatchAnalyzer`] for schema setup, column profiles, and batch errors."
)]
#![cfg_attr(
    feature = "parquet",
    doc = "See [`analyze_parquet_with_config`] and [`analyze_parquet_bytes`] for local Parquet."
)]

#[cfg(feature = "arrow")]
mod arrow_profiler;

#[cfg(feature = "arrow")]
pub mod record_batch_analyzer;

#[cfg(feature = "arrow")]
mod struct_batch;

#[cfg(feature = "arrow")]
mod workers;

#[cfg(feature = "parquet")]
mod parser;

#[cfg(feature = "arrow")]
pub use arrow_profiler::ArrowProfiler;

#[cfg(feature = "arrow")]
pub use record_batch_analyzer::{
    RecordBatchAnalyzer, arrow_type_name, data_type_from_arrow_type, logical_arrow_type,
    sampling_can_decide_type,
};

#[cfg(feature = "arrow")]
pub use struct_batch::{
    apply_row_nulls, relax_data_type_nullability, relax_field_nullability, struct_array_into_parts,
    struct_array_to_record_batch,
};

#[cfg(feature = "parquet")]
pub use parser::{
    ParquetConfig, analyze_parquet_bytes, analyze_parquet_bytes_with_options,
    analyze_parquet_directory, analyze_parquet_parts, analyze_parquet_with_config,
    analyze_parquet_with_config_dims, analyze_parquet_with_config_dims_and_hints,
    analyze_parquet_with_options, analyze_parquet_with_quality, analyze_parquet_with_quality_dims,
    is_parquet_file,
};

/// Compiles the README examples as doctests, without showing the README twice.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
