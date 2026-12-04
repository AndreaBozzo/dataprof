//! Parquet and Arrow profiling for `dataprof`.
//!
//! Most callers use the [`dataprof` facade](https://docs.rs/dataprof).
//! Its `parquet` feature re-exports `ParquetConfig` and the file and
//! byte-buffer functions. Its `parquet-async` feature re-exports
//! `HttpParquetReader` and `analyze_parquet_async_http` for HTTP Range reads.
//! This crate's default feature set is empty.
//!
//! With this crate's `arrow` feature, import `RecordBatchAnalyzer` directly
//! to consume caller-owned record batches. `ArrowProfiler` instead uses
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
#![cfg_attr(
    feature = "parquet-async",
    doc = "See [`analyze_parquet_async_http`] and [`HttpParquetReader`] for remote Parquet."
)]

#[cfg(feature = "arrow")]
mod arrow_profiler;

#[cfg(feature = "parquet-async")]
mod async_http;

#[cfg(feature = "arrow")]
pub mod record_batch_analyzer;

#[cfg(feature = "arrow")]
mod struct_batch;

#[cfg(feature = "parquet")]
mod parser;

#[cfg(feature = "arrow")]
pub use arrow_profiler::ArrowProfiler;

#[cfg(feature = "parquet-async")]
pub use async_http::{
    HttpParquetReader, analyze_parquet_async_http, analyze_parquet_async_http_dims,
    analyze_parquet_async_http_dims_with_hints, analyze_parquet_async_http_with_options,
};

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
    analyze_parquet_with_config, analyze_parquet_with_config_dims,
    analyze_parquet_with_config_dims_and_hints, analyze_parquet_with_options,
    analyze_parquet_with_quality, analyze_parquet_with_quality_dims,
    analyze_parquet_with_quality_dims_and_hints, is_parquet_file,
};

/// Compiles the README examples as doctests, without showing the README twice.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
