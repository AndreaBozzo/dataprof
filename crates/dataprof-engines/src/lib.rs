//! Execution engines for streaming and adaptive profiling.
//!
//! Most callers use the [`dataprof` facade](https://docs.rs/dataprof) to
//! choose an engine. This crate provides [`adaptive::AdaptiveProfiler`]
//! and [`streaming::IncrementalProfiler`]. The facade's `async-streaming`
//! feature re-exports the async streaming profiler and source types.
//! Its `arrow` and `parquet` features enable engine support here.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]

pub mod adaptive;
pub mod common;
mod progress_tracker;
pub mod streaming;

#[cfg(feature = "arrow")]
pub mod columnar;

pub use streaming::*;

/// Compiles the README examples as doctests, without showing the README twice.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
