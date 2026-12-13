//! The columnar CSV engine.
//!
//! Most callers use the [`dataprof` facade](https://docs.rs/dataprof), which
//! runs every synchronous CSV file on [`columnar::ArrowProfiler`]. This crate
//! holds that engine behind the `arrow` feature. The incremental engine, the
//! adaptive selector and the memory-mapped reader were removed in 0.16.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]

pub mod common;

#[cfg(feature = "arrow")]
pub mod columnar;

/// Compiles the README examples as doctests, without showing the README twice.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
