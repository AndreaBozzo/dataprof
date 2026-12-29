/// A failed execution attempt followed by a retry, in chronological order.
///
/// This is execution provenance, not a metric or a count of damaged rows.
/// Error text is diagnostic and is not a stable machine-readable contract.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct RecoveryEvent {
    pub kind: RecoveryKind,
    /// Engine or parse strategy that failed.
    pub attempted: String,
    /// Engine or parse strategy tried next.
    pub retry: String,
    pub error: String,
}

impl RecoveryEvent {
    /// Create a recovery event record.
    pub fn new(
        kind: RecoveryKind,
        attempted: impl Into<String>,
        retry: impl Into<String>,
        error: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            attempted: attempted.into(),
            retry: retry.into(),
            error: error.into(),
        }
    }
}

/// Recovery boundaries recorded by dataprof.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RecoveryKind {
    EngineFallback,
    CsvAutoRecovery,
}

impl RecoveryKind {
    /// Stable serialized name, also used by the Python binding.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::EngineFallback => "engine_fallback",
            Self::CsvAutoRecovery => "csv_auto_recovery",
        }
    }
}

/// Reason why profiling was truncated before exhausting the source.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub enum TruncationReason {
    /// Stopped after processing a maximum number of rows.
    MaxRows(u64),
    /// Stopped after consuming a maximum number of bytes.
    MaxBytes(u64),
    /// Stopped due to memory pressure.
    MemoryPressure,
    /// Stopped due to a user-defined stop condition.
    StopCondition(String),
    /// The input stream was closed by the producer.
    StreamClosed,
    /// Stopped due to a timeout.
    Timeout,
}

/// Arrays of objects held under the keys of a JSON document read as one object.
///
/// A document such as `{"meta": {...}, "records": [{...}, {...}]}` is one
/// record under the JSON grammar, so the objects of `records` are not rows of
/// the report. This says that they are there, and where.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct NestedRecords {
    /// Number of arrays holding at least one object, reached from the document
    /// through objects only. `0` means the document was checked and has none.
    /// An array inside another array is not looked into.
    pub arrays: usize,
    /// The array that holds the most objects, the first in the document when
    /// several hold as many. Absent exactly when `arrays` is `0`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "NestedRecordArray")]
    pub largest: Option<NestedRecordArray>,
}

/// One array of objects inside a JSON document.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct NestedRecordArray {
    /// Where the array is, as a JSON Pointer (RFC 6901), such as `/records` or
    /// `/result/records`.
    pub pointer: String,
    /// Number of objects in the array.
    pub records: usize,
}

/// Rejects a count that disagrees with `largest`. Taken as written, such a
/// document would hold arrays and raise no finding, and a check would pass it.
impl<'de> serde::Deserialize<'de> for NestedRecords {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(rename = "NestedRecords")]
        struct Raw {
            arrays: usize,
            #[serde(default)]
            largest: Option<NestedRecordArray>,
        }
        let Raw { arrays, largest } = Raw::deserialize(deserializer)?;
        if (arrays > 0) != largest.is_some() {
            return Err(serde::de::Error::custom(format!(
                "nested_records: `largest` must be present exactly when `arrays` is above 0, \
                 found `arrays` {arrays} {} `largest`",
                if largest.is_some() { "with" } else { "without" }
            )));
        }
        Ok(Self { arrays, largest })
    }
}

impl NestedRecords {
    /// A checked document that holds no array of objects.
    pub fn none() -> Self {
        Self {
            arrays: 0,
            largest: None,
        }
    }

    /// Count one more array of `records` objects. `pointer` is only called
    /// when the array becomes the largest.
    pub fn add(&mut self, records: usize, pointer: impl FnOnce() -> String) {
        self.arrays += 1;
        if self
            .largest
            .as_ref()
            .is_none_or(|largest| records > largest.records)
        {
            self.largest = Some(NestedRecordArray {
                pointer: pointer(),
                records,
            });
        }
    }
}

/// Metadata about the profiling execution.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ExecutionMetadata {
    /// Engine or parser that actually produced the report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    /// Failed attempts and their retries. None means history was not recorded
    /// (e.g. a legacy report); Some([]) means no recovery occurred.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_events: Option<Vec<RecoveryEvent>>,
    /// Number of rows actually processed or analyzed.
    pub rows_processed: usize,
    /// Number of bytes consumed from the source, if known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_consumed: Option<u64>,
    /// Number of columns detected in the data.
    pub columns_detected: usize,
    /// Total execution time in milliseconds.
    pub scan_time_ms: u128,
    /// Throughput in rows per second, auto-calculated when possible.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_rows_sec: Option<f64>,
    /// Peak process memory usage (resident set size) in megabytes observed
    /// during profiling, sampled at chunk/batch boundaries. Absent when the
    /// platform provided no reading or the input path does not track memory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_peak_mb: Option<f64>,
    /// Number of errors encountered during profiling.
    pub error_count: usize,
    /// Number of data rows whose field count differed from the header's.
    ///
    /// These rows were recovered (extra trailing fields dropped, missing
    /// trailing fields padded to null) so profiling continued, but each one
    /// is a structural violation in the source. A nonzero value means the file
    /// did not parse cleanly even though a report was produced. `None` means
    /// the document did not record the count (for example, a pre-0.10 document
    /// or one that omitted the field); an explicit `null` is malformed.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_usize"
    )]
    #[schemars(with = "usize")]
    pub ragged_row_count: Option<usize>,
    /// Whether a CSV source ended inside a quoted field.
    ///
    /// A quote that is never closed swallows every following row into the
    /// last field of one record, and the parser accepts it. `true` means the
    /// last record read may hold several source rows. Absent where it was not
    /// checked: non-CSV input, a scan that stopped before the end of the
    /// source, and reports written before 0.12.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unterminated_quote: Option<bool>,
    /// Arrays of objects a JSON document holds under its keys, which were not
    /// read as rows.
    ///
    /// Absent where the question does not arise or was not checked: input that
    /// is not a JSON document (JSON Lines included), a document left unread
    /// under a row cap of zero, and reports written before 0.17.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nested_records: Option<NestedRecords>,
    /// Whether the entire source was consumed.
    pub source_exhausted: bool,
    /// If the source was not exhausted, why processing stopped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub truncation_reason: Option<TruncationReason>,
    /// Whether sampling was applied.
    pub sampling_applied: bool,
    /// Ratio of rows analyzed to total rows when sampling is meaningful.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampling_ratio: Option<f64>,
    /// Exact zero-based, half-open source row ranges selected for analysis,
    /// in source order. Absent when the input path does not record a selection;
    /// an empty list means a recorded selection of zero rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampled_row_ranges: Option<Vec<[u64; 2]>>,
}

/// Decode a field that may be absent (`serde(default)` covers that) but, when
/// present, must carry a count: `Option<usize>` alone reads `null` as `None`.
fn present_usize<'de, D>(deserializer: D) -> Result<Option<usize>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    <usize as serde::Deserialize>::deserialize(deserializer).map(Some)
}

impl ExecutionMetadata {
    /// Create new execution metadata with throughput calculated automatically.
    pub fn new(rows_processed: usize, columns_detected: usize, scan_time_ms: u128) -> Self {
        let throughput_rows_sec = if scan_time_ms > 0 {
            Some(rows_processed as f64 / (scan_time_ms as f64 / 1000.0))
        } else {
            None
        };

        Self {
            engine: None,
            recovery_events: Some(Vec::new()),
            rows_processed,
            bytes_consumed: None,
            columns_detected,
            scan_time_ms,
            throughput_rows_sec,
            memory_peak_mb: None,
            error_count: 0,
            ragged_row_count: Some(0),
            unterminated_quote: None,
            nested_records: None,
            source_exhausted: true,
            truncation_reason: None,
            sampling_applied: false,
            sampling_ratio: None,
            sampled_row_ranges: None,
        }
    }

    /// Record the engine or parser that actually produced the report.
    pub fn with_engine(mut self, engine: impl Into<String>) -> Self {
        self.engine = Some(engine.into());
        self
    }

    /// Set sampling information.
    pub fn with_sampling(mut self, ratio: f64) -> Self {
        self.sampling_applied = true;
        self.sampling_ratio = Some(ratio);
        self
    }

    /// Explicitly set whether the source was fully consumed.
    pub fn with_source_exhausted(mut self, exhausted: bool) -> Self {
        self.source_exhausted = exhausted;
        self
    }

    /// Mark the execution as truncated.
    pub fn with_truncation(mut self, reason: TruncationReason) -> Self {
        self.source_exhausted = false;
        self.truncation_reason = Some(reason);
        self
    }

    /// Set the number of bytes consumed from the source.
    pub fn with_bytes_consumed(mut self, bytes: u64) -> Self {
        self.bytes_consumed = Some(bytes);
        self
    }

    /// Set the error count.
    pub fn with_error_count(mut self, count: usize) -> Self {
        self.error_count = count;
        self
    }

    /// Set the count of ragged rows (field count != header field count).
    pub fn with_ragged_row_count(mut self, count: usize) -> Self {
        self.ragged_row_count = Some(count);
        self
    }

    /// Record whether a checked CSV source ended inside a quoted field.
    pub fn with_unterminated_quote(mut self, ended_inside_quotes: bool) -> Self {
        self.unterminated_quote = Some(ended_inside_quotes);
        self
    }

    /// Record the arrays of objects a JSON document holds under its keys.
    pub fn with_nested_records(mut self, nested: NestedRecords) -> Self {
        self.nested_records = Some(nested);
        self
    }

    /// Set peak memory usage.
    pub fn with_memory_peak_mb(mut self, mb: f64) -> Self {
        self.memory_peak_mb = Some(mb);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_execution_metadata_throughput_calculation() {
        let meta = ExecutionMetadata::new(1000, 5, 500);
        assert!(meta.throughput_rows_sec.is_some());
        assert!((meta.throughput_rows_sec.unwrap() - 2000.0).abs() < 1.0);
        assert!(meta.source_exhausted);
        assert!(!meta.sampling_applied);
        assert!(meta.sampling_ratio.is_none());
    }

    #[test]
    fn test_execution_metadata_zero_time_no_throughput() {
        let meta = ExecutionMetadata::new(100, 3, 0);
        assert!(meta.throughput_rows_sec.is_none());
    }

    #[test]
    fn test_execution_metadata_with_engine() {
        let meta = ExecutionMetadata::new(100, 3, 25).with_engine("incremental");
        assert_eq!(meta.engine.as_deref(), Some("incremental"));
    }

    #[test]
    fn test_execution_metadata_with_sampling() {
        let meta = ExecutionMetadata::new(500, 3, 100).with_sampling(0.5);
        assert!(meta.sampling_applied);
        assert_eq!(meta.sampling_ratio, Some(0.5));
    }

    #[test]
    fn test_execution_metadata_ragged_row_count() {
        let meta = ExecutionMetadata::new(100, 3, 25);
        assert_eq!(meta.ragged_row_count, Some(0));
        assert_eq!(serde_json::to_value(&meta).unwrap()["ragged_row_count"], 0);
        let meta = meta.with_ragged_row_count(2);
        assert_eq!(meta.ragged_row_count, Some(2));
        assert_eq!(serde_json::to_value(&meta).unwrap()["ragged_row_count"], 2);
    }

    #[test]
    fn test_execution_metadata_ragged_is_none_when_absent() {
        // A document that omits `ragged_row_count` must deserialize as None
        // and keep it absent on reserialization rather than fabricating 0.
        let json = r#"{
            "rows_processed": 10,
            "columns_detected": 2,
            "scan_time_ms": 5,
            "error_count": 0,
            "source_exhausted": true,
            "sampling_applied": false
        }"#;
        let meta: ExecutionMetadata = serde_json::from_str(json).unwrap();
        assert_eq!(meta.ragged_row_count, None);
        assert_eq!(meta.sampled_row_ranges, None);
        assert_eq!(meta.recovery_events, None);
        let serialized = serde_json::to_value(&meta).unwrap();
        assert!(serialized.get("ragged_row_count").is_none());
        assert!(serialized.get("recovery_events").is_none());
        assert!(serialized.get("sampled_row_ranges").is_none());

        // An explicit null is malformed, not an absent field.
        let with_null = r#"{
            "rows_processed": 10,
            "columns_detected": 2,
            "scan_time_ms": 5,
            "error_count": 0,
            "ragged_row_count": null,
            "source_exhausted": true,
            "sampling_applied": false
        }"#;
        assert!(serde_json::from_str::<ExecutionMetadata>(with_null).is_err());
    }

    #[test]
    fn recorded_row_selection_preserves_empty_and_nonempty_ranges() {
        for ranges in [vec![], vec![[0, 1], [99, 100]]] {
            let mut meta = ExecutionMetadata::new(0, 1, 0);
            meta.sampled_row_ranges = Some(ranges.clone());
            let json = serde_json::to_value(&meta).unwrap();
            let restored: ExecutionMetadata = serde_json::from_value(json).unwrap();
            assert_eq!(restored.sampled_row_ranges, Some(ranges));
        }
    }

    #[test]
    fn recovery_history_preserves_absence_empty_and_ordered_events() {
        let events = vec![
            RecoveryEvent {
                kind: RecoveryKind::EngineFallback,
                attempted: "columnar".into(),
                retry: "incremental".into(),
                error: "primary failed".into(),
            },
            RecoveryEvent {
                kind: RecoveryKind::CsvAutoRecovery,
                attempted: "strict".into(),
                retry: "flexible".into(),
                error: "unequal field count".into(),
            },
        ];
        assert_eq!(
            ExecutionMetadata::new(0, 0, 0).recovery_events,
            Some(vec![])
        );
        for history in [None, Some(vec![]), Some(events)] {
            let mut meta = ExecutionMetadata::new(0, 0, 0);
            meta.recovery_events = history.clone();
            let json = serde_json::to_value(&meta).unwrap();
            if let Some(events) = &history {
                for (index, event) in events.iter().enumerate() {
                    assert_eq!(json["recovery_events"][index]["kind"], event.kind.as_str());
                }
            }
            let restored: ExecutionMetadata = serde_json::from_value(json).unwrap();
            assert_eq!(restored.recovery_events, history);
        }
    }

    #[test]
    fn test_execution_metadata_with_truncation() {
        let meta =
            ExecutionMetadata::new(1000, 5, 200).with_truncation(TruncationReason::MaxRows(1000));
        assert!(!meta.source_exhausted);
        assert!(meta.truncation_reason.is_some());
    }

    #[test]
    fn test_truncation_reason_serde_roundtrip() {
        let reasons = vec![
            TruncationReason::MaxRows(5000),
            TruncationReason::MaxBytes(1_000_000),
            TruncationReason::MemoryPressure,
            TruncationReason::StopCondition("accuracy > 0.95".to_string()),
            TruncationReason::StreamClosed,
            TruncationReason::Timeout,
        ];

        for reason in reasons {
            let json = serde_json::to_string(&reason).unwrap();
            let deserialized: TruncationReason = serde_json::from_str(&json).unwrap();
            let json2 = serde_json::to_string(&deserialized).unwrap();
            assert_eq!(json, json2);
        }
    }
}
