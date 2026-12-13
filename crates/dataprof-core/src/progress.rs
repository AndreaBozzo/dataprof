use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Structured progress events emitted by profiling engines.
#[derive(Debug, Clone)]
pub enum ProgressEvent {
    /// Profiling has started. Emitted once before any data is processed.
    Started {
        estimated_total_rows: Option<usize>,
        estimated_total_bytes: Option<u64>,
    },
    /// A chunk of rows has been processed.
    ChunkProcessed {
        rows_processed: usize,
        bytes_consumed: u64,
        elapsed: Duration,
        processing_speed: f64,
        percentage: Option<f64>,
    },
    /// Column schema has been detected: emitted after the first chunk, and
    /// again with the full list whenever a later column joins (an async JSON
    /// key first seen after the first chunk). Each list extends the last.
    SchemaDetected { column_names: Vec<String> },
    /// Profiling has finished (successfully or via early stop).
    Finished {
        total_rows: usize,
        total_bytes: u64,
        elapsed: Duration,
        truncated: bool,
    },
    /// A non-fatal warning occurred during processing.
    Warning { message: String },
}

/// How progress events are delivered to the consumer.
///
/// All variants are cheaply cloneable (`Arc` / channel `Sender`).
#[derive(Clone, Default)]
pub enum ProgressSink {
    /// No progress reporting.
    #[default]
    None,
    /// Synchronous callback (for Python bindings, tests, embedding, etc.)
    Callback(Arc<dyn Fn(ProgressEvent) + Send + Sync>),
    /// Async channel sender (requires `async-streaming` feature).
    #[cfg(feature = "async-streaming")]
    Channel(tokio::sync::mpsc::Sender<ProgressEvent>),
}

impl ProgressSink {
    /// Whether events go anywhere.
    pub fn is_active(&self) -> bool {
        !matches!(self, Self::None)
    }

    /// Reserve channel capacity for a terminal event without changing the
    /// public shape of the Channel variant.
    #[doc(hidden)]
    #[cfg(feature = "async-streaming")]
    pub fn reserve_terminal(&self) -> Option<tokio::sync::mpsc::OwnedPermit<ProgressEvent>> {
        match self {
            Self::Channel(tx) => tx.clone().try_reserve_owned().ok(),
            _ => None,
        }
    }

    /// Deliver one event. A full channel drops it rather than block profiling.
    pub fn emit(&self, event: ProgressEvent) {
        match self {
            Self::None => {}
            Self::Callback(callback) => callback(event),
            #[cfg(feature = "async-streaming")]
            Self::Channel(tx) => {
                let _ = tx.try_send(event);
            }
        }
    }
}

impl fmt::Debug for ProgressSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => write!(f, "ProgressSink::None"),
            Self::Callback(_) => write!(f, "ProgressSink::Callback(..)"),
            #[cfg(feature = "async-streaming")]
            Self::Channel(_) => write!(f, "ProgressSink::Channel(..)"),
        }
    }
}

/// Engine-internal tracker that rate-limits event emission.
///
/// Shared by every engine that reports progress (the incremental CSV engine,
/// the columnar CSV engine and the async readers), so each emits the same
/// events with the same totals.
#[doc(hidden)]
pub struct ProgressTracker {
    sink: ProgressSink,
    #[cfg(feature = "async-streaming")]
    terminal_permit: Option<tokio::sync::mpsc::OwnedPermit<ProgressEvent>>,
    start_time: Instant,
    last_update: Instant,
    update_interval: Duration,
    total_rows: usize,
    total_bytes: u64,
    /// The highest totals a `ChunkProcessed` has carried, so that a scan that
    /// restarts never publishes a lower one.
    published_rows: usize,
    published_bytes: u64,
    /// Columns in the last `SchemaDetected`, `None` before the first.
    schema_len: Option<usize>,
}

impl ProgressTracker {
    pub fn new(sink: ProgressSink, interval: Duration) -> Self {
        let now = Instant::now();
        #[cfg(feature = "async-streaming")]
        let terminal_permit = sink.reserve_terminal();
        Self {
            sink,
            #[cfg(feature = "async-streaming")]
            terminal_permit,
            start_time: now,
            last_update: now,
            update_interval: interval,
            total_rows: 0,
            total_bytes: 0,
            published_rows: 0,
            published_bytes: 0,
            schema_len: None,
        }
    }

    /// Forget the rows and bytes counted so far, for an engine that restarts
    /// its scan from the beginning: the `Finished` totals then describe the
    /// pass that produced the report. The restarted pass sends no
    /// `ChunkProcessed` until it passes the totals already published, so the
    /// totals a listener sees never decrease.
    pub fn reset_totals(&mut self) {
        self.total_rows = 0;
        self.total_bytes = 0;
    }

    /// Raise the byte total to `total` without sending a `ChunkProcessed`, for
    /// bytes read that no chunk carried: the look past a byte stop, trailing
    /// blank lines. The `Finished` event then reports the figure the report
    /// records.
    pub fn settle_total_bytes(&mut self, total: u64) {
        self.total_bytes = self.total_bytes.max(total);
    }

    /// Bytes counted by [`emit_chunk`](Self::emit_chunk) so far.
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    pub fn emit_started(
        &mut self,
        estimated_total_rows: Option<usize>,
        estimated_total_bytes: Option<u64>,
    ) {
        self.emit(ProgressEvent::Started {
            estimated_total_rows,
            estimated_total_bytes,
        });
    }

    pub fn emit_chunk(
        &mut self,
        rows_in_chunk: usize,
        bytes_in_chunk: u64,
        estimated_total_rows: Option<usize>,
    ) {
        self.total_rows += rows_in_chunk;
        self.total_bytes += bytes_in_chunk;

        // A restarted scan is still catching up with what listeners have seen.
        if self.total_rows < self.published_rows || self.total_bytes < self.published_bytes {
            return;
        }
        let now = Instant::now();
        if now.duration_since(self.last_update) < self.update_interval {
            return;
        }
        self.last_update = now;
        self.published_rows = self.total_rows;
        self.published_bytes = self.total_bytes;

        let elapsed = now.duration_since(self.start_time);
        let processing_speed = if elapsed.as_secs_f64() > 0.0 {
            self.total_rows as f64 / elapsed.as_secs_f64()
        } else {
            0.0
        };
        let percentage = estimated_total_rows
            .filter(|&total| total > 0)
            .map(|total| (self.total_rows as f64 / total as f64) * 100.0);

        self.emit(ProgressEvent::ChunkProcessed {
            rows_processed: self.total_rows,
            bytes_consumed: self.total_bytes,
            elapsed,
            processing_speed,
            percentage,
        });
    }

    /// Sends the schema once, then again, with the full list, each time it
    /// grows: an async JSON key first seen after the first chunk becomes a
    /// column of the report (#1034). Columns are only ever appended.
    pub fn emit_schema(&mut self, column_names: &[String]) {
        if self
            .schema_len
            .is_some_and(|sent| column_names.len() <= sent)
        {
            return;
        }
        self.schema_len = Some(column_names.len());
        self.emit(ProgressEvent::SchemaDetected {
            column_names: column_names.to_vec(),
        });
    }

    pub fn emit_finished(&mut self, truncated: bool) {
        let elapsed = Instant::now().duration_since(self.start_time);
        let event = ProgressEvent::Finished {
            total_rows: self.total_rows,
            total_bytes: self.total_bytes,
            elapsed,
            truncated,
        };
        #[cfg(feature = "async-streaming")]
        if let Some(permit) = self.terminal_permit.take() {
            permit.send(event);
            return;
        }
        self.emit(event);
    }

    fn emit(&self, event: ProgressEvent) {
        self.sink.emit(event);
    }
}
