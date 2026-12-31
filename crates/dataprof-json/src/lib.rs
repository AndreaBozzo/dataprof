//! JSON and JSONL scanning and profiling for `dataprof`.
//!
//! Most callers use the [`dataprof` facade](https://docs.rs/dataprof).
//! It re-exports [`JsonParserConfig`], [`analyze_json_from_reader`], and
//! [`analyze_json_file`] without a feature flag.
//!
//! [`scan_json_from_reader`] hands each record to a callback.
//! [`analyze_json_from_reader`] returns column profiles and scan metadata.
//! [`analyze_json_file`] returns a full report. New columns appear in the
//! order in which the reader first sees them.
//!
//! See [#720](https://github.com/AndreaBozzo/dataprof/issues/720) for
//! the facade tiers.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]

use std::cell::Cell;
use std::collections::HashSet;
use std::io::{BufRead, Read};
use std::path::Path;

pub use dataprof_core::JsonErrorPolicy;

#[doc(hidden)]
pub mod record;
use dataprof_core::ingested::CellTag;
use dataprof_core::{
    AnalysisOptions, ColumnProfile, DataProfilerError, DataSource, FileFormat, NestedRecords,
    Utf8BomReader, content_digest::HashingReader,
};
use dataprof_runtime::{
    ProfileReport, StreamingColumnCollection,
    scan::{FinishedEvidence, Scan, reader_profiles},
};
use record::{
    JSON_DOCUMENT_RULE, JsonRecord, Position, PositionReader, drain_to_end, invalid_utf8_error,
    json_document_error, json_value_cell, json_value_kind, malformed_array_error,
    non_object_record_error, read_json_record, read_jsonl_line, rest_is_white_space,
    skip_ascii_whitespace, skip_leading_white_space, wide_integer_record_error,
};
use serde_json::Value;

/// Which grammar a JSON source is read with.
///
/// The two are deliberately distinct: whitespace is insignificant inside a
/// standard JSON document and load-bearing in JSONL, so one input cannot be
/// valid under both readings and mean the same thing. Callers pick with
/// `format="json"` / `format="jsonl"`, or by file extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum JsonFormat {
    /// A standard JSON document, in either of the two shapes that carry
    /// records: an array of objects (`[{...}, {...}]`), or a single object
    /// (`{...}`) as one record. Values may span lines and be pretty-printed,
    /// and exactly one document must fill the whole input.
    Json,
    /// JSON Lines — one record per physical line. A record may not span lines,
    /// and a line may not hold more than one value.
    Jsonl,
}

/// Configuration for JSON/JSONL parsing and scanning.
///
/// The default detects the grammar from the input and reads every record,
/// skipping malformed ones. The two format constructors say which grammar to
/// read with, which is what a caller who knows should do: detection cannot tell
/// a JSON object document from a JSONL file, since both open with `{`.
///
/// # Examples
///
/// The same two records under each grammar:
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::io::Cursor;
///
/// use dataprof_json::{JsonParserConfig, scan_json_from_reader};
///
/// let document = r#"[{"id": 1}, {"id": 2}]"#;
/// let lines = "{\"id\": 1}\n{\"id\": 2}\n";
///
/// let from_document = scan_json_from_reader(
///     Cursor::new(document),
///     &JsonParserConfig::json_document(),
///     |_| {},
/// )?;
/// let from_lines =
///     scan_json_from_reader(Cursor::new(lines), &JsonParserConfig::jsonl(), |_| {})?;
///
/// assert_eq!(from_document.rows_read, 2);
/// assert_eq!(from_lines.rows_read, 2);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct JsonParserConfig {
    /// The grammar to read with. `None` detects it from the first byte, which
    /// resolves `[` to [`JsonFormat::Json`] and everything else to
    /// [`JsonFormat::Jsonl`] — a leading `{` opens both a JSON object document
    /// and a JSONL file, so callers that know which they have (from the file
    /// extension or an explicit `format=`) should say so rather than rely on
    /// detection.
    pub format: Option<JsonFormat>,
    /// Maximum rows to process (None = all rows).
    pub max_rows: Option<usize>,
    /// How to react to a malformed record (default: skip).
    pub error_policy: JsonErrorPolicy,
    /// Compute the SHA-256 content digest of the raw file bytes during a full
    /// file scan and record it in `source_identity.content_sha256`.
    pub content_digest: bool,
}

impl Default for JsonParserConfig {
    fn default() -> Self {
        Self {
            format: None,
            max_rows: None,
            error_policy: JsonErrorPolicy::default(),
            content_digest: true,
        }
    }
}

impl JsonParserConfig {
    /// Set the maximum number of rows to process.
    ///
    /// The cap counts profileable records, not lines: blank lines and records
    /// skipped as malformed do not consume it.
    ///
    /// A cap is only *truncation* when a record still remained once it was
    /// reached, so a source holding exactly `max_rows` records reads as
    /// complete. [`JsonScanSummary::truncated`] carries that distinction, and
    /// [`analyze_json_file`] turns it into a [`dataprof_core::TruncationReason::MaxRows`] on
    /// the report.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use std::io::Cursor;
    ///
    /// use dataprof_json::{JsonParserConfig, scan_json_from_reader};
    ///
    /// let lines = "{\"id\": 1}\n{\"id\": 2}\n{\"id\": 3}\n";
    ///
    /// // Two of three records: a third remained, so the scan was cut short.
    /// let capped = JsonParserConfig::jsonl().with_max_rows(2);
    /// let summary = scan_json_from_reader(Cursor::new(lines), &capped, |_| {})?;
    /// assert_eq!(summary.rows_read, 2);
    /// assert!(summary.truncated);
    ///
    /// // A cap the source never reaches past is a complete read, not a
    /// // truncated one.
    /// let exact = JsonParserConfig::jsonl().with_max_rows(3);
    /// let summary = scan_json_from_reader(Cursor::new(lines), &exact, |_| {})?;
    /// assert_eq!(summary.rows_read, 3);
    /// assert!(!summary.truncated);
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_max_rows(mut self, max_rows: usize) -> Self {
        self.max_rows = Some(max_rows);
        self
    }

    /// Set how malformed records are handled.
    ///
    /// Under the default [`JsonErrorPolicy::Skip`] a malformed record is
    /// counted in [`JsonScanSummary::malformed_lines`] and scanning continues,
    /// so a partial profile never looks like a clean one. Under
    /// [`JsonErrorPolicy::Strict`] the first one fails the scan.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use std::io::Cursor;
    ///
    /// use dataprof_json::{JsonErrorPolicy, JsonParserConfig, scan_json_from_reader};
    ///
    /// let lines = "{\"id\": 1}\nnot json\n{\"id\": 2}\n";
    ///
    /// let skipping = JsonParserConfig::jsonl();
    /// let summary = scan_json_from_reader(Cursor::new(lines), &skipping, |_| {})?;
    /// assert_eq!(summary.rows_read, 2);
    /// assert_eq!(summary.malformed_lines, 1);
    ///
    /// let strict = JsonParserConfig::jsonl().with_error_policy(JsonErrorPolicy::Strict);
    /// assert!(scan_json_from_reader(Cursor::new(lines), &strict, |_| {}).is_err());
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_error_policy(mut self, policy: JsonErrorPolicy) -> Self {
        self.error_policy = policy;
        self
    }

    /// Read as JSON Lines: one record per physical line.
    pub fn jsonl() -> Self {
        Self {
            format: Some(JsonFormat::Jsonl),
            ..Default::default()
        }
    }

    /// Read as a standard JSON document: an array of records, or a single
    /// object as one record.
    pub fn json_document() -> Self {
        Self {
            format: Some(JsonFormat::Json),
            ..Default::default()
        }
    }

    /// Set the grammar explicitly.
    pub fn with_format(mut self, format: JsonFormat) -> Self {
        self.format = Some(format);
        self
    }

    /// Enable or disable SHA-256 content digest computation on file scans.
    pub fn with_content_digest(mut self, enabled: bool) -> Self {
        self.content_digest = enabled;
        self
    }
}

/// Borrowed JSON object callback payload.
///
/// The workspace enables `serde_json/preserve_order`, so iterating this map
/// yields fields in the order they appear in the source document rather than
/// alphabetically. That is what makes the column-ordering contract on
/// [`analyze_json_from_reader`] possible.
pub type JsonObject = serde_json::Map<String, Value>;

/// Summary of a JSON/JSONL scan.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct JsonScanSummary {
    pub rows_read: usize,
    /// Records that were read but not profiled: malformed JSON, and valid JSON
    /// values that are not objects and therefore carry no fields. Both are
    /// counted so a tolerant scan never looks like a clean one.
    pub malformed_lines: usize,
    pub format: FileFormat,
    /// The scan stopped at `max_rows` while records still remained. A source
    /// holding exactly `max_rows` records was read in full, so this stays false.
    pub truncated: bool,
    /// Under the skip policy, the array scanner stopped at an element it could
    /// not read past and left input after it unread. Whether that input held
    /// records is unknown, so the source was not exhausted: reporting it as
    /// read in full let a drained remainder pass as a complete profile (#1106).
    pub unread_after_fault: bool,
    /// Arrays of objects found under the keys of a single-object document,
    /// which were not read as records. `None` for JSON Lines, and for a
    /// document that could not be read or was left unread under a zero cap.
    pub nested_records: Option<NestedRecords>,
    /// Bytes the scanner took from its reader and left unread, which a caller
    /// counting consumed bytes has to leave out.
    #[doc(hidden)]
    pub read_ahead: usize,
}

/// Scan JSON or JSONL input and invoke `on_object` for each object record.
///
/// - **JSONL**: one record per physical line. A record may not span lines and a
///   line may not hold more than one value, so a concatenation whose delimiter
///   was lost is reported rather than read as several clean records. Blank lines
///   are separators: neither records nor errors.
/// - **JSON**: one standard document. An array of objects streams element by
///   element without buffering the whole input; a single object is read whole
///   and is one record, which is why it may be pretty-printed across lines.
///
/// # Record policy
///
/// Only JSON objects are profileable records — they are the only JSON value
/// with named fields to turn into columns. A record that is valid JSON but not
/// an object (a scalar, an array, `null`) is never silently discarded: under
/// [`JsonErrorPolicy::Skip`] it is counted in
/// [`JsonScanSummary::malformed_lines`] and scanning continues with the next
/// record, and under [`JsonErrorPolicy::Strict`] the first one fails the scan.
///
/// # Examples
///
/// Reading JSONL, keeping one field per record:
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::io::Cursor;
///
/// use dataprof_json::{JsonParserConfig, scan_json_from_reader};
///
/// let lines = "{\"city\": \"Rome\", \"pop\": 2800000}\n\
///              {\"city\": \"Milan\", \"pop\": 1400000}\n";
///
/// let mut cities = Vec::new();
/// let summary = scan_json_from_reader(
///     Cursor::new(lines),
///     &JsonParserConfig::jsonl(),
///     |object| {
///         if let Some(city) = object.get("city").and_then(|value| value.as_str()) {
///             cities.push(city.to_string());
///         }
///     },
/// )?;
///
/// assert_eq!(cities, ["Rome", "Milan"]);
/// assert_eq!(summary.rows_read, 2);
/// assert!(!summary.truncated);
/// # Ok(())
/// # }
/// ```
///
/// The same records as a JSON array. The array streams element by element, and
/// a record may be pretty-printed across lines because whitespace carries no
/// meaning under this grammar:
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::io::Cursor;
///
/// use dataprof_json::{JsonParserConfig, scan_json_from_reader};
///
/// let document = r#"[
///     {"city": "Rome", "pop": 2800000},
///     {"city": "Milan", "pop": 1400000}
/// ]"#;
///
/// let mut populations = Vec::new();
/// let summary = scan_json_from_reader(
///     Cursor::new(document),
///     &JsonParserConfig::json_document(),
///     |object| {
///         // A field that is absent, or present but not a number, stays
///         // `None`. Reading it as 0 instead would turn a missing value into
///         // a real measurement, which is the one thing a profile must never
///         // do.
///         populations.push(object.get("pop").and_then(|value| value.as_u64()));
///     },
/// )?;
///
/// assert_eq!(populations, [Some(2_800_000), Some(1_400_000)]);
/// assert_eq!(summary.rows_read, 2);
/// assert_eq!(summary.malformed_lines, 0);
/// # Ok(())
/// # }
/// ```
pub fn scan_json_from_reader<R, F>(
    reader: R,
    config: &JsonParserConfig,
    mut on_object: F,
) -> Result<JsonScanSummary, DataProfilerError>
where
    R: BufRead,
    F: FnMut(&JsonObject),
{
    scan_json(
        reader,
        config,
        &mut Scan::new(config.max_rows),
        None,
        |scan, obj| {
            on_object(obj);
            scan.advance(1);
        },
    )
    .map(|(summary, _)| summary)
}

/// The records a scan refused, under either error policy.
struct Refusals<'a> {
    strict: bool,
    count: usize,
    /// The error for the first refused record, when no row came before it. An
    /// input with nothing to profile fails with it (#1536).
    first: Option<DataProfilerError>,
    /// Whether the reader still has to count positions.
    locate: &'a Cell<bool>,
}

impl Refusals<'_> {
    /// Fail the scan under the strict policy, or count the record and go on.
    /// `error` takes the record's 1-based position among the records, and runs
    /// only for an error that is returned or kept.
    fn refuse(
        &mut self,
        scan: &Scan,
        error: impl FnOnce(usize) -> DataProfilerError,
    ) -> Result<(), DataProfilerError> {
        let record = scan.rows() + self.count + 1;
        if self.strict {
            return Err(error(record));
        }
        if record == 1 {
            self.first = Some(error(record));
        }
        self.count += 1;
        self.locate.set(false);
        Ok(())
    }

    /// A record was read as a row, so the skip policy has no more use for
    /// positions.
    fn accepted(&self) {
        if !self.strict {
            self.locate.set(false);
        }
    }
}

/// Returns the summary, and the first refused record's error when no row came
/// before it.
fn scan_json<R: BufRead>(
    reader: R,
    config: &JsonParserConfig,
    scan: &mut Scan,
    column_root: Option<&mut JsonObject>,
    mut on_object: impl FnMut(&mut Scan, &JsonObject),
) -> Result<(JsonScanSummary, Option<DataProfilerError>), DataProfilerError> {
    // Counted only while an error could still name it (#1228, #1536).
    let position = Cell::new(Position::START);
    let locate = Cell::new(true);
    let mut reader = PositionReader {
        inner: Utf8BomReader::new(reader).map_err(DataProfilerError::from)?,
        at: &position,
        locate: &locate,
    };
    // The Unicode White_Space before a document is skipped, so detection
    // and the array branch see past it as the object and JSONL readers'
    // `trim` does (#1146). An explicit JSONL source is read from its first
    // byte, as before, so its line numbers count every line.
    let held_from = Cell::new(Position::START);
    let leading = match config.format {
        Some(JsonFormat::Jsonl) => None,
        _ => Some(skip_leading_white_space(&mut reader, || {
            held_from.set(position.get());
        })?),
    };
    let first = leading.as_ref().and_then(|leading| leading.first);
    // decode-audit: no-data — an explicit JSONL source skips nothing, so no
    // character was held back to chain in front of the reader.
    let pending = leading.map(|leading| leading.pending).unwrap_or_default();
    // The bytes held back were counted when they were read, and are read again.
    let start = if pending.is_empty() {
        position.get()
    } else {
        held_from.get()
    };
    let mut reader = std::io::Cursor::new(pending).chain(reader);
    let format = match config.format {
        Some(JsonFormat::Json) => FileFormat::Json,
        Some(JsonFormat::Jsonl) => FileFormat::Jsonl,
        // A leading `{` is the first byte of both a JSON object document and a
        // JSONL file, so detection can only resolve the array case and has to
        // fall back to JSONL. Callers that know better pass `format`.
        None if first == Some(b'[') => FileFormat::Json,
        None => FileFormat::Jsonl,
    };

    let mut refusals = Refusals {
        strict: config.error_policy == JsonErrorPolicy::Strict,
        count: 0,
        first: None,
        locate: &locate,
    };
    let mut unread_after_fault = false;
    let mut nested_records = None;

    match format {
        // JSONL is line-delimited: exactly one record per non-blank physical
        // line. Reading it as a whitespace-delimited stream of values instead
        // made `{"a":1}{"b":2}` — a concatenation with the delimiter lost —
        // profile as two clean rows, which is precisely the corruption a
        // profiler exists to surface.
        FileFormat::Jsonl => {
            // Lines are counted here, not by the reader.
            locate.set(false);
            let mut line = JsonlLine::starting_at(start);
            // Only a nonblank line is evidence of another record.
            while line.read_next(&mut reader)? {
                if scan.stop_before_record() {
                    break;
                }

                match read_jsonl_line(&line.text) {
                    JsonRecord::Object(obj) => {
                        on_object(scan, &obj);
                    }
                    JsonRecord::NonObject(kind) => refusals.refuse(scan, |_| {
                        non_object_record_error(kind, &format!("on line {}", line.number))
                    })?,
                    JsonRecord::Malformed(err) => refusals.refuse(scan, |_| {
                        record::malformed_jsonl_record_error(
                            line.number,
                            line.skipped(),
                            &line.text,
                            err,
                        )
                    })?,
                    JsonRecord::WideInteger => refusals.refuse(scan, |_| {
                        wide_integer_record_error(&format!("on line {}", line.number))
                    })?,
                }
            }
        }
        FileFormat::Json => {
            // Which of the two record-carrying shapes this document is. The
            // first byte after the white space decides, and is left unconsumed
            // so the object branch still sees the value it opens.
            let found_array = first == Some(b'[');

            if !found_array {
                // The other shape a standard JSON document takes: a single
                // object, which is one record. It may be pretty-printed across
                // lines, which is why this is not the JSONL grammar.
                // It is read whole, so its text gives the position of a fault.
                locate.set(false);
                nested_records = scan_single_json_object(
                    &mut reader,
                    &mut refusals,
                    scan,
                    column_root,
                    first.map(|_| start),
                    &mut on_object,
                )?;
            } else {
                // Its elements are the records, so none is left under a key.
                nested_records = Some(NestedRecords::none());
                // The array loop starts after the opening bracket.
                consume_peeked(&mut reader)?;

                let mut expect_value = true;
                let mut allow_end = true;
                let mut array_closed = false;
                let mut drain_remainder = false;

                loop {
                    let Some(next) = consume_leading_whitespace(&mut reader)? else {
                        refusals.refuse(scan, |_| {
                            malformed_array_error("unexpected end of input before closing ']'")
                        })?;
                        drain_remainder = true;
                        break;
                    };

                    if expect_value {
                        if next == b']' {
                            if !allow_end {
                                refusals.refuse(scan, |_| {
                                    malformed_array_error("trailing comma before closing ']'")
                                })?;
                                drain_remainder = true;
                                break;
                            }
                            consume_peeked(&mut reader)?;
                            array_closed = true;
                            break;
                        }

                        // Do not validate a value beyond the cap.
                        if scan.stop_before_record() {
                            break;
                        }

                        if next == b',' {
                            refusals.refuse(scan, |_| {
                                malformed_array_error(
                                    "unexpected comma where an array value was required",
                                )
                            })?;
                            drain_remainder = true;
                            break;
                        }

                        // A number is decoded as one token, after it is read.
                        let number = next == b'-' || next.is_ascii_digit();
                        if number {
                            record::skip_ascii_whitespace(&mut reader)?;
                        }
                        let start = position.get();
                        match read_json_record(&mut reader, next)? {
                            JsonRecord::Object(obj) => {
                                on_object(scan, &obj);
                                refusals.accepted();
                            }
                            // The element was consumed in full, so the array
                            // grammar is still intact and the objects after
                            // it are still profileable.
                            JsonRecord::NonObject(kind) => refusals.refuse(scan, |record| {
                                non_object_record_error(kind, &format!("at position {record}"))
                            })?,
                            JsonRecord::Malformed(err) => {
                                refusals.refuse(scan, |_| {
                                    // serde reads a byte at a time, so the
                                    // reader stopped at the fault.
                                    let mut at = position.get();
                                    if number {
                                        at.column = start.column + err.column();
                                    }
                                    malformed_record_error(err, at)
                                })?;
                                drain_remainder = true;
                                break;
                            }
                            // Read in full: the array grammar is intact.
                            JsonRecord::WideInteger => refusals.refuse(scan, |record| {
                                wide_integer_record_error(&format!("at position {record}"))
                            })?,
                        }
                        expect_value = false;
                    } else {
                        match next {
                            b',' => {
                                consume_peeked(&mut reader)?;
                                expect_value = true;
                                allow_end = false;
                            }
                            b']' => {
                                consume_peeked(&mut reader)?;
                                array_closed = true;
                                break;
                            }
                            _ => {
                                refusals.refuse(scan, |_| {
                                    malformed_array_error(
                                        "expected ',' or ']' after an array value",
                                    )
                                })?;
                                drain_remainder = true;
                                break;
                            }
                        }
                    }
                }

                if drain_remainder {
                    // Something left unread after the fault means the read
                    // stopped short, whatever that input held (#1106).
                    unread_after_fault = !rest_is_white_space(&mut reader)?.0;
                    drain_to_end(&mut reader)?;
                } else if array_closed && !rest_is_white_space(&mut reader)?.0 {
                    refusals.refuse(scan, |_| {
                        malformed_array_error("non-whitespace content follows the closing ']'")
                    })?;
                    drain_to_end(&mut reader)?;
                }
            }
        }
        _ => unreachable!("json scanner only returns json or jsonl formats"),
    }

    let (pending, reader) = reader.into_inner();
    let read_ahead = pending.get_ref().len() - pending.position() as usize + reader.inner.unread();

    let summary = JsonScanSummary {
        rows_read: scan.rows(),
        malformed_lines: refusals.count,
        format,
        truncated: scan.truncated(),
        unread_after_fault,
        nested_records,
        read_ahead,
    };
    Ok((summary, refusals.first))
}

/// The line of a JSONL source being read.
struct JsonlLine {
    text: String,
    /// 1-based over every physical line, blank ones included, so a diagnostic
    /// points at the line the user would open the file to.
    number: usize,
    /// Where the first line read starts: past the white space that detecting
    /// the grammar consumed.
    start: Position,
}

impl JsonlLine {
    fn starting_at(start: Position) -> Self {
        Self {
            text: String::new(),
            number: start.line - 1,
            start,
        }
    }

    /// Characters of the current line consumed before it was read.
    fn skipped(&self) -> usize {
        if self.number == self.start.line {
            self.start.column
        } else {
            0
        }
    }

    /// Read the next line that holds a record, skipping blank ones.
    ///
    /// Returns whether a record line was found. Blank lines are separators, not
    /// records: they are skipped without counting as rows or as errors.
    fn read_next<R: BufRead>(&mut self, reader: &mut R) -> Result<bool, DataProfilerError> {
        loop {
            // The allocation is reused from line to line.
            let mut bytes = std::mem::take(&mut self.text).into_bytes();
            bytes.clear();
            let read = reader
                .read_until(b'\n', &mut bytes)
                .map_err(DataProfilerError::from)?;
            if read == 0 {
                return Ok(false);
            }
            self.number += 1;
            self.text = String::from_utf8(bytes).map_err(|err| {
                let line_start = Position {
                    line: self.number,
                    column: self.skipped(),
                };
                invalid_utf8_error(err, line_start)
            })?;
            if !self.text.trim().is_empty() {
                return Ok(true);
            }
        }
    }
}

/// Read a whole-input single JSON object as one record.
///
/// `start` is where the document begins, or `None` for an empty input. Returns
/// the arrays of objects the document holds under its keys. Anything that is not
/// exactly one object filling the input is refused, so a truncated or
/// concatenated document never profiles as clean.
fn scan_single_json_object<R, F>(
    reader: &mut R,
    refusals: &mut Refusals,
    scan: &mut Scan,
    column_root: Option<&mut JsonObject>,
    start: Option<Position>,
    on_object: &mut F,
) -> Result<Option<NestedRecords>, DataProfilerError>
where
    R: BufRead,
    F: FnMut(&mut Scan, &JsonObject),
{
    // A zero cap needs no more than the document's first byte, which spares a
    // live source from being read to its end.
    let Some(start) = start else {
        return Ok(Some(NestedRecords::none()));
    };
    if column_root.is_none() && scan.stop_before_record() {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    reader
        .read_to_end(&mut bytes)
        .map_err(DataProfilerError::from)?;
    let text = String::from_utf8(bytes).map_err(|err| invalid_utf8_error(err, start))?;

    let value = serde_json::from_str::<Value>(text.trim());
    // Byte buffers also accept a column-oriented root. Decide here, where
    // we already know this is a single document and have parsed its object.
    let columns = column_root.filter(|_| {
        matches!(&value, Ok(Value::Object(obj))
        if !obj.is_empty() && obj.values().all(Value::is_array))
    });
    if columns.is_none() && scan.stop_before_record() {
        return Ok(None);
    }
    match value {
        Ok(Value::Object(obj)) => match record::object_record_at_depth(
            obj,
            text.as_bytes(),
            if columns.is_some() { 2 } else { 1 },
        ) {
            JsonRecord::Object(obj) => {
                // Several arrays read as columns are the table itself; one
                // array of objects under a key still holds unread records.
                let nested = if columns.is_some() && obj.len() > 1 {
                    NestedRecords::none()
                } else {
                    nested_records_of(&obj)
                };
                if let Some(root) = columns {
                    *root = obj;
                } else {
                    on_object(scan, &obj);
                }
                Ok(Some(nested))
            }
            _ => {
                refusals.refuse(scan, |record| {
                    wide_integer_record_error(&format!("at position {record}"))
                })?;
                Ok(None)
            }
        },
        Ok(value) => {
            refusals.refuse(scan, |record| {
                non_object_record_error(json_value_kind(&value), &format!("at position {record}"))
            })?;
            Ok(None)
        }
        Err(err) => {
            refusals.refuse(scan, |_| {
                if err.classify() == serde_json::error::Category::Eof {
                    let end = start.advance(text.as_bytes());
                    return json_document_error(err, end);
                }
                let fault = text
                    .trim()
                    .split_inclusive('\n')
                    .take(err.line())
                    .enumerate()
                    .map(|(line, text)| match line + 1 == err.line() {
                        true => &text.as_bytes()[..err.column().min(text.len())],
                        false => text.as_bytes(),
                    })
                    .fold(start, Position::advance);
                json_document_error(err, fault)
            })?;
            Ok(None)
        }
    }
}

/// The arrays of objects a document holds under its keys, at any depth of
/// objects. Arrays are not looked into: what they hold belongs to their
/// elements, not to the document.
fn nested_records_of(document: &JsonObject) -> NestedRecords {
    fn visit<'a>(object: &'a JsonObject, path: &mut Vec<&'a str>, found: &mut NestedRecords) {
        for (key, value) in object {
            path.push(key);
            match value {
                Value::Array(items) => {
                    let records = items.iter().filter(|item| item.is_object()).count();
                    if records > 0 {
                        found.add(records, || json_pointer(path));
                    }
                }
                Value::Object(inner) => visit(inner, path, found),
                _ => {}
            }
            path.pop();
        }
    }
    let mut found = NestedRecords::none();
    visit(document, &mut Vec::new(), &mut found);
    found
}

/// `path` as a JSON Pointer, with `~` and `/` escaped as RFC 6901 asks.
fn json_pointer(path: &[&str]) -> String {
    path.iter()
        .map(|key| format!("/{}", key.replace('~', "~0").replace('/', "~1")))
        .collect()
}

/// Consume the byte [`consume_leading_whitespace`] just reported, along with the
/// whitespace it looked past.
///
/// That function only peeks — it leaves the whitespace queued so serde keeps its
/// line and column context — so consuming one byte would eat a space rather than
/// the delimiter. Getting this wrong made a pretty-printed JSON array report a
/// phantom malformed record, because the `]` survived the consume and then
/// looked like content after the closing bracket.
fn consume_peeked<R: BufRead>(reader: &mut R) -> Result<(), DataProfilerError> {
    skip_ascii_whitespace(reader)?;
    reader.consume(1);
    Ok(())
}

/// Build a strict-mode parse error from a serde failure, at its position in the
/// document. The serde message never holds the record contents, so it is safe
/// to surface directly.
fn malformed_record_error(err: serde_json::Error, at: Position) -> DataProfilerError {
    let message = format!("malformed JSON record: {}", at.describe(&err));
    DataProfilerError::json_parsing_with_source(message, err)
}

fn consume_leading_whitespace<R: BufRead>(reader: &mut R) -> Result<Option<u8>, DataProfilerError> {
    loop {
        let mut bytes_to_consume = 0;
        let first_non_whitespace = {
            let buf = reader.fill_buf().map_err(DataProfilerError::from)?;
            if buf.is_empty() {
                return Ok(None);
            }

            let first_non_whitespace = buf.iter().find(|byte| !byte.is_ascii_whitespace()).copied();
            if first_non_whitespace.is_none() {
                bytes_to_consume = buf.len();
            }
            first_non_whitespace
        };

        if first_non_whitespace.is_some() {
            return Ok(first_non_whitespace);
        }

        reader.consume(bytes_to_consume);
    }
}

/// Feed a JSON object's fields into a [`StreamingColumnCollection`].
///
/// Columns are registered in the order the fields appear in each record, so the
/// resulting column order is the first record's field order with later-only
/// fields appended where they were first seen. Container values arrive tagged
/// as [`CellTag::Container`] and are tallied directly by `ColumnState`.
fn feed_json_object(
    obj: &JsonObject,
    scan: &mut Scan,
    known_columns: &mut Vec<String>,
    known_columns_set: &mut HashSet<String>,
    column_stats: &mut StreamingColumnCollection,
    row_buffer: &mut Vec<(Option<String>, CellTag)>,
) {
    let first_new = known_columns.len();
    for key in obj.keys() {
        if known_columns_set.insert(key.clone()) {
            known_columns.push(key.clone());
        }
    }
    // One registration for every key this object introduces.
    if known_columns.len() > first_new {
        column_stats.init_columns_with_missing(&known_columns[first_new..], scan.rows());
    }

    row_buffer.clear();
    row_buffer.reserve(known_columns.len().saturating_sub(row_buffer.capacity()));
    for column in known_columns.iter() {
        let cell = match obj.get(column) {
            Some(value) => json_value_cell(value),
            None => (None, CellTag::Absent),
        };
        row_buffer.push(cell);
    }

    scan.row(
        column_stats,
        known_columns,
        row_buffer
            .iter()
            .map(|(text, tag)| tag.cell(text.as_deref().unwrap_or(""))),
    );
}

/// Analyze JSON/JSONL data from a buffered reader using streaming statistics.
///
/// Returns `(column_profiles, streaming_stats, rows_read, malformed_lines, detected_format)`.
///
/// # Column order
///
/// Columns are returned in source order — the first record's field order, with
/// fields that only appear in later records appended in first-seen order. This
/// matches CSV (header order) and Parquet (schema order), so the same logical
/// dataset profiles to the same column order in every format.
///
/// # Examples
///
/// The second record lists its fields in a different order and adds one. The
/// first record still decides the order, and the new field is appended:
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::io::Cursor;
///
/// use dataprof_json::{JsonParserConfig, analyze_json_from_reader};
///
/// let lines = "{\"id\": 1, \"city\": \"Rome\"}\n\
///              {\"city\": \"Milan\", \"id\": 2, \"region\": \"Lombardy\"}\n";
///
/// let (profiles, _stats, rows_read, malformed_lines, format) =
///     analyze_json_from_reader(Cursor::new(lines), &JsonParserConfig::jsonl())?;
///
/// let names: Vec<&str> = profiles.iter().map(|profile| profile.name.as_str()).collect();
/// assert_eq!(names, ["id", "city", "region"]);
/// assert_eq!(rows_read, 2);
/// assert_eq!(malformed_lines, 0);
/// assert_eq!(format, dataprof_core::FileFormat::Jsonl);
///
/// // The first record has no `region`, which counts as a missing value.
/// let region = &profiles[2];
/// assert_eq!(region.total_count, 2);
/// assert_eq!(region.null_count, 1);
/// # Ok(())
/// # }
/// ```
pub fn analyze_json_from_reader<R: BufRead>(
    reader: R,
    config: &JsonParserConfig,
) -> Result<
    (
        Vec<ColumnProfile>,
        StreamingColumnCollection,
        usize,
        usize,
        FileFormat,
    ),
    DataProfilerError,
> {
    analyze_json_from_reader_with_options(reader, config, &AnalysisOptions::default())
}

/// Profile a JSON or JSONL reader with the caller's analysis options.
pub fn analyze_json_from_reader_with_options<R: BufRead>(
    reader: R,
    config: &JsonParserConfig,
    options: &AnalysisOptions,
) -> Result<
    (
        Vec<ColumnProfile>,
        StreamingColumnCollection,
        usize,
        usize,
        FileFormat,
    ),
    DataProfilerError,
> {
    options.null_values().validate()?;
    let (mut stats, scan, summary, _) =
        analyze_json_from_reader_full(reader, config, options, false)?;
    select_columns(&mut stats, options)?;
    Ok((
        reader_profiles(&stats, options),
        stats,
        scan.rows(),
        summary.malformed_lines,
        summary.format,
    ))
}

fn analyze_json_from_reader_full<R: BufRead>(
    reader: R,
    config: &JsonParserConfig,
    options: &AnalysisOptions,
    allow_columns: bool,
) -> Result<
    (
        StreamingColumnCollection,
        Scan,
        JsonScanSummary,
        Option<DataProfilerError>,
    ),
    DataProfilerError,
> {
    let mut scan = Scan::new(config.max_rows);
    let mut column_stats = StreamingColumnCollection::from_options(options);
    let mut known_columns = Vec::new();
    let mut known_columns_set = HashSet::new();
    let mut row_buffer = Vec::new();
    let mut root = JsonObject::new();
    let (summary, first_refused) = scan_json(
        reader,
        config,
        &mut scan,
        allow_columns.then_some(&mut root),
        |scan, obj| {
            feed_json_object(
                obj,
                scan,
                &mut known_columns,
                &mut known_columns_set,
                &mut column_stats,
                &mut row_buffer,
            );
        },
    )?;

    if !root.is_empty() {
        let names = root.keys().cloned().collect::<Vec<_>>();
        let columns = root
            .values()
            .map(|value| value.as_array().expect("checked column root"))
            .collect::<Vec<_>>();
        let rows = columns[0].len();
        if columns.iter().any(|column| column.len() != rows) {
            return Err(DataProfilerError::json_parsing_error(
                "JSON columns must all have the same length",
            ));
        }
        column_stats.init_columns(&names);
        for row in 0..rows {
            if scan.stop_before_record() {
                break;
            }
            row_buffer.clear();
            row_buffer.extend(columns.iter().map(|col| json_value_cell(&col[row])));
            scan.row(
                &mut column_stats,
                &names,
                row_buffer
                    .iter()
                    .map(|(text, tag)| tag.cell(text.as_deref().unwrap_or(""))),
            );
        }
    }

    Ok((column_stats, scan, summary, first_refused))
}

/// Check the options that name columns against the columns read, and keep the
/// selected ones.
fn select_columns(
    column_stats: &mut StreamingColumnCollection,
    options: &AnalysisOptions,
) -> Result<(), DataProfilerError> {
    let available = column_stats.column_names();
    if let Some(indices) = options.column_indices(&available)? {
        let selected = indices
            .into_iter()
            .map(|index| available[index].clone())
            .collect::<Vec<_>>();
        column_stats.retain_columns(&selected);
    }
    Ok(())
}

/// Analyze a JSON or JSONL file, returning a full [`ProfileReport`].
///
/// With no explicit [`JsonParserConfig::format`] the file extension decides:
/// `.json` reads as a standard document, `.jsonl` and `.ndjson` as JSON Lines,
/// and any other name falls back to sniffing the first byte.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::io::Write;
///
/// use dataprof_json::{JsonParserConfig, analyze_json_file};
///
/// let mut file = tempfile::NamedTempFile::with_suffix(".jsonl")?;
/// writeln!(file, "{{\"id\": 1, \"score\": 9.5}}")?;
/// writeln!(file, "{{\"id\": 2, \"score\": 7.0}}")?;
/// file.flush()?;
///
/// let report = analyze_json_file(file.path(), &JsonParserConfig::default())?;
///
/// assert_eq!(report.execution.rows_processed, 2);
/// assert_eq!(report.execution.columns_detected, 2);
/// assert!(report.execution.truncation_reason.is_none());
/// # Ok(())
/// # }
/// ```
pub fn analyze_json_file(
    file_path: &Path,
    config: &JsonParserConfig,
) -> Result<ProfileReport, DataProfilerError> {
    analyze_json_file_with_options(file_path, config, &AnalysisOptions::default())
}

/// Analyze a JSON or JSONL file, honouring the caller's full analysis selection.
///
/// This is the entry point that carries metric packs and locale as well as
/// dimensions and hints, so a JSON profile reports exactly the analysis the
/// caller asked for — the same selection the CSV engines apply.
pub fn analyze_json_file_with_options(
    file_path: &Path,
    config: &JsonParserConfig,
    options: &AnalysisOptions,
) -> Result<ProfileReport, DataProfilerError> {
    options.null_values().validate()?;
    // An explicit grammar wins; otherwise the file name gets a say before
    // content sniffing, which cannot tell a JSON object from a JSONL stream.
    let mut config = config.clone();
    if config.format.is_none() {
        config.format = grammar_for_extension(file_path);
    }
    let config = &config;
    dataprof_core::binary_input::reject_binary_input(file_path)?;
    let start = std::time::Instant::now();

    let file = std::fs::File::open(file_path)
        .map_err(|error| DataProfilerError::io_at(file_path, error))?;
    // Size and mtime come from the handle that is read and hashed, so they
    // describe the same file even if the path is replaced meanwhile.
    let metadata = file
        .metadata()
        .map_err(|error| DataProfilerError::io_at(file_path, error))?;
    report_from_reader(
        file,
        |format| DataSource::File {
            path: file_path.display().to_string(),
            format,
            size_bytes: metadata.len(),
            modified_at: dataprof_core::source::file_modified_at(&metadata),
            parquet_metadata: None,
            csv_metadata: None,
        },
        config,
        options,
        false,
        start,
    )
}

/// Shared report path. Only materialized bytes accept a root object of columns.
#[doc(hidden)]
pub fn report_from_reader(
    reader: impl Read,
    source: impl FnOnce(FileFormat) -> DataSource,
    config: &JsonParserConfig,
    options: &AnalysisOptions,
    allow_columns: bool,
    start: std::time::Instant,
) -> Result<ProfileReport, DataProfilerError> {
    let mut hashing = HashingReader::new(reader, config.content_digest);
    let mut buf_reader = std::io::BufReader::new(&mut hashing);
    let (mut column_stats, scan, summary, first_refused) =
        analyze_json_from_reader_full(&mut buf_reader, config, options, allow_columns)?;
    // Before the options that name columns: no column was read, so they would
    // be blamed for a fault in the data.
    if scan.rows() == 0
        && let Some(error) = first_refused
    {
        return Err(no_records_error(error, summary.format == FileFormat::Json));
    }
    select_columns(&mut column_stats, options)?;
    // Bytes buffered past a row cap were read ahead, not consumed.
    let buffered = buf_reader.buffer().len();
    let JsonScanSummary {
        malformed_lines,
        format,
        unread_after_fault,
        nested_records,
        read_ahead: scanner_ahead,
        ..
    } = summary;
    let read_ahead = (buffered + scanner_ahead) as u64;
    let file_source = source(format);
    let finished = if scan.rows() == 0 && column_stats.column_names().is_empty() {
        FinishedEvidence::empty()
    } else {
        FinishedEvidence::new(column_stats.finish_with_options(options)?, true)
    };
    let mut execution = scan
        .execution(finished.column_count(), start.elapsed().as_millis())
        .with_engine("json")
        .with_bytes_consumed(hashing.bytes_read() - read_ahead);
    if scan.rows() > 0 {
        execution = execution.with_error_count(malformed_lines);
    }
    if let Some(nested) = nested_records {
        execution = execution.with_nested_records(nested);
    }
    if unread_after_fault {
        execution = execution.with_source_exhausted(false);
    }
    Ok(finished.report(file_source, execution, options, hashing.outcome().at_end()))
}

/// The error for an input whose every record was refused. It names the first
/// one, because under the default skip policy this is the only error the caller
/// sees (#1536), and keeps that record's decoder error as its source.
fn no_records_error(mut first: DataProfilerError, json_document: bool) -> DataProfilerError {
    if let DataProfilerError::JsonParsingError { message, .. } = &mut first {
        // Nothing parsed under the JSON grammar most often means the source is
        // JSONL, so say so when the first error does not already.
        let rule = if json_document && !message.contains(JSON_DOCUMENT_RULE) {
            format!(". {JSON_DOCUMENT_RULE}")
        } else {
            String::new()
        };
        *message = format!(
            "No valid JSON records found in file \
             (every record was malformed, not a JSON object, or held an integer outside the 64-bit range). \
             First fault: {message}{rule}"
        );
    }
    first
}

/// The grammar a file name advertises, if it advertises one.
///
/// Content sniffing resolves a leading `[` on its own, but not a leading `{`:
/// that is the first byte of both a JSON object document and a JSONL file. The
/// extension is the evidence that separates them, and a `.json` file holding one
/// pretty-printed object is an ordinary thing to profile. `None` means the name
/// says nothing and the content decides.
fn grammar_for_extension(file_path: &Path) -> Option<JsonFormat> {
    let extension = file_path.extension().and_then(|ext| ext.to_str())?;
    if extension.eq_ignore_ascii_case("json") {
        Some(JsonFormat::Json)
    } else if extension.eq_ignore_ascii_case("jsonl") || extension.eq_ignore_ascii_case("ndjson") {
        Some(JsonFormat::Jsonl)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Write};
    use tempfile::NamedTempFile;

    /// A temp file with no extension, so `analyze_json_file` falls back to the
    /// JSONL grammar the way an unnamed stream does.
    fn write_file(content: &str) -> NamedTempFile {
        let mut file = NamedTempFile::new().unwrap();
        write!(file, "{}", content).unwrap();
        file.flush().unwrap();
        file
    }

    /// A temp file named `.json`, so `analyze_json_file` reads it as a standard
    /// JSON document — the grammar the extension advertises.
    fn write_json_file(content: &str) -> NamedTempFile {
        let mut file = NamedTempFile::with_suffix(".json").unwrap();
        write!(file, "{}", content).unwrap();
        file.flush().unwrap();
        file
    }

    fn write_bytes(content: &[u8]) -> NamedTempFile {
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(content).unwrap();
        file.flush().unwrap();
        file
    }

    #[test]
    fn test_scan_jsonl_detects_format_and_rows() {
        let data = b"{\"x\":1}\n{\"x\":2}\n{\"x\":3}\n";
        let mut rows = 0;

        let summary = scan_json_from_reader(
            Cursor::new(data.as_ref()),
            &JsonParserConfig::default(),
            |_| {
                rows += 1;
            },
        )
        .unwrap();

        assert_eq!(summary.format, FileFormat::Jsonl);
        assert_eq!(summary.rows_read, 3);
        assert_eq!(summary.malformed_lines, 0);
        assert_eq!(rows, 3);
    }

    #[test]
    fn test_scan_json_array_detects_format_and_rows() {
        let data = br#"[{"name":"Alice"},{"name":"Bob"}]"#;
        let mut keys = Vec::new();

        let summary = scan_json_from_reader(
            Cursor::new(data.as_ref()),
            &JsonParserConfig::default(),
            |obj| keys.push(obj.keys().cloned().collect::<Vec<_>>()),
        )
        .unwrap();

        assert_eq!(summary.format, FileFormat::Json);
        assert_eq!(summary.rows_read, 2);
        assert_eq!(keys.len(), 2);
        assert_eq!(keys[0], vec!["name".to_string()]);
    }

    #[test]
    fn test_scan_accepts_one_leading_utf8_bom_for_json_and_jsonl() {
        for (data, config, expected_format) in [
            (
                b"\xEF\xBB\xBF[{\"x\":1},{\"x\":2}]".as_slice(),
                JsonParserConfig::default(),
                FileFormat::Json,
            ),
            (
                b"\xEF\xBB\xBF{\"x\":1}\n{\"x\":2}\n".as_slice(),
                JsonParserConfig::default(),
                FileFormat::Jsonl,
            ),
        ] {
            let mut rows = 0;
            let summary = scan_json_from_reader(Cursor::new(data), &config, |_| rows += 1)
                .expect("leading UTF-8 BOM should be accepted");

            assert_eq!(rows, 2);
            assert_eq!(summary.rows_read, 2);
            assert_eq!(summary.malformed_lines, 0);
            assert_eq!(summary.format, expected_format);
        }
    }

    #[test]
    fn test_scan_does_not_strip_nonleading_or_second_utf8_bom() {
        let strict = JsonParserConfig::jsonl().with_error_policy(JsonErrorPolicy::Strict);

        for data in [
            b" \xEF\xBB\xBF{\"x\":1}\n".as_slice(),
            b"\xEF\xBB\xBF\xEF\xBB\xBF{\"x\":1}\n".as_slice(),
            b"{\"x\":1}\n\xEF\xBB\xBF{\"x\":2}\n".as_slice(),
        ] {
            scan_json_from_reader(Cursor::new(data), &strict, |_| {})
                .expect_err("only the BOM at absolute byte offset zero may be stripped");
        }
    }

    #[test]
    fn test_bom_only_input_matches_empty_input_policy() {
        for config in [JsonParserConfig::default(), JsonParserConfig::jsonl()] {
            let empty = scan_json_from_reader(Cursor::new(b""), &config, |_| {}).unwrap();
            let bom =
                scan_json_from_reader(Cursor::new(b"\xEF\xBB\xBF".as_slice()), &config, |_| {})
                    .unwrap();
            assert_eq!(bom, empty);
        }
    }

    #[test]
    fn test_json_array_container_grammar_obeys_error_policy() {
        let cases = [
            (br#"[{"x":1}"#.as_ref(), 1, "missing closing bracket"),
            (br#"[{"x":1},"#.as_ref(), 1, "comma followed by EOF"),
            (br#"[{"x":1} {"x":2}]"#.as_ref(), 1, "missing comma"),
            (br#"[{"x":1},,{"x":2}]"#.as_ref(), 1, "doubled comma"),
            (br#"[,{"x":1}]"#.as_ref(), 0, "leading comma"),
            (br#"[{"x":1},]"#.as_ref(), 1, "trailing comma"),
            (br#"[{"x":1}] trailing"#.as_ref(), 1, "trailing content"),
            (
                br#"[{"x":1}][{"x":2}]"#.as_ref(),
                1,
                "second top-level value",
            ),
        ];

        for (data, expected_rows, case) in cases {
            let skip = JsonParserConfig::json_document();
            let summary =
                scan_json_from_reader(Cursor::new(data), &skip, |_| {}).expect("tolerant scan");
            assert_eq!(summary.rows_read, expected_rows, "{case}");
            assert_eq!(summary.malformed_lines, 1, "{case}");

            let strict =
                JsonParserConfig::json_document().with_error_policy(JsonErrorPolicy::Strict);
            let err = scan_json_from_reader(Cursor::new(data), &strict, |_| {})
                .expect_err("strict mode must reject invalid array grammar");
            assert!(
                err.to_string()
                    .to_lowercase()
                    .contains("malformed json array"),
                "{case}: {err}"
            );
        }
    }

    #[test]
    fn test_json_array_max_rows_does_not_validate_unread_values() {
        let data = br#"[{"x":1},not-valid-json"#;
        let config = JsonParserConfig::json_document().with_max_rows(1);
        let summary = scan_json_from_reader(Cursor::new(data.as_ref()), &config, |_| {}).unwrap();

        assert_eq!(summary.rows_read, 1);
        assert_eq!(summary.malformed_lines, 0);
        assert!(summary.truncated);
    }

    #[test]
    fn test_scan_respects_max_rows() {
        let data = b"{\"x\":1}\n{\"x\":2}\n{\"x\":3}\n{\"x\":4}\n";
        let config = JsonParserConfig::default().with_max_rows(2);
        let mut rows = 0;

        let summary =
            scan_json_from_reader(Cursor::new(data.as_ref()), &config, |_| rows += 1).unwrap();

        assert_eq!(summary.rows_read, 2);
        assert_eq!(rows, 2);
    }

    #[test]
    fn test_scan_skips_malformed_jsonl_lines() {
        let data = b"{\"x\":1}\n{\"x\":,bad}\n{\"x\":3}\n";
        let mut rows = 0;

        let summary = scan_json_from_reader(
            Cursor::new(data.as_ref()),
            &JsonParserConfig::jsonl(),
            |_| {
                rows += 1;
            },
        )
        .unwrap();

        assert_eq!(summary.format, FileFormat::Jsonl);
        assert_eq!(summary.rows_read, 2);
        assert_eq!(summary.malformed_lines, 1);
        assert_eq!(rows, 2);
    }

    /// A pretty-printed root object is one record under the JSON grammar and a
    /// malformed record under JSONL (#486). It cannot be both: whitespace is
    /// insignificant in a JSON document and is the record delimiter in JSONL, so
    /// reading a multi-line object as JSONL would mean each of its lines is a
    /// record — none of which is valid JSON on its own.
    #[test]
    fn test_pretty_printed_root_object_is_one_row_under_the_json_grammar() {
        let data = br#"{
    "type": "FeatureCollection",
    "features": [
        {"id": 1},
        {"id": 2}
  ]
}"#;
        let mut object_field_counts = Vec::new();

        let summary = scan_json_from_reader(
            Cursor::new(data.as_ref()),
            &JsonParserConfig::json_document(),
            |obj| object_field_counts.push(obj.len()),
        )
        .unwrap();

        assert_eq!(summary.format, FileFormat::Json);
        assert_eq!(summary.rows_read, 1);
        assert_eq!(summary.malformed_lines, 0);
        assert_eq!(object_field_counts, vec![2]);
    }

    #[test]
    fn test_pretty_printed_root_object_is_not_valid_jsonl() {
        let data = br#"{
    "type": "FeatureCollection"
}"#;
        let err = scan_json_from_reader(
            Cursor::new(data.as_ref()),
            &JsonParserConfig::jsonl().with_error_policy(JsonErrorPolicy::Strict),
            |_| {},
        )
        .expect_err("a record spanning lines is not JSONL");

        assert!(
            err.to_string().contains("malformed JSON record"),
            "{err}, expected the malformed category"
        );
    }

    /// Every JSON value that is not an object, so none of them can be a row.
    /// Numbers are listed twice on purpose: they are the one value serde reads
    /// from a reader by peeking one byte past the end.
    const NON_OBJECT_VALUES: &[(&str, &str)] = &[
        ("null", "null"),
        ("boolean", "true"),
        ("number", "42"),
        ("number", "-1.5e3"),
        ("string", r#""text""#),
        ("array", "[1, 2]"),
    ];

    #[test]
    fn test_jsonl_counts_non_object_records_and_keeps_scanning() {
        for (kind, value) in NON_OBJECT_VALUES {
            let data = format!("{{\"id\":1}}\n{value}\n{{\"id\":2}}\n");
            let mut rows = 0;

            let summary = scan_json_from_reader(
                Cursor::new(data.as_bytes()),
                &JsonParserConfig::jsonl(),
                |_| rows += 1,
            )
            .unwrap();

            assert_eq!(summary.rows_read, 2, "{kind}: record after it was lost");
            assert_eq!(summary.malformed_lines, 1, "{kind}: was silently dropped");
            assert_eq!(rows, 2, "{kind}");
        }
    }

    #[test]
    fn test_json_array_counts_non_object_elements_and_keeps_scanning() {
        for (kind, value) in NON_OBJECT_VALUES {
            let data = format!("[{{\"id\":1}}, {value}, {{\"id\":2}}]");
            let mut rows = 0;

            let summary = scan_json_from_reader(
                Cursor::new(data.as_bytes()),
                &JsonParserConfig::json_document(),
                |_| rows += 1,
            )
            .unwrap();

            assert_eq!(summary.rows_read, 2, "{kind}: element after it was lost");
            assert_eq!(summary.malformed_lines, 1, "{kind}: was silently dropped");
            assert_eq!(rows, 2, "{kind}");
        }
    }

    #[test]
    fn test_strict_policy_rejects_the_first_non_object_record() {
        for (kind, value) in NON_OBJECT_VALUES {
            for (config, data, place) in [
                (
                    JsonParserConfig::jsonl(),
                    format!("{{\"id\":1}}\n{value}\n{{\"id\":2}}\n"),
                    "on line 2",
                ),
                (
                    JsonParserConfig::json_document(),
                    format!("[{{\"id\":1}}, {value}, {{\"id\":2}}]"),
                    "at position 2",
                ),
            ] {
                let config = config.with_error_policy(JsonErrorPolicy::Strict);
                let err = scan_json_from_reader(Cursor::new(data.as_bytes()), &config, |_| {})
                    .expect_err("{kind}: strict mode must reject a non-object record");

                let message = err.to_string();
                assert!(message.contains("non-object JSON record"), "{message}");
                assert!(message.contains(place), "{message}");
                assert!(message.contains(&format!("found {kind}")), "{message}");
            }
        }
    }

    #[test]
    fn test_number_element_does_not_swallow_the_array_delimiter() {
        // serde ends a number by peeking one byte past it and drops that byte
        // with the deserializer; here it is the `,` the array scanner needs.
        let data = br#"[{"id":1}, 1, 2, 3, {"id":2}, 4, {"id":3}]"#;
        let mut rows = 0;

        let summary = scan_json_from_reader(
            Cursor::new(data.as_ref()),
            &JsonParserConfig::json_document(),
            |_| rows += 1,
        )
        .unwrap();

        assert_eq!(summary.rows_read, 3);
        assert_eq!(summary.malformed_lines, 4);
        assert_eq!(rows, 3);
    }

    #[test]
    fn test_number_shaped_garbage_stays_a_malformed_record() {
        // `1.2.3` is read by the byte-wise number scanner but is not a number,
        // so it must not be reported as a valid non-object record.
        let data = b"{\"id\":1}\n1.2.3\n";
        let config = JsonParserConfig::jsonl().with_error_policy(JsonErrorPolicy::Strict);
        let err = scan_json_from_reader(Cursor::new(data.as_ref()), &config, |_| {})
            .expect_err("number-shaped garbage should be malformed");

        assert!(
            err.to_string().contains("malformed JSON record"),
            "{err}, expected the malformed category"
        );
    }

    #[test]
    fn test_input_of_only_non_object_records_fails() {
        let file = write_file("\"just a string\"\n1\n[2]\n");
        let err = analyze_json_file(file.path(), &JsonParserConfig::jsonl())
            .expect_err("nothing profileable should not return a clean empty profile");

        assert!(
            err.to_string().contains("No valid JSON records found"),
            "{err}"
        );
    }

    #[test]
    /// The JSON grammar accepts both shapes that carry records, so a bare object
    /// is one row rather than an error (#486).
    fn test_json_grammar_reads_a_bare_object_as_one_row() {
        let data = br#"{"x":1}"#;
        let mut rows = 0;
        let summary = scan_json_from_reader(
            Cursor::new(data.as_ref()),
            &JsonParserConfig::json_document(),
            |_| rows += 1,
        )
        .unwrap();

        assert_eq!(summary.rows_read, 1);
        assert_eq!(summary.malformed_lines, 0);
        assert_eq!(rows, 1);
    }

    #[test]
    /// Several objects back to back are not a JSON document. The error names
    /// the option that reads them, because this is what a JSONL file looks like
    /// when it is read with the wrong grammar.
    fn test_json_grammar_rejects_concatenated_objects() {
        let data = br#"{"x":1}{"x":2}"#;
        let err = scan_json_from_reader(
            Cursor::new(data.as_ref()),
            &JsonParserConfig::json_document().with_error_policy(JsonErrorPolicy::Strict),
            |_| {},
        )
        .expect_err("two objects are not one JSON document");

        let message = err.to_string();
        assert!(message.contains("malformed JSON document"), "{message}");
        assert!(message.contains("format=\"jsonl\""), "{message}");
    }

    #[test]
    fn test_analyze_json_from_reader_jsonl_streaming() {
        let data = b"{\"x\":1,\"y\":\"a\"}\n{\"x\":2,\"y\":\"b\"}\n{\"x\":3,\"y\":\"c\"}\n";
        let cursor = Cursor::new(data.as_ref());
        let config = JsonParserConfig::default();

        let (profiles, _stats, rows, _malformed, format) =
            analyze_json_from_reader(cursor, &config).unwrap();
        assert_eq!(format, FileFormat::Jsonl);
        assert_eq!(rows, 3);
        assert_eq!(profiles.len(), 2);
    }

    #[test]
    fn test_analyze_json_from_reader_json_array() {
        let data = br#"[{"name":"Alice","age":25},{"name":"Bob","age":30}]"#;
        let cursor = Cursor::new(data.as_ref());
        let config = JsonParserConfig::default();

        let (profiles, _stats, rows, _malformed, format) =
            analyze_json_from_reader(cursor, &config).unwrap();
        assert_eq!(format, FileFormat::Json);
        assert_eq!(rows, 2);
        assert_eq!(profiles.len(), 2);
    }

    #[test]
    fn test_integer_negative_zero_profiles_as_integer_zero_in_every_shape() {
        for (data, config) in [
            (
                &b"[{\"v\":0},{\"v\":-0}]"[..],
                JsonParserConfig::json_document(),
            ),
            (&b"{\"v\":0}\n{\"v\":-0}\n"[..], JsonParserConfig::jsonl()),
            (&b"{\"v\":-0}"[..], JsonParserConfig::json_document()),
        ] {
            let (profiles, _stats, _rows, _malformed, _format) =
                analyze_json_from_reader(Cursor::new(data), &config).unwrap();
            assert_eq!(
                profiles[0].data_type,
                dataprof_core::DataType::Integer,
                "{data:?}"
            );
            assert_eq!(profiles[0].unique_count, Some(1), "{data:?}");
        }
    }

    #[test]
    fn test_analyze_json_from_reader_max_rows() {
        let data = b"{\"x\":1}\n{\"x\":2}\n{\"x\":3}\n{\"x\":4}\n{\"x\":5}\n";
        let cursor = Cursor::new(data.as_ref());
        let config = JsonParserConfig::default().with_max_rows(3);

        let (_profiles, _stats, rows, _malformed, _format) =
            analyze_json_from_reader(cursor, &config).unwrap();
        assert_eq!(rows, 3);
    }

    #[test]
    fn test_analyze_json_from_reader_missing_fields() {
        let data = b"{\"a\":1,\"b\":2}\n{\"a\":3}\n";
        let cursor = Cursor::new(data.as_ref());
        let config = JsonParserConfig::jsonl();

        let (profiles, _stats, rows, _malformed, _format) =
            analyze_json_from_reader(cursor, &config).unwrap();
        assert_eq!(rows, 2);

        let col_b = profiles.iter().find(|profile| profile.name == "b").unwrap();
        assert_eq!(col_b.total_count, 2);
    }

    #[test]
    fn test_identical_records_count_as_duplicates_across_a_late_key() {
        // Records 1 and 3 are byte-identical; `b` is only discovered between
        // them. Signing a row against whatever columns happened to be known at
        // the time would make the two look different and report no duplicate.
        let data = b"{\"a\": \"x\"}\n{\"a\": \"x\", \"b\": \"y\"}\n{\"a\": \"x\"}\n";
        let cursor = Cursor::new(data.as_ref());
        let config = JsonParserConfig::jsonl();

        let (_profiles, stats, rows, _malformed, _format) =
            analyze_json_from_reader(cursor, &config).unwrap();
        assert_eq!(rows, 3);

        let summary = stats
            .row_duplicate_summary()
            .expect("three rows were observed");
        assert_eq!(summary.rows_checked, 3);
        assert_eq!(summary.duplicate_rows, 1);
        assert!(!summary.approximate);
    }

    #[test]
    fn test_a_late_key_does_not_invent_duplicates() {
        // The counterpart guard: collapsing the trailing absent field must not
        // merge rows that differ in the columns they do share.
        let data = b"{\"a\": \"x\"}\n{\"a\": \"x\", \"b\": \"y\"}\n{\"a\": \"z\"}\n";
        let cursor = Cursor::new(data.as_ref());
        let config = JsonParserConfig::jsonl();

        let (_profiles, stats, _rows, _malformed, _format) =
            analyze_json_from_reader(cursor, &config).unwrap();

        let summary = stats
            .row_duplicate_summary()
            .expect("three rows were observed");
        assert_eq!(summary.duplicate_rows, 0);
    }

    #[test]
    fn test_analyze_json_file_quality_report() {
        let file = write_file(r#"[{"x":1},{"x":2}]"#);
        let config = JsonParserConfig::default();
        let report = analyze_json_file(file.path(), &config).unwrap();

        assert_eq!(report.execution.rows_processed, 2);
        assert_eq!(report.column_profiles.len(), 1);
        assert!(report.quality_score().unwrap() >= 0.0);
    }

    #[test]
    fn test_jsonl_skips_malformed_lines() {
        let data = b"{\"x\":1}\n{\"x\":,malformed}\n{\"x\":3}\n";
        let cursor = Cursor::new(data.as_ref());
        let config = JsonParserConfig::jsonl();

        let (profiles, _stats, rows, _malformed, format) =
            analyze_json_from_reader(cursor, &config).unwrap();
        assert_eq!(format, FileFormat::Jsonl);
        assert_eq!(rows, 2);
        assert_eq!(profiles[0].total_count, 2);
    }

    #[test]
    fn test_strict_policy_errors_on_malformed_jsonl() {
        // Malformed in first / middle / last position all abort under Strict.
        for data in [
            b"not-json\n{\"x\":1}\n{\"x\":2}\n".as_ref(),
            b"{\"x\":1}\nnot-json\n{\"x\":2}\n".as_ref(),
            b"{\"x\":1}\n{\"x\":2}\nnot-json\n".as_ref(),
        ] {
            let config = JsonParserConfig::jsonl().with_error_policy(JsonErrorPolicy::Strict);
            let err = scan_json_from_reader(Cursor::new(data), &config, |_| {})
                .expect_err("strict mode must reject malformed records");
            let message = err.to_string().to_lowercase();
            assert!(message.contains("malformed json record"), "got: {message}");
            // The offending record text must never be echoed back.
            assert!(
                !err.to_string().contains("not-json"),
                "leaked record: {err}"
            );
        }
    }

    #[test]
    fn test_tolerant_policy_counts_skipped_records() {
        let data = b"{\"x\":1}\nnot-json\n{\"x\":2}\n";
        let config = JsonParserConfig::jsonl(); // default Skip
        let summary = scan_json_from_reader(Cursor::new(data.as_ref()), &config, |_| {}).unwrap();
        assert_eq!(summary.rows_read, 2);
        assert_eq!(summary.malformed_lines, 1);
    }

    #[test]
    fn test_blank_lines_are_not_counted_as_malformed() {
        let data = b"{\"x\":1}\n\n   \n{\"x\":2}\n";
        for policy in [JsonErrorPolicy::Skip, JsonErrorPolicy::Strict] {
            let config = JsonParserConfig::jsonl().with_error_policy(policy);
            let summary =
                scan_json_from_reader(Cursor::new(data.as_ref()), &config, |_| {}).unwrap();
            assert_eq!(summary.rows_read, 2, "policy {policy:?}");
            assert_eq!(summary.malformed_lines, 0, "policy {policy:?}");
        }
    }

    #[test]
    fn test_truncated_final_record_obeys_error_policy() {
        let data = b"{\"x\":1}\n{\"x\":2";

        let skip = JsonParserConfig::jsonl().with_error_policy(JsonErrorPolicy::Skip);
        let summary = scan_json_from_reader(Cursor::new(data.as_ref()), &skip, |_| {}).unwrap();
        assert_eq!(summary.rows_read, 1);
        assert_eq!(summary.malformed_lines, 1);

        let strict = JsonParserConfig::jsonl().with_error_policy(JsonErrorPolicy::Strict);
        let err = scan_json_from_reader(Cursor::new(data.as_ref()), &strict, |_| {})
            .expect_err("strict mode must reject an incomplete trailing record");
        assert!(
            err.to_string()
                .to_lowercase()
                .contains("malformed json record")
        );
    }

    #[test]
    fn test_all_malformed_file_fails() {
        let file = write_file("not-json\nalso-bad\n");
        let config = JsonParserConfig::jsonl();
        let err = analyze_json_file(file.path(), &config)
            .expect_err("a file with no valid records must fail");
        let message = err.to_string().to_lowercase();
        assert!(message.contains("no valid json records"), "got: {message}");
    }

    #[test]
    fn test_tolerant_file_reports_error_count() {
        let file = write_file("{\"x\":1}\nnot-json\n{\"x\":2}\n");
        let config = JsonParserConfig::jsonl();
        let report = analyze_json_file(file.path(), &config).unwrap();
        assert_eq!(report.execution.rows_processed, 2);
        assert_eq!(report.execution.error_count, 1);
    }

    #[test]
    fn test_strict_file_errors_on_malformed() {
        let file = write_file("{\"x\":1}\nnot-json\n{\"x\":2}\n");
        let config = JsonParserConfig::jsonl().with_error_policy(JsonErrorPolicy::Strict);
        let err = analyze_json_file(file.path(), &config)
            .expect_err("strict mode must reject the malformed record");
        assert!(
            err.to_string()
                .to_lowercase()
                .contains("malformed json record")
        );
    }

    #[test]
    fn test_analyze_json_with_large_leading_whitespace() {
        let data = format!("{}[{{\"x\":1}}]", " ".repeat(10_000));
        let cursor = Cursor::new(data.into_bytes());
        let config = JsonParserConfig::default();

        let (_profiles, _stats, rows, malformed, format) =
            analyze_json_from_reader(cursor, &config).unwrap();
        assert_eq!(format, FileFormat::Json);
        assert_eq!(rows, 1);
        assert_eq!(malformed, 0);
    }

    #[test]
    fn test_analyze_json_array() {
        let json = write_file(r#"[{"name":"Alice","age":25},{"name":"Bob","age":30}]"#);
        let config = JsonParserConfig::default();
        let report = analyze_json_file(json.path(), &config).unwrap();
        let profiles = &report.column_profiles;

        assert_eq!(profiles.len(), 2);
        let names: Vec<&str> = profiles
            .iter()
            .map(|profile| profile.name.as_str())
            .collect();
        assert!(names.contains(&"name"));
        assert!(names.contains(&"age"));

        let age = profiles
            .iter()
            .find(|profile| profile.name == "age")
            .unwrap();
        assert_eq!(age.total_count, 2);
        assert_eq!(age.null_count, 0);
    }

    #[test]
    fn test_analyze_jsonl() {
        let jsonl = write_file("{\"x\":1}\n{\"x\":2}\n{\"x\":3}\n");
        let config = JsonParserConfig::default();
        let report = analyze_json_file(jsonl.path(), &config).unwrap();
        let profiles = &report.column_profiles;

        assert_eq!(profiles.len(), 1);
        assert_eq!(profiles[0].name, "x");
        assert_eq!(profiles[0].total_count, 3);
    }

    #[test]
    fn test_analyze_json_with_nulls() {
        let json = write_file(r#"[{"a":"hello","b":1},{"a":null,"b":2},{"a":"world","b":null}]"#);
        let config = JsonParserConfig::default();
        let report = analyze_json_file(json.path(), &config).unwrap();
        let profiles = &report.column_profiles;

        let col_a = profiles.iter().find(|profile| profile.name == "a").unwrap();
        assert_eq!(col_a.null_count, 1);

        let col_b = profiles.iter().find(|profile| profile.name == "b").unwrap();
        assert_eq!(col_b.null_count, 1);
    }

    #[test]
    fn test_analyze_json_with_missing_fields() {
        let json = write_file(r#"[{"a":1,"b":2},{"a":3}]"#);
        let config = JsonParserConfig::default();
        let report = analyze_json_file(json.path(), &config).unwrap();
        let profiles = &report.column_profiles;

        let col_b = profiles.iter().find(|profile| profile.name == "b").unwrap();
        assert_eq!(col_b.total_count, 2);
    }

    /// Deliberately non-alphabetical field order: sorting would give
    /// `active, amount, date, id`, so any re-sort is visible.
    const UNSORTED_FIELDS: &str = r#"{"id":1,"amount":12.5,"active":true,"date":"2026-07-23"}"#;
    const UNSORTED_ORDER: [&str; 4] = ["id", "amount", "active", "date"];

    fn profile_names(report: &ProfileReport) -> Vec<&str> {
        report
            .column_profiles
            .iter()
            .map(|profile| profile.name.as_str())
            .collect()
    }

    #[test]
    fn test_json_column_order_follows_source_not_alphabet() {
        let array = write_file(&format!("[{UNSORTED_FIELDS},{UNSORTED_FIELDS}]"));
        let jsonl = write_file(&format!("{UNSORTED_FIELDS}\n{UNSORTED_FIELDS}\n"));

        for file in [&array, &jsonl] {
            let report = analyze_json_file(file.path(), &JsonParserConfig::default()).unwrap();
            assert_eq!(profile_names(&report), UNSORTED_ORDER);
        }
    }

    #[test]
    fn test_json_column_order_appends_later_keys_in_first_seen_order() {
        // Each record introduces two keys in reverse-alphabetical order, so
        // sorting would reshuffle both the leading pair and the appended pair.
        let data = b"{\"zulu\":1,\"mike\":2}\n{\"zulu\":3,\"mike\":4,\"delta\":5,\"alpha\":6}\n";
        let file = write_bytes(data);
        let report = analyze_json_file(file.path(), &JsonParserConfig::jsonl()).unwrap();

        assert_eq!(profile_names(&report), ["zulu", "mike", "delta", "alpha"]);
    }

    #[test]
    fn test_json_column_order_survives_report_serialization() {
        let file = write_file(&format!("[{UNSORTED_FIELDS}]"));
        let report = analyze_json_file(file.path(), &JsonParserConfig::default()).unwrap();

        let json = serde_json::to_string(&report).unwrap();
        let restored: Value = serde_json::from_str(&json).unwrap();
        let names: Vec<&str> = restored["column_profiles"]
            .as_array()
            .unwrap()
            .iter()
            .map(|profile| profile["name"].as_str().unwrap())
            .collect();

        assert_eq!(names, UNSORTED_ORDER);
    }

    #[test]
    fn test_analyze_json_backfills_columns_discovered_after_first_row() {
        let json = write_file(r#"[{"a":1},{"a":2,"b":3}]"#);
        let config = JsonParserConfig::default();
        let report = analyze_json_file(json.path(), &config).unwrap();
        let col_b = report
            .column_profiles
            .iter()
            .find(|profile| profile.name == "b")
            .unwrap();

        assert_eq!(col_b.total_count, 2);
        assert_eq!(col_b.null_count, 1);
        assert_eq!(col_b.unique_count, Some(1));
    }

    #[test]
    fn test_analyze_json_empty_array() {
        let json = write_file("[]");
        let config = JsonParserConfig::default();
        let report = analyze_json_file(json.path(), &config).unwrap();
        assert!(report.column_profiles.is_empty());
        // An empty dataset has nothing to assess: no score is fabricated.
        assert_eq!(report.quality_score(), None);
    }

    #[test]
    fn test_analyze_json_malformed_returns_error() {
        let json = write_file("this is entirely invalid json");
        let config = JsonParserConfig::default();
        let err = analyze_json_file(json.path(), &config)
            .expect_err("malformed JSON should return an error");

        let message = err.to_string().to_lowercase();
        assert!(message.contains("malformed") && message.contains("json"));
    }

    #[test]
    fn test_analyze_json_file_detects_format() {
        let json_array = write_file(r#"[{"x":1}]"#);
        let config = JsonParserConfig::default();
        let report = analyze_json_file(json_array.path(), &config).unwrap();
        assert!(matches!(
            report.data_source,
            DataSource::File {
                format: FileFormat::Json,
                ..
            }
        ));

        let jsonl = write_file("{\"x\":1}\n{\"x\":2}\n");
        let report = analyze_json_file(jsonl.path(), &config).unwrap();
        assert!(matches!(
            report.data_source,
            DataSource::File {
                format: FileFormat::Jsonl,
                ..
            }
        ));
    }

    #[test]
    fn test_bom_prefixed_file_preserves_source_size() {
        let data = b"\xEF\xBB\xBF[{\"x\":1}]";
        let json = write_bytes(data);
        let report = analyze_json_file(json.path(), &JsonParserConfig::json_document()).unwrap();

        assert_eq!(report.execution.rows_processed, 1);
        assert!(matches!(
            report.data_source,
            DataSource::File {
                format: FileFormat::Json,
                size_bytes,
                ..
            } if size_bytes == data.len() as u64
        ));
    }

    #[test]
    fn test_analyze_json_file_empty() {
        let json = write_file("");
        let config = JsonParserConfig::default();
        let report = analyze_json_file(json.path(), &config).unwrap();
        assert_eq!(report.execution.rows_processed, 0);
        assert!(report.column_profiles.is_empty());
    }

    #[test]
    fn test_analyze_json_boolean_and_nested() {
        let json =
            write_file(r#"[{"flag":true,"nested":{"a":1}},{"flag":false,"nested":{"b":2}}]"#);
        let config = JsonParserConfig::default();
        let report = analyze_json_file(json.path(), &config).unwrap();
        let profiles = &report.column_profiles;

        let flag = profiles
            .iter()
            .find(|profile| profile.name == "flag")
            .unwrap();
        assert_eq!(flag.total_count, 2);

        let nested = profiles
            .iter()
            .find(|profile| profile.name == "nested")
            .unwrap();
        assert_eq!(nested.total_count, 2);
    }

    #[test]
    fn test_single_root_object_compact_yields_one_row() {
        let data = br#"{"type":"FeatureCollection","features":[1,2,3]}"#;
        let cursor = Cursor::new(data.as_ref());
        let config = JsonParserConfig::default();

        let (profiles, _stats, rows, malformed, _format) =
            analyze_json_from_reader(cursor, &config).unwrap();
        assert_eq!(rows, 1);
        assert_eq!(malformed, 0);
        assert_eq!(profiles.len(), 2);

        let names: Vec<&str> = profiles
            .iter()
            .map(|profile| profile.name.as_str())
            .collect();
        assert!(names.contains(&"type"));
        assert!(names.contains(&"features"));
    }

    #[test]
    fn test_jsonl_multi_object_still_works() {
        let data = b"{\"x\":1}\n{\"x\":2}\n{\"x\":3}\n";
        let cursor = Cursor::new(data.as_ref());
        let config = JsonParserConfig::default();

        let (_profiles, _stats, rows, _malformed, format) =
            analyze_json_from_reader(cursor, &config).unwrap();
        assert_eq!(format, FileFormat::Jsonl);
        assert_eq!(rows, 3);
    }

    #[test]
    fn test_single_root_object_via_analyze_json_file() {
        let file =
            write_json_file(r#"{"type":"FeatureCollection","features":[{"id":1},{"id":2}]}"#);
        let config = JsonParserConfig::default();
        let report = analyze_json_file(file.path(), &config).unwrap();

        assert_eq!(report.execution.rows_processed, 1);
        assert_eq!(report.column_profiles.len(), 2);
    }

    #[test]
    fn test_single_root_object_pretty_printed_yields_one_row() {
        let data = br#"{
  "type": "FeatureCollection",
  "features": [
    {"id": 1},
    {"id": 2}
  ]
}"#;
        let cursor = Cursor::new(data.as_ref());
        // A reader has no file name, so the grammar cannot be inferred and is
        // named explicitly; `analyze_json_file` takes it from the extension.
        let config = JsonParserConfig::json_document();

        let (profiles, _stats, rows, malformed, format) =
            analyze_json_from_reader(cursor, &config).unwrap();
        assert_eq!(format, FileFormat::Json);
        assert_eq!(rows, 1);
        assert_eq!(malformed, 0);
        assert_eq!(profiles.len(), 2);
    }

    #[test]
    fn test_single_root_object_pretty_printed_via_analyze_json_file() {
        let file = write_json_file(
            "{\n  \"type\": \"FeatureCollection\",\n  \"features\": [\n    {\"id\": 1},\n    {\"id\": 2}\n  ]\n}\n",
        );
        let config = JsonParserConfig::default();
        let report = analyze_json_file(file.path(), &config).unwrap();

        assert_eq!(report.execution.rows_processed, 1);
        assert_eq!(report.column_profiles.len(), 2);
    }
}

/// Compiles the README examples as doctests, without showing the README twice.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
