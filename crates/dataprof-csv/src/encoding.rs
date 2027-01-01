//! Explicit CSV decoding and diagnosis for text that failed UTF-8 decoding.

use dataprof_core::{CsvEncoding, DataProfilerError};
use std::io::{self, BufRead, BufReader, Cursor, Read};
use std::path::Path;

use crate::{SkippedLines, skip_lines};

/// A byte-oriented CSV parser needs syntax bytes that survive decoding.
pub fn validate_csv_syntax(
    encoding: Option<CsvEncoding>,
    delimiter: u8,
    quote: u8,
) -> Result<(), DataProfilerError> {
    if encoding.is_some_and(CsvEncoding::is_legacy) && (!delimiter.is_ascii() || !quote.is_ascii())
    {
        return Err(DataProfilerError::invalid_config(
            "CSV delimiter and quote must be ASCII for Latin-1 or Windows-1252.",
            "Choose an ASCII delimiter and quote for the selected encoding.",
        ));
    }
    Ok(())
}

fn decode_legacy_byte(encoding: CsvEncoding, byte: u8) -> char {
    // Preserve the five unassigned Windows-1252 bytes as their C1 controls.
    const C1: [char; 32] = [
        '€', '\u{81}', '‚', 'ƒ', '„', '…', '†', '‡', 'ˆ', '‰', 'Š', '‹', 'Œ', '\u{8d}', 'Ž',
        '\u{8f}', '\u{90}', '‘', '’', '“', '”', '•', '–', '—', '˜', '™', 'š', '›', 'œ', '\u{9d}',
        'ž', 'Ÿ',
    ];
    if encoding == CsvEncoding::Windows1252 && (0x80..=0x9f).contains(&byte) {
        C1[usize::from(byte - 0x80)]
    } else {
        char::from(byte)
    }
}

/// Translate a decoded UTF-8 offset relative to the reader's current position
/// to the corresponding source-byte offset.
///
/// With a legacy encoding this consumes the bytes before the returned offset.
/// A position inside an expanded character leaves its original byte unread.
/// An offset beyond the decoded stream returns the source length at EOF.
/// For UTF-8 the offset is returned unchanged and the reader is untouched.
pub fn raw_csv_byte_offset(
    mut source: impl BufRead,
    encoding: CsvEncoding,
    mut decoded_offset: u64,
) -> io::Result<u64> {
    if !encoding.is_legacy() {
        return Ok(decoded_offset);
    }

    let mut raw_offset = 0;
    while decoded_offset != 0 {
        let chunk = source.fill_buf()?;
        if chunk.is_empty() {
            break;
        }
        for (index, &byte) in chunk.iter().enumerate() {
            let width = decode_legacy_byte(encoding, byte).len_utf8() as u64;
            if decoded_offset < width {
                source.consume(index);
                return Ok(raw_offset + index as u64);
            }
            decoded_offset -= width;
        }
        let count = chunk.len();
        source.consume(count);
        raw_offset += count as u64;
    }
    Ok(raw_offset)
}

/// Normalize opted-in single-byte CSV to UTF-8 in bounded chunks.
/// UTF-8 and unset only forward the original read, including its errors.
pub struct CsvTextReader<R> {
    inner: R,
    legacy: Option<LegacyBuffer>,
}

struct LegacyBuffer {
    encoding: CsvEncoding,
    input: Box<[u8]>,
    output: Vec<u8>,
    start: usize,
}

impl<R> CsvTextReader<R> {
    pub fn new(inner: R, encoding: Option<CsvEncoding>) -> Self {
        let legacy = encoding
            .filter(|value| value.is_legacy())
            .map(|encoding| LegacyBuffer {
                encoding,
                input: vec![0; 8192].into_boxed_slice(),
                output: Vec::with_capacity(3 * 8192),
                start: 0,
            });
        Self { inner, legacy }
    }
}

impl<R: Read> Read for CsvTextReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let Some(legacy) = &mut self.legacy else {
            return self.inner.read(buf);
        };
        if buf.is_empty() {
            return Ok(0);
        }
        if legacy.start == legacy.output.len() {
            let n = self.inner.read(&mut legacy.input)?;
            legacy.output.clear();
            legacy.start = 0;
            for &byte in &legacy.input[..n] {
                let mut scratch = [0; 4];
                let utf8 = decode_legacy_byte(legacy.encoding, byte).encode_utf8(&mut scratch);
                legacy.output.extend_from_slice(utf8.as_bytes());
            }
        }
        let count = buf.len().min(legacy.output.len() - legacy.start);
        buf[..count].copy_from_slice(&legacy.output[legacy.start..legacy.start + count]);
        legacy.start += count;
        Ok(count)
    }
}

/// What [`diagnose_non_utf8`] found about a file that failed UTF-8 decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodingDiagnostic {
    /// Best-effort encoding guess (e.g. `"latin-1"`, `"windows-1252"`, `"utf-16le"`).
    pub guess: &'static str,
    /// Byte offset of the first invalid UTF-8 sequence, when found within the
    /// sampled prefix. `None` means the sampled prefix was valid UTF-8 and the
    /// offending byte lies further into the file.
    pub first_invalid_byte: Option<usize>,
}

impl EncodingDiagnostic {
    /// Human-readable detail for an error message, without echoing file contents.
    pub fn detail(&self) -> String {
        // Plain ASCII only: this string ends up in an encoding-error message that
        // may be printed to a non-UTF-8 terminal, so it must never add mojibake.
        match self.first_invalid_byte {
            Some(offset) => format!(
                "looks like {}; first invalid UTF-8 byte at offset {offset}",
                self.guess
            ),
            None => format!(
                "looks like {}; contains bytes that are not valid UTF-8",
                self.guess
            ),
        }
    }

    #[doc(hidden)]
    pub fn into_error(self, path: &str) -> DataProfilerError {
        DataProfilerError::EncodingError {
            path: path.into(),
            detail: self.detail(),
            guess: self.guess.into(),
        }
    }
}

fn bom_diagnostic(prefix: &[u8]) -> Option<EncodingDiagnostic> {
    let (guess, offset) = match prefix {
        [0xFF, 0xFE, 0, 0, ..] => ("utf-32le", 0),
        [0, 0, 0xFE, 0xFF, ..] => ("utf-32be", 2),
        [0xFF, 0xFE, ..] => ("utf-16le", 0),
        [0xFE, 0xFF, ..] => ("utf-16be", 0),
        _ => return None,
    };
    Some(EncodingDiagnostic {
        guess,
        first_invalid_byte: Some(offset),
    })
}

/// Check the source's byte order mark before removing any preamble. An
/// explicit legacy encoding interprets the same bytes as single-byte text.
#[doc(hidden)]
pub fn prepare_csv<R: Read>(
    reader: R,
    lines: u64,
    encoding: Option<CsvEncoding>,
    label: &str,
) -> Result<(impl BufRead + use<R>, SkippedLines), DataProfilerError> {
    let mut reader = BufReader::new(reader);
    let mut prefix = Vec::new();
    if !encoding.is_some_and(CsvEncoding::is_legacy) {
        let diagnostic = loop {
            match reader.fill_buf() {
                Ok(head) if head.len() < 4 && matches!(head.first(), Some(0 | 0xFE | 0xFF)) => {
                    // A forward-only reader can split the mark across reads.
                    reader.by_ref().take(4).read_to_end(&mut prefix)?;
                    break bom_diagnostic(&prefix);
                }
                Ok(head) => break bom_diagnostic(head),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        };
        if let Some(diagnostic) = diagnostic {
            return Err(diagnostic.into_error(label));
        }
    }
    let mut reader = Cursor::new(prefix).chain(reader);
    let skipped = skip_lines(&mut reader, lines)?;
    Ok((reader, skipped))
}

/// Prefix budget for [`diagnose_non_utf8`]. Up to three additional bytes finish
/// a UTF-8 sequence crossing its boundary, keeping the error path bounded.
const ENCODING_SNIFF_LIMIT: usize = 1 << 20; // 1 MiB

/// Inspect a file that failed UTF-8 decoding and guess its encoding.
///
/// Returns `None` when the sampled prefix is valid UTF-8 (so a failure that is
/// *not* an encoding problem is never mislabeled as one). A UTF-16 or UTF-32
/// BOM is reported directly; otherwise a byte in `0x80..=0x9F` points at windows-1252
/// and anything else at latin-1 — a best-effort guess, not a definitive verdict.
pub fn diagnose_non_utf8(path: &Path) -> Option<EncodingDiagnostic> {
    // decode-audit: unknown — this runs only to enrich an error the caller
    // already has. If the file cannot be reopened/read for sniffing, returning
    // None keeps that original engine error, so the failure is surfaced, not lost.
    diagnose_reader(std::fs::File::open(path).ok()?)
}

/// [`diagnose_reader`] for a CSV source read after `lines` skipped lines: a
/// byte in those lines is not why the read failed, and the reported offset
/// still counts them.
#[doc(hidden)]
pub fn diagnose_reader_after(source: impl Read, lines: u64) -> Option<EncodingDiagnostic> {
    let mut source = io::BufReader::new(source);
    // decode-audit: unknown -- a read failure abandons the guess and preserves
    // the caller's original error, as in `diagnose_reader`.
    let head = source.fill_buf().ok()?;
    if lines == 0 || bom_diagnostic(head).is_some() {
        return diagnose_reader(source);
    }
    // decode-audit: unknown -- as above.
    let skipped = crate::skip_lines(&mut source, lines).ok()?;
    let mut diagnostic = diagnose_reader(source)?;
    diagnostic.first_invalid_byte = diagnostic
        .first_invalid_byte
        .map(|offset| offset + skipped.bytes as usize);
    Some(diagnostic)
}

#[doc(hidden)]
pub fn diagnose_reader(mut file: impl Read) -> Option<EncodingDiagnostic> {
    let mut sample = Vec::new();
    // decode-audit: unknown — as above; a read failure abandons the guess and
    // preserves the caller's original error rather than swallowing it.
    file.by_ref()
        .take(ENCODING_SNIFF_LIMIT as u64)
        .read_to_end(&mut sample)
        .ok()?;

    if let Some(diagnostic) = bom_diagnostic(&sample) {
        return Some(diagnostic);
    }

    // A valid-UTF-8 prefix means the fault, if any, is beyond the sample — do not
    // claim an encoding problem we cannot see.
    // A capped prefix can split a valid four-byte UTF-8 sequence. Read at most
    // three more bytes before deciding whether that sequence is invalid; at
    // EOF an incomplete sequence is a real encoding error.
    if sample.len() == ENCODING_SNIFF_LIMIT
        && let Err(err) = std::str::from_utf8(&sample)
        && err.error_len().is_none()
    {
        let sequence_start = err.valid_up_to();
        // An incomplete UTF-8 error always starts at a valid leading byte.
        let sequence_length = match sample[sequence_start] {
            0xF0..=0xF4 => 4,
            0xE0..=0xEF => 3,
            _ => 2,
        };
        let remaining = sequence_length - (sample.len() - sequence_start);
        // decode-audit: unknown — an unsuccessful lookahead preserves the
        // original engine error, just like an unsuccessful prefix read.
        file.take(remaining as u64).read_to_end(&mut sample).ok()?;
    }
    let first_invalid_byte = match std::str::from_utf8(&sample) {
        Ok(_) => return None,
        Err(err) => Some(err.valid_up_to()),
    };

    let has_c1_controls = sample.iter().any(|&b| (0x80..=0x9F).contains(&b));
    let guess = if has_c1_controls {
        "windows-1252"
    } else {
        "latin-1"
    };

    Some(EncodingDiagnostic {
        guess,
        first_invalid_byte,
    })
}

/// Diagnose a UTF-8 fault a reader already located at `offset`, wherever it
/// lies in the file.
///
/// [`diagnose_non_utf8`] only sees the first 1 MiB. A streaming reader that
/// checks every byte knows the position of a later fault, so this takes the
/// offset as given and guesses from the byte there: one in `0x80..=0x9F` points
/// at windows-1252, anything else at latin-1.
pub fn diagnose_non_utf8_at(path: &Path, offset: u64) -> EncodingDiagnostic {
    use std::io::{Read, Seek, SeekFrom};

    let mut byte = [0u8; 1];
    // decode-audit: unknown -- this only enriches an error the caller already
    // has, and the offset in it is true either way. If the byte cannot be
    // re-read, the guess falls back to latin-1 and the fault is still reported.
    let found = std::fs::File::open(path)
        .and_then(|mut file| {
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(&mut byte)
        })
        .is_ok();
    diagnose_byte(found.then_some(byte[0]), offset)
}

#[doc(hidden)]
pub fn diagnose_byte(byte: Option<u8>, offset: u64) -> EncodingDiagnostic {
    let guess = if byte.is_some_and(|b| (0x80..=0x9F).contains(&b)) {
        "windows-1252"
    } else {
        "latin-1"
    };
    EncodingDiagnostic {
        guess,
        first_invalid_byte: Some(offset as usize),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    fn write_bytes(bytes: &[u8]) -> NamedTempFile {
        let mut f = NamedTempFile::new().unwrap();
        f.write_all(bytes).unwrap();
        f.flush().unwrap();
        f
    }

    #[test]
    fn csv_encoding_refills_and_drains_partial_utf8_characters() {
        for (encoding, tail, expected) in [
            (CsvEncoding::Latin1, b"\xe9\xe8;1\n", "éè;1\n"),
            (CsvEncoding::Windows1252, b"\xe9\x80;1\n", "é€;1\n"),
        ] {
            // The é ends the first 8 KiB refill and the next character starts the second.
            let mut input = vec![b'a'; 8191];
            input.extend_from_slice(tail);
            let mut reader = CsvTextReader::new(input.as_slice(), Some(encoding));
            let mut decoded = Vec::new();
            let mut byte = [0];
            while reader.read(&mut byte).unwrap() != 0 {
                decoded.push(byte[0]);
            }
            assert_eq!(
                decoded,
                format!("{}{expected}", "a".repeat(8191)).as_bytes(),
                "{encoding:?}"
            );
        }
    }

    #[test]
    fn csv_encoding_raw_offset_advances_to_the_source_byte() {
        let input = b"a\x80b\xe9c";
        for (decoded_offset, raw_offset) in [(0, 0), (2, 1), (3, 1), (4, 2), (6, 3), (8, 5), (9, 5)]
        {
            let mut reader = io::BufReader::with_capacity(2, input.as_slice());
            assert_eq!(
                raw_csv_byte_offset(&mut reader, CsvEncoding::Windows1252, decoded_offset).unwrap(),
                raw_offset as u64
            );
            let mut remaining = Vec::new();
            reader.read_to_end(&mut remaining).unwrap();
            assert_eq!(
                remaining,
                &input[raw_offset..],
                "UTF-8 byte {decoded_offset}"
            );
        }
    }

    #[test]
    fn diagnose_non_utf8_flags_latin1() {
        // "café" in latin-1: 0xE9 (é) is a UTF-8 leading byte for a 3-byte
        // sequence, but here it is not followed by continuation bytes, so the
        // stream is invalid UTF-8 at that position.
        let f = write_bytes(b"name\ncaf\xE9\n");
        let d = diagnose_non_utf8(f.path()).expect("latin-1 should be flagged");
        assert_eq!(d.guess, "latin-1");
        assert_eq!(d.first_invalid_byte, Some(8));
    }

    #[test]
    fn diagnose_non_utf8_flags_windows1252() {
        // 0x93/0x94 are smart quotes in windows-1252 (C1 range), invalid UTF-8.
        let f = write_bytes(b"quote\n\x93hi\x94\n");
        let d = diagnose_non_utf8(f.path()).expect("windows-1252 should be flagged");
        assert_eq!(d.guess, "windows-1252");
        assert_eq!(d.first_invalid_byte, Some(6));
    }

    #[test]
    fn diagnose_non_utf8_flags_utf16_bom() {
        let f = write_bytes(&[0xFF, 0xFE, b'a', 0x00]);
        let d = diagnose_non_utf8(f.path()).expect("utf-16 BOM should be flagged");
        assert_eq!(d.guess, "utf-16le");
    }

    #[test]
    fn diagnose_non_utf8_at_guesses_from_the_byte_at_the_offset() {
        let f = write_bytes(b"name\ncaf\xE9\n\x93");
        let d = diagnose_non_utf8_at(f.path(), 8);
        assert_eq!((d.guess, d.first_invalid_byte), ("latin-1", Some(8)));
        let d = diagnose_non_utf8_at(f.path(), 10);
        assert_eq!((d.guess, d.first_invalid_byte), ("windows-1252", Some(10)));
    }

    #[test]
    fn diagnose_non_utf8_ignores_clean_utf8() {
        let f = write_bytes("name\ncafé\n".as_bytes());
        assert!(diagnose_non_utf8(f.path()).is_none());
    }

    #[test]
    fn encoding_diagnostic_detail_never_leaks_bytes() {
        let d = EncodingDiagnostic {
            guess: "latin-1",
            first_invalid_byte: Some(8),
        };
        let detail = d.detail();
        assert!(detail.contains("latin-1"));
        assert!(detail.contains("offset 8"));
    }
}
