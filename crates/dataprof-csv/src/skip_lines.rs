//! Skipping the lines some exports write before the CSV header (#1510).

use std::io::{self, BufRead};

use dataprof_core::DataProfilerError;

/// What [`skip_lines`] passed over, so positions counted after it can be
/// reported against the whole source.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SkippedLines {
    pub lines: u64,
    pub bytes: u64,
}

/// Consume up to `count` physical lines, each with its line end: LF, CRLF or a
/// lone CR, the ends the CSV readers accept. A blank line counts, and a quote
/// has no meaning: a preamble is not CSV. A source with fewer lines is
/// consumed whole.
pub fn skip_lines(reader: &mut impl BufRead, count: u64) -> io::Result<SkippedLines> {
    let mut skipped = SkippedLines::default();
    while skipped.lines < count {
        let mut line_bytes = 0;
        loop {
            let buffer = match reader.fill_buf() {
                Ok(buffer) => buffer,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            };
            if buffer.is_empty() {
                // The last line of a source may have no end.
                skipped.lines += u64::from(line_bytes > 0);
                skipped.bytes += line_bytes;
                return Ok(skipped);
            }
            let end = buffer.iter().position(|byte| matches!(byte, b'\n' | b'\r'));
            let carriage_return = end.is_some_and(|at| buffer[at] == b'\r');
            let used = end.map_or(buffer.len(), |at| at + 1);
            reader.consume(used);
            line_bytes += used as u64;
            if end.is_none() {
                continue;
            }
            // The LF of a CRLF can be in the next buffer.
            if carriage_return && next_byte(reader)? == Some(b'\n') {
                reader.consume(1);
                line_bytes += 1;
            }
            break;
        }
        skipped.lines += 1;
        skipped.bytes += line_bytes;
    }
    Ok(skipped)
}

fn next_byte(reader: &mut impl BufRead) -> io::Result<Option<u8>> {
    loop {
        match reader.fill_buf() {
            Ok(buffer) => return Ok(buffer.first().copied()),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

/// Convert a parser error, placing it in the source the caller handed over
/// rather than in what followed the skipped lines.
pub fn csv_error_after(error: csv::Error, skipped: SkippedLines) -> DataProfilerError {
    if skipped == SkippedLines::default() {
        return error.into();
    }
    let (position, problem) = match error.kind() {
        csv::ErrorKind::UnequalLengths {
            pos: Some(position),
            expected_len,
            len,
        } => (
            position,
            format!("has {len} fields, expected {expected_len}"),
        ),
        csv::ErrorKind::Utf8 {
            pos: Some(position),
            err,
        } => (position, format!("is not valid UTF-8: {err}")),
        _ => return error.into(),
    };
    let message = format!(
        "CSV record {} (line {}, byte: {}) {problem}",
        position.record(),
        position.line() + skipped.lines,
        position.byte() + skipped.bytes,
    );
    let mut diagnostic = DataProfilerError::csv_parsing(&message, None);
    if let DataProfilerError::CsvParsingError { source, .. } = &mut diagnostic {
        *source = Some(Box::new(error));
    }
    diagnostic
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufReader, Read};

    #[test]
    fn skips_whole_lines_at_every_buffer_boundary() {
        let cases: [(&[u8], u64, &[u8], u64); 9] = [
            (b"a\nb\nc", 0, b"a\nb\nc", 0),
            (b"a\nb\nc", 1, b"b\nc", 1),
            (b"a\r\nb\r\nc", 1, b"b\r\nc", 1),
            (b"a\rb\rc", 2, b"c", 2),
            (b"\n\nh\n", 2, b"h\n", 2),
            (b"\r\n\r\nh", 1, b"\r\nh", 1),
            (b"say \"hi\nh\n", 1, b"h\n", 1),
            (b"a\nb", 5, b"", 2),
            (b"", 3, b"", 0),
        ];
        let mut wrong = Vec::new();
        for (data, count, rest, lines) in cases {
            for capacity in 1..=data.len().max(1) {
                let mut reader = BufReader::with_capacity(capacity, data);
                let skipped = skip_lines(&mut reader, count).unwrap();
                let mut left = Vec::new();
                reader.read_to_end(&mut left).unwrap();
                let bytes = (data.len() - rest.len()) as u64;
                if left != rest || skipped != (SkippedLines { lines, bytes }) {
                    wrong.push(format!(
                        "{data:?} skip {count} buffer {capacity}: {skipped:?}, left {left:?}"
                    ));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}
