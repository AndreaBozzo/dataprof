//! Recognize binary files by their signature bytes before a text reader sees
//! them (#893).
//!
//! The text readers (CSV, JSON, JSONL) are chosen by file name, so a gzip file
//! named `data.csv.gz`, or a Parquet file without a `.parquet` extension,
//! reached a text parser and failed with advice about delimiters or column
//! counts. Reading a few signature bytes first turns that into an error that
//! names what the file is and what to do with it.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use crate::errors::DataProfilerError;
use crate::shell_hint::Shell;
use crate::source::FileFormat;

/// The formats recognized by a marker at both ends of the file: the start
/// marker, the end marker, how many bytes follow the end marker, and the
/// format. Each marker is plain ASCII, so a text file may start with it; only
/// one that also carries the end marker is taken for the binary format.
const BOTH_ENDS_MAGIC: [(&[u8], &[u8], usize, BinarySignature); 4] = [
    (b"PAR1", b"PAR1", 0, BinarySignature::Parquet),
    (b"ARROW1", b"ARROW1", 0, BinarySignature::ArrowIpc),
    (b"FEA1", b"FEA1", 0, BinarySignature::FeatherV1),
    // An ORC file ends with its postscript, whose last field is the magic,
    // and then one byte holding the postscript's length. The field's
    // protobuf tag (`82 f4 03`, field 8000) and length (`03`) are part of the
    // marker: `82 f4` cannot occur in UTF-8 text, so a text file whose first
    // and last lines merely hold `ORC` does not match.
    (
        b"ORC",
        &[0x82, 0xf4, 0x03, 0x03, b'O', b'R', b'C'],
        1,
        BinarySignature::Orc,
    ),
];

/// The longest prefix any signature needs: bzip2's ten bytes.
const HEAD_LEN: u64 = 10;

/// The longest suffix any both-ends signature needs: ORC's eight bytes.
const TAIL_LEN: u64 = 8;

/// The block magic (the BCD digits of pi) that follows a bzip2 header when the
/// stream holds data.
const BZIP2_BLOCK: [u8; 6] = [0x31, 0x41, 0x59, 0x26, 0x53, 0x59];

/// The end-of-stream magic (the BCD digits of the square root of pi) that
/// follows the header of an empty bzip2 stream.
const BZIP2_END: [u8; 6] = [0x17, 0x72, 0x45, 0x38, 0x50, 0x90];

// Every both-ends marker must fit in the prefix and the suffix that are read.
const _: () = {
    let mut i = 0;
    while i < BOTH_ENDS_MAGIC.len() {
        let (start, end, after, _) = BOTH_ENDS_MAGIC[i];
        assert!(start.len() <= HEAD_LEN as usize);
        assert!(end.len() + after <= TAIL_LEN as usize);
        i += 1;
    }
};

/// A binary format recognized by its signature bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BinarySignature {
    /// gzip, which starts with `1f 8b`.
    Gzip,
    /// Zstandard, which starts with `28 b5 2f fd`.
    Zstd,
    /// A zip archive, which starts with `50 4b 03 04`. Spreadsheet formats
    /// such as `.xlsx` and `.ods` are zip archives too.
    Zip,
    /// Parquet, which carries `PAR1` at both ends of the file.
    Parquet,
    /// An Arrow IPC file (Feather V2), which carries `ARROW1` at both ends.
    /// The IPC stream format has no magic and is not recognized.
    ArrowIpc,
    /// Feather V1, which carries `FEA1` at both ends.
    FeatherV1,
    /// bzip2, which starts with `BZh`, a block size digit and the block or
    /// end-of-stream magic.
    Bzip2,
    /// xz, which starts with `fd 37 7a 58 5a 00`.
    Xz,
    /// ORC, which starts with `ORC` and ends with the postscript's magic
    /// field and one length byte.
    Orc,
    /// An Avro object container file, which starts with `Obj` and `01`.
    Avro,
    /// An OLE2 compound file, which starts with `d0 cf 11 e0 a1 b1 1a e1`:
    /// legacy Excel `.xls`, and other pre-2007 Office files.
    Ole2,
}

impl BinarySignature {
    /// The signature found at the start of `head`, for the formats that a
    /// prefix identifies. Most hold a byte that cannot appear there in UTF-8
    /// text. Avro's `01` is a control byte no CSV or JSON starts with, and
    /// bzip2's ten bytes, though ASCII when the stream holds data, end in a
    /// fixed magic that text does not spell by chance.
    fn from_prefix(head: &[u8]) -> Option<Self> {
        if head.starts_with(&[0x1f, 0x8b]) {
            Some(Self::Gzip)
        } else if head.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            Some(Self::Zstd)
        } else if head.starts_with(&[0x50, 0x4b, 0x03, 0x04]) {
            Some(Self::Zip)
        } else if head.starts_with(&[0xfd, 0x37, 0x7a, 0x58, 0x5a, 0x00]) {
            Some(Self::Xz)
        } else if head.starts_with(&[0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1]) {
            Some(Self::Ole2)
        } else if head.starts_with(b"Obj\x01") {
            Some(Self::Avro)
        } else if head.len() >= HEAD_LEN as usize
            && head.starts_with(b"BZh")
            && (b'1'..=b'9').contains(&head[3])
            && (head[4..10] == BZIP2_BLOCK || head[4..10] == BZIP2_END)
        {
            Some(Self::Bzip2)
        } else {
            None
        }
    }

    /// The signature a both-ends marker gives a file of `len` bytes that
    /// starts with `head` and ends with `tail`. The markers must not overlap.
    fn from_ends(head: &[u8], tail: &[u8], len: u64) -> Option<Self> {
        BOTH_ENDS_MAGIC
            .into_iter()
            .find_map(|(start, end, after, signature)| {
                let needed = end.len() + after;
                let fits = len >= (start.len() + needed) as u64 && tail.len() >= needed;
                (fits
                    && head.starts_with(start)
                    && &tail[tail.len() - needed..tail.len() - after] == end)
                    .then_some(signature)
            })
    }

    /// What the file is, phrased to follow "the file is".
    pub fn description(self) -> &'static str {
        match self {
            Self::Gzip => "gzip-compressed",
            Self::Zstd => "zstd-compressed",
            Self::Zip => "a zip archive",
            Self::Parquet => "a Parquet file",
            Self::ArrowIpc => "an Arrow IPC file (Feather V2)",
            Self::FeatherV1 => "a Feather V1 file",
            Self::Bzip2 => "bzip2-compressed",
            Self::Xz => "xz-compressed",
            Self::Orc => "an ORC file",
            Self::Avro => "an Avro container file",
            Self::Ole2 => "a legacy Office file (such as Excel .xls)",
        }
    }

    /// The way forward for a file at `path` carrying this signature, with a
    /// command for the shell of the platform this build runs on.
    pub fn suggestion(self, path: &str) -> String {
        self.suggestion_for(path, None)
    }

    /// [`suggestion`](Self::suggestion), naming `explicit_format` when the
    /// caller selected a format instead of taking it from the path (#1356).
    pub(crate) fn suggestion_for(self, path: &str, explicit_format: Option<&FileFormat>) -> String {
        let shell = Shell::HOST;
        let suggestion = match self {
            Self::Gzip => format!(
                "Decompress it first (e.g. `{}`) and profile the result.",
                shell.gunzip(path)
            ),
            Self::Zstd => format!(
                "Decompress it first (e.g. `{}`) and profile the result.",
                shell.unzstd(path)
            ),
            Self::Bzip2 => format!(
                "Decompress it first (e.g. `{}`) and profile the result.",
                shell.bunzip2(path)
            ),
            Self::Xz => format!(
                "Decompress it first (e.g. `{}`) and profile the result.",
                shell.unxz(path)
            ),
            Self::Zip => format!(
                "Extract the file to profile (e.g. `{}`) and profile it. A spreadsheet \
                 (.xlsx, .ods) is a zip archive too: export the sheet as CSV first.",
                shell.unzip(path)
            ),
            Self::Ole2 => {
                return "If it is a spreadsheet, export the sheet as CSV first and profile that \
                        file."
                    .to_string();
            }
            Self::Parquet => return parquet_suggestion(path, explicit_format),
            // Python calls, not shell commands: a Python string expands nothing,
            // so these need no placeholder note.
            Self::ArrowIpc => {
                let path = python_str(path);
                return format!(
                    "dataprof does not read Arrow IPC files directly. Read it with pyarrow and pass \
                     the table (`import pyarrow.feather; pyarrow.feather.read_table({path})`), or \
                     stream it with `import pyarrow.dataset; \
                     pyarrow.dataset.dataset({path}, format=\"ipc\").scanner().to_reader()`."
                );
            }
            Self::FeatherV1 => {
                let path = python_str(path);
                return format!(
                    "dataprof does not read Feather files directly. Read it with pyarrow and pass \
                     the table (`import pyarrow.feather; pyarrow.feather.read_table({path})`)."
                );
            }
            Self::Orc => {
                let path = python_str(path);
                return format!(
                    "dataprof does not read ORC files directly. Read it with pyarrow and pass \
                     the table (`import pyarrow.orc; pyarrow.orc.read_table({path})`)."
                );
            }
            Self::Avro => {
                let path = python_str(path);
                return format!(
                    "dataprof does not read Avro files directly. Read it with polars and pass \
                     the frame (`import polars; polars.read_avro({path})`)."
                );
            }
        };
        suggestion + shell.placeholder_note(path)
    }
}

/// `path` as a double-quoted Python string literal that reads back as `path`.
///
/// Only `\`, `"` and control characters are escaped; everything else is
/// written as is, since Python source is UTF-8. Rust's `{:?}` would not do:
/// it writes a combining mark such as the accent of a decomposed `café` as
/// `\u{301}`, which Python rejects.
fn python_str(path: &str) -> String {
    let mut literal = String::with_capacity(path.len() + 2);
    literal.push('"');
    for c in path.chars() {
        match c {
            '\\' => literal.push_str("\\\\"),
            '"' => literal.push_str("\\\""),
            // Control characters (Cc) all lie below U+00A0, so `\xNN` holds each.
            c if c.is_control() => literal.push_str(&format!("\\x{:02x}", c as u32)),
            c => literal.push(c),
        }
    }
    literal.push('"');
    literal
}

/// A path whose own extension is `.parquet`, in any ASCII case.
fn has_parquet_extension(path: &str) -> bool {
    Path::new(path)
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
}

/// The format name as the hint speaks it: `JSON`, not the enum's `json`.
fn format_label(format: &FileFormat) -> String {
    match format {
        FileFormat::Csv => "CSV".to_string(),
        FileFormat::Json => "JSON".to_string(),
        FileFormat::Jsonl => "JSONL".to_string(),
        FileFormat::Parquet => "Parquet".to_string(),
        FileFormat::Arrow => "Arrow".to_string(),
        FileFormat::Unknown(name) => name.clone(),
    }
}

/// Spellings for selecting Parquet. The core error is one string for the
/// command line, Rust, and Python, so it names all three (#1356).
const PARQUET_ON_EACH_FRONT_END: &str = "`--format parquet` on the command line, \
    `.format(FileFormat::Parquet)` in Rust, `format=\"parquet\"` in Python";

/// How to read a file whose bytes are Parquet.
///
/// A path that already ends in `.parquet` reached a text reader only because a
/// format was selected over that extension, so the hint says the selection was
/// overridden and names how to select Parquet on each front end. It tells the
/// caller to give the file a `.parquet` extension only when the path does not
/// have one (#1356).
fn parquet_suggestion(path: &str, explicit_format: Option<&FileFormat>) -> String {
    let selected = explicit_format.filter(|format| !matches!(format, FileFormat::Parquet));
    let already_parquet = has_parquet_extension(path);
    match (already_parquet, selected) {
        (true, Some(format)) => format!(
            "The format was overridden and set to {label}. Select Parquet \
             ({PARQUET_ON_EACH_FRONT_END}), or leave the format out to use the `.parquet` \
             extension.",
            label = format_label(format),
        ),
        (true, None) => format!(
            "The format was overridden. Select Parquet ({PARQUET_ON_EACH_FRONT_END}), or leave \
             the format out to use the `.parquet` extension."
        ),
        (false, Some(format)) => format!(
            "The format was set to {label}. Read it as Parquet: give it a `.parquet` extension, \
             or select Parquet ({PARQUET_ON_EACH_FRONT_END}).",
            label = format_label(format),
        ),
        (false, None) => {
            "Read it as Parquet: give it a `.parquet` extension, or select the format \
                          (`.format(FileFormat::Parquet)` in Rust, `format=\"parquet\"` in Python)."
                .to_string()
        }
    }
}

/// The binary format the bytes of `path` carry, if any.
///
/// Reads the first ten bytes, and for a `PAR1`, `ARROW1`, `FEA1` or `ORC`
/// start also the last eight: a text file can begin with any of those, so the
/// format is only recognized when its marker sits at the end too, as
/// `dataprof_parquet::is_parquet_file` requires for Parquet.
///
/// A file that cannot be opened or read answers `None`. Whether the file is
/// readable is for the reader that comes next to report, with its own path
/// context; this only decides whether a text reader should see it at all.
pub fn sniff_binary_file(path: &Path) -> Option<BinarySignature> {
    let mut file = File::open(path).ok()?;
    let mut head = Vec::with_capacity(HEAD_LEN as usize);
    (&mut file).take(HEAD_LEN).read_to_end(&mut head).ok()?;
    if let Some(signature) = BinarySignature::from_prefix(&head) {
        return Some(signature);
    }
    if !BOTH_ENDS_MAGIC
        .iter()
        .any(|(start, ..)| head.starts_with(start))
    {
        return None;
    }
    let len = file.metadata().ok()?.len();
    let tail_len = len.min(TAIL_LEN);
    let mut tail = vec![0u8; tail_len as usize];
    file.seek(SeekFrom::End(-(tail_len as i64))).ok()?;
    file.read_exact(&mut tail).ok()?;
    BinarySignature::from_ends(&head, &tail, len)
}

/// Fail with [`DataProfilerError::BinaryInput`] when `path` carries a binary
/// signature. Call it before a file reaches a text reader.
pub fn reject_binary_input(path: &Path) -> Result<(), DataProfilerError> {
    reject_binary_input_with_format(path, None)
}

/// [`reject_binary_input`](reject_binary_input), naming `explicit_format` when
/// the caller selected it. A Parquet path read as some other format is then
/// told that the selection overrode the extension (#1356).
pub fn reject_binary_input_with_format(
    path: &Path,
    explicit_format: Option<&FileFormat>,
) -> Result<(), DataProfilerError> {
    reject_binary_input_for_facade(path, explicit_format, true)
}

/// [`reject_binary_input_with_format`], taking `parquet_enabled` from the
/// facade so a build without `parquet` does not suggest selecting it.
pub fn reject_binary_input_for_facade(
    path: &Path,
    explicit_format: Option<&FileFormat>,
    parquet_enabled: bool,
) -> Result<(), DataProfilerError> {
    reject_signature(
        sniff_binary_file(path),
        path,
        explicit_format,
        parquet_enabled,
    )
}

/// Check a materialized input without opening its display name as a path.
#[doc(hidden)]
pub fn reject_binary_bytes(
    data: &[u8],
    name: &str,
    format: &FileFormat,
    parquet_enabled: bool,
) -> Result<(), DataProfilerError> {
    let signature = BinarySignature::from_prefix(data).or_else(|| {
        let tail = &data[data.len().saturating_sub(TAIL_LEN as usize)..];
        BinarySignature::from_ends(data, tail, data.len() as u64)
    });
    reject_signature(signature, Path::new(name), Some(format), parquet_enabled)
}

fn reject_signature(
    signature: Option<BinarySignature>,
    path: &Path,
    explicit_format: Option<&FileFormat>,
    parquet_enabled: bool,
) -> Result<(), DataProfilerError> {
    match signature {
        Some(BinarySignature::Parquet) if !parquet_enabled => {
            Err(DataProfilerError::parquet_binary_disabled(path))
        }
        Some(signature) => Err(DataProfilerError::binary_input_with_format(
            path,
            signature,
            explicit_format,
        )),
        None => Ok(()),
    }
}
