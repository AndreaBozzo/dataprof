//! Streaming SHA-256 content digests for local files (#866).
//!
//! Computes lowercase hexadecimal SHA-256 over the raw bytes read from disk,
//! matching `sha256sum`. Text readers use [`HashingReader`] to compute the
//! digest during profiling. Parquet uses [`hash_file_if_unchanged`] when opted in,
//! verifying that file size and modification time did not change across the
//! profile and hash reads.

use std::fs::File;
use std::io::{self, Read};
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::SystemTime;

use sha2::{Digest, Sha256};

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Encode 32 SHA-256 bytes as 64 lowercase hexadecimal ASCII characters.
fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(HEX_DIGITS[(byte >> 4) as usize] as char);
        out.push(HEX_DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Incremental SHA-256 hasher over raw bytes.
#[derive(Clone, Default)]
pub struct ContentHasher {
    inner: Sha256,
}

impl std::fmt::Debug for ContentHasher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContentHasher").finish_non_exhaustive()
    }
}

impl ContentHasher {
    /// Start a new SHA-256 hasher.
    pub fn new() -> Self {
        Self {
            inner: Sha256::new(),
        }
    }

    /// Feed raw bytes into the digest.
    pub fn update(&mut self, bytes: &[u8]) {
        self.inner.update(bytes);
    }

    /// Finalize and return the 64-character lowercase hexadecimal digest.
    pub fn finalize_hex(self) -> String {
        let digest = self.inner.finalize();
        encode_hex(&digest)
    }
}

#[cfg(test)]
fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = ContentHasher::new();
    hasher.update(bytes);
    hasher.finalize_hex()
}

/// Shared digest result populated once a [`HashingReader`] reaches EOF.
#[derive(Debug, Clone, Default)]
pub struct DigestOutcome(Arc<OnceLock<String>>);

impl DigestOutcome {
    /// The completed SHA-256 hex digest once the wrapped reader observed EOF
    /// (`read() == 0` with a non-empty buffer), or `None` if EOF was never
    /// observed or hashing was disabled.
    ///
    /// A buffered parser can read ahead of a row cap on small files, so callers
    /// must also check that the scan was not truncated or stopped early before
    /// recording this digest on a report.
    pub fn at_end(&self) -> Option<String> {
        self.0.get().cloned()
    }
}

/// Pass-through [`Read`] adapter that hashes every byte returned by `inner`.
///
/// When `enabled` is `false`, no hasher is allocated or updated and
/// [`DigestOutcome::at_end`] always returns `None`.
pub struct HashingReader<R> {
    inner: R,
    hasher: Option<ContentHasher>,
    outcome: DigestOutcome,
    bytes_read: u64,
}

impl<R> HashingReader<R> {
    /// Wrap `inner`, hashing bytes when `enabled` is `true`.
    pub fn new(inner: R, enabled: bool) -> Self {
        Self {
            inner,
            hasher: enabled.then(ContentHasher::new),
            outcome: DigestOutcome::default(),
            bytes_read: 0,
        }
    }

    /// Raw bytes delivered to the decoder, including buffered read-ahead.
    pub fn bytes_read(&self) -> u64 {
        self.bytes_read
    }

    /// Handle to the completed digest, readable after this reader has been
    /// moved into a parser or buffer wrapper.
    pub fn outcome(&self) -> DigestOutcome {
        self.outcome.clone()
    }
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buf)?;
        self.bytes_read += read as u64;
        if read == 0 {
            if !buf.is_empty()
                && let Some(hasher) = self.hasher.take()
            {
                let _ = self.outcome.0.set(hasher.finalize_hex());
            }
        } else if let Some(hasher) = self.hasher.as_mut() {
            hasher.update(&buf[..read]);
        }
        Ok(read)
    }
}

/// Hash the whole file at `path` in a streaming read and return its lowercase
/// hex SHA-256 digest only if `size` and `mtime` match before and after the
/// read (and equal `expected_size` / `expected_mtime`, when supplied from an
/// earlier metadata check such as opening a Parquet file).
///
/// Returns `Ok(None)` when modification time is unavailable or when either size
/// or modification time changed.
pub fn hash_file_if_unchanged(
    path: &Path,
    expected_size: u64,
    expected_mtime: Option<SystemTime>,
) -> io::Result<Option<String>> {
    hash_file_if_unchanged_with_hook(path, expected_size, expected_mtime, || {})
}

/// Internal implementation with a hook invoked mid-read for deterministic tests
/// of concurrent file modification.
#[doc(hidden)]
pub fn hash_file_if_unchanged_with_hook<F>(
    path: &Path,
    expected_size: u64,
    expected_mtime: Option<SystemTime>,
    mut after_open_before_finish: F,
) -> io::Result<Option<String>>
where
    F: FnMut(),
{
    let Some(expected_mtime) = expected_mtime else {
        return Ok(None);
    };

    let mut file = File::open(path)?;
    let before = file.metadata()?;
    let before_mtime = match before.modified() {
        Ok(mtime) => mtime,
        Err(_) => return Ok(None),
    };
    if before.len() != expected_size || before_mtime != expected_mtime {
        return Ok(None);
    }

    let mut hasher = ContentHasher::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total_bytes = 0u64;
    let mut hook_called = false;
    loop {
        let read = file.read(&mut buf)?;
        if read == 0 {
            break;
        }
        hasher.update(&buf[..read]);
        total_bytes += read as u64;
        if !hook_called {
            hook_called = true;
            after_open_before_finish();
        }
    }
    if !hook_called {
        after_open_before_finish();
    }

    let after_handle = file.metadata()?;
    let after_path = std::fs::metadata(path)?;
    let (Ok(after_handle_mtime), Ok(after_path_mtime)) =
        (after_handle.modified(), after_path.modified())
    else {
        return Ok(None);
    };

    if total_bytes != expected_size
        || after_handle.len() != expected_size
        || after_handle_mtime != expected_mtime
        || after_path.len() != expected_size
        || after_path_mtime != expected_mtime
    {
        log::warn!(
            "File '{}' changed size or modification time during content digest read; omitting content_sha256",
            path.display()
        );
        return Ok(None);
    }

    Ok(Some(hasher.finalize_hex()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn empty_digest_matches_standard_sha256() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn hashing_reader_records_digest_only_on_eof() {
        let data = b"id,city\n1,Rome\n2,Milan\n";
        let mut reader = HashingReader::new(&data[..], true);
        let outcome = reader.outcome();

        let mut partial = [0u8; 5];
        assert_eq!(reader.read(&mut partial).unwrap(), 5);
        assert_eq!(outcome.at_end(), None);

        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).unwrap();
        assert_eq!(outcome.at_end().as_deref(), Some(sha256_hex(data).as_str()));
    }

    #[test]
    fn disabled_hashing_reader_returns_none() {
        let data = b"hello world";
        let mut reader = HashingReader::new(&data[..], false);
        let outcome = reader.outcome();
        let mut out = Vec::new();
        reader.read_to_end(&mut out).unwrap();
        assert_eq!(out, data);
        assert_eq!(outcome.at_end(), None);
    }

    #[test]
    fn hash_file_if_unchanged_matches_file_bytes() {
        let mut file = NamedTempFile::new().unwrap();
        let payload = b"parquet-like-payload-bytes\n";
        file.write_all(payload).unwrap();
        file.flush().unwrap();
        let meta = file.as_file().metadata().unwrap();
        let digest = hash_file_if_unchanged(file.path(), meta.len(), meta.modified().ok()).unwrap();
        assert_eq!(digest.as_deref(), Some(sha256_hex(payload).as_str()));
    }

    #[test]
    fn hash_file_if_unchanged_returns_none_when_file_grows_mid_read() {
        let mut file = NamedTempFile::new().unwrap();
        let payload = b"initial-content";
        file.write_all(payload).unwrap();
        file.flush().unwrap();
        let path = file.path().to_path_buf();
        let meta = file.as_file().metadata().unwrap();

        let digest =
            hash_file_if_unchanged_with_hook(&path, meta.len(), meta.modified().ok(), || {
                let mut append = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .unwrap();
                append.write_all(b"-changed").unwrap();
                append.flush().unwrap();
            })
            .unwrap();
        assert_eq!(digest, None);
    }
}
