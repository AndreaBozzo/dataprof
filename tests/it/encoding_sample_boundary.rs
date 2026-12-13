//! A valid boundary sequence cannot replace a later UTF-8 decoding error.
//! Python twin: test_encoding_sample_boundary.py.
use dataprof::{EngineType, Profiler};
use std::io::Write;
/// The `\xff` after 1 MiB less one byte of header and padding, the two-byte `é`
/// that straddles the 1 MiB sample boundary and its newline.
const TRUE_OFFSET: usize = 1024 * 1024 + 2;

#[test]
fn valid_utf8_at_the_sample_boundary_preserves_the_later_error() {
    let mut file = tempfile::NamedTempFile::with_suffix(".csv").unwrap();
    let mut payload = b"value\n".to_vec();
    payload.resize(1024 * 1024 - 1, b'a');
    payload.extend_from_slice("é\n".as_bytes());
    payload.extend_from_slice(b"\xff\n");
    file.write_all(&payload).unwrap();
    file.flush().unwrap();
    let mut wrong = Vec::new();
    for engine in [
        EngineType::Auto,
        EngineType::Incremental,
        EngineType::Columnar,
    ] {
        let error = Profiler::new()
            .engine(engine)
            .analyze_file(file.path())
            .unwrap_err();
        // An error that carries an encoding guess must name the true fault,
        // never the boundary sequence that is valid UTF-8. The incremental
        // engine's own parse error carries no guess and stays allowed.
        if let dataprof::DataProfilerError::EncodingError { detail, .. } = &error
            && !detail.ends_with(&format!("offset {TRUE_OFFSET}"))
        {
            wrong.push(format!("[{engine:?}] {error}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
