use std::pin::Pin;

use dataprof_core::{DataProfilerError, FileFormat, StreamSourceSystem};
use tokio::io::AsyncRead;

/// Metadata about an async data source for report construction and progress tracking.
///
/// The struct is `#[non_exhaustive]`, so code outside this crate cannot build it
/// with a struct literal. Use [`AsyncSourceInfo::new`] and the builder methods:
/// ```
/// use dataprof_core::FileFormat;
/// use dataprof_runtime::AsyncSourceInfo;
///
/// let info = AsyncSourceInfo::new("orders.csv", FileFormat::Csv)
///     .size_hint(Some(1024))
///     .has_header(true);
/// assert_eq!(info.size_hint, Some(1024));
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct AsyncSourceInfo {
    /// Human-readable label (e.g., URL, topic name, filename)
    pub label: String,
    /// Format of the incoming data. Async streaming supports CSV, JSON, and JSONL.
    /// The facade can also profile a materialized Parquet [`BytesSource`] with
    /// its `parquet` feature enabled.
    pub format: FileFormat,
    /// Optional total size in bytes — enables progress percentage calculation
    pub size_hint: Option<u64>,
    /// Optional source system for the report's `DataSource::Stream` variant.
    /// `None` records no system: a [`BytesSource`] is then reported as a
    /// `DataSource::Bytes` source, and any other source as a stream without
    /// `source_system`.
    pub source_system: Option<StreamSourceSystem>,
    /// Whether the first row of a CSV contains column headers.
    /// `None` (default) assumes headers are present. Ignored for non-CSV formats.
    pub has_header: Option<bool>,
}

impl AsyncSourceInfo {
    /// Create a new source info with the required fields; optional fields use defaults.
    pub fn new(label: impl Into<String>, format: FileFormat) -> Self {
        Self {
            label: label.into(),
            format,
            size_hint: None,
            source_system: None,
            has_header: None,
        }
    }

    pub fn size_hint(mut self, size: Option<u64>) -> Self {
        self.size_hint = size;
        self
    }

    pub fn source_system(mut self, system: StreamSourceSystem) -> Self {
        self.source_system = Some(system);
        self
    }

    pub fn has_header(mut self, has: bool) -> Self {
        self.has_header = Some(has);
        self
    }
}

impl Default for AsyncSourceInfo {
    fn default() -> Self {
        Self {
            label: String::new(),
            format: FileFormat::Unknown(String::new()),
            size_hint: None,
            source_system: None,
            has_header: None,
        }
    }
}

/// A source of raw bytes that can be consumed asynchronously.
///
/// Implementors include HTTP response bodies, file streams, in-memory buffers,
/// and gRPC streams. The returned `AsyncRead` is typically consumed by the
/// async streaming profiler to produce a `ProfileReport`.
///
/// Use [`BytesSource`] for materialized bytes, [`ReqwestSource`] for an HTTP
/// response, and `(tokio::fs::File, AsyncSourceInfo)` for an open file.
/// For another `AsyncRead`, define a wrapper and add `async-trait = "0.1"`
/// to your manifest to implement its async method:
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), dataprof_core::DataProfilerError> {
/// use dataprof_core::{DataProfilerError, FileFormat};
/// use dataprof_runtime::{AsyncDataSource, AsyncSourceInfo};
/// use std::{io::Cursor, pin::Pin};
/// use tokio::io::{AsyncRead, AsyncReadExt};
///
/// struct ReaderSource<R>(R, AsyncSourceInfo);
///
/// #[async_trait::async_trait]
/// impl<R: AsyncRead + Send + Unpin + 'static> AsyncDataSource for ReaderSource<R> {
///     async fn into_async_read(
///         self,
///     ) -> Result<Pin<Box<dyn AsyncRead + Send + Unpin>>, DataProfilerError> {
///         Ok(Box::pin(self.0))
///     }
///
///     fn source_info(&self) -> AsyncSourceInfo {
///         self.1.clone()
///     }
/// }
///
/// let source = ReaderSource(
///     Cursor::new(b"id\n101\n"),
///     AsyncSourceInfo::new("orders", FileFormat::Csv),
/// );
/// let mut text = String::new();
/// source.into_async_read().await?.read_to_string(&mut text).await?;
/// assert_eq!(text, "id\n101\n");
/// # Ok(())
/// # }
/// ```
#[async_trait::async_trait]
pub trait AsyncDataSource: Send {
    /// Consume this source into an async byte reader.
    ///
    /// The returned reader must be `Unpin + Send` so it can be wrapped in
    /// `tokio::io::BufReader` and moved across `.await` points.
    async fn into_async_read(
        self,
    ) -> Result<Pin<Box<dyn AsyncRead + Send + Unpin>>, DataProfilerError>;

    /// Consume this source into its fully materialized bytes when it has any,
    /// handing the source back untouched when it does not.
    ///
    /// `Result<_, Self>` rather than `Option`: whether a source is materialized
    /// is only known by consuming it, and a caller that learns "no" still needs
    /// the source to stream. Returning `None` would destroy it to answer the
    /// question.
    ///
    /// Defaults to `Err(self)`: most sources are true streams. [`BytesSource`]
    /// overrides this so random-access formats (Parquet) can take the blocking
    /// reader path instead of being refused.
    fn take_bytes(self) -> Result<bytes::Bytes, Self>
    where
        Self: Sized,
    {
        Err(self)
    }

    /// Metadata about this source (label, format, optional size).
    fn source_info(&self) -> AsyncSourceInfo;

    /// The length of the source's bytes when they are already in memory.
    ///
    /// A report records such a source as `DataSource::Bytes` with this length,
    /// as the synchronous bytes route does, unless the caller declared a
    /// [`source_system`](AsyncSourceInfo::source_system). Defaults to `None`:
    /// most sources are true streams.
    fn buffer_len(&self) -> Option<u64> {
        None
    }

    /// HTTP validators observed on the response when this source reads over
    /// HTTP. Defaults to `None` for non-HTTP sources.
    fn http_identity(&self) -> Option<crate::HttpSourceIdentity> {
        None
    }
}

/// An in-memory byte buffer that implements `AsyncDataSource`.
///
/// Useful for testing and for services that already hold the request body in
/// memory.
#[derive(Debug, Clone)]
pub struct BytesSource {
    data: bytes::Bytes,
    info: AsyncSourceInfo,
}

impl BytesSource {
    pub fn new(data: bytes::Bytes, info: AsyncSourceInfo) -> Self {
        Self { data, info }
    }
}

#[async_trait::async_trait]
impl AsyncDataSource for BytesSource {
    async fn into_async_read(
        self,
    ) -> Result<Pin<Box<dyn AsyncRead + Send + Unpin>>, DataProfilerError> {
        let cursor = std::io::Cursor::new(self.data);
        Ok(Box::pin(cursor))
    }

    fn take_bytes(self) -> Result<bytes::Bytes, Self> {
        Ok(self.data)
    }

    fn source_info(&self) -> AsyncSourceInfo {
        self.info.clone()
    }

    fn buffer_len(&self) -> Option<u64> {
        Some(self.data.len() as u64)
    }
}

/// `AsyncDataSource` implementation for `tokio::fs::File`.
///
/// Provides async file I/O parity with the sync engines — primarily useful for
/// testing and benchmarking the async pipeline against sync baselines.
#[async_trait::async_trait]
impl AsyncDataSource for (tokio::fs::File, AsyncSourceInfo) {
    async fn into_async_read(
        self,
    ) -> Result<Pin<Box<dyn AsyncRead + Send + Unpin>>, DataProfilerError> {
        Ok(Box::pin(self.0))
    }

    fn source_info(&self) -> AsyncSourceInfo {
        self.1.clone()
    }
}

/// An HTTP response body that implements `AsyncDataSource`.
///
/// Wraps a `reqwest::Response` so that remote CSV, JSON, and JSONL streams can
/// be profiled via the public async facade.
#[cfg(feature = "async-streaming")]
pub struct ReqwestSource {
    response: reqwest::Response,
    info: AsyncSourceInfo,
}

#[cfg(feature = "async-streaming")]
impl ReqwestSource {
    /// Create a new source from an HTTP response and its metadata.
    ///
    /// A URL given as the label is recorded without its credentials and query.
    pub fn new(response: reqwest::Response, mut info: AsyncSourceInfo) -> Self {
        if info.label.contains("://") {
            info.label = dataprof_core::redact_url(&info.label);
        }
        Self { response, info }
    }
}

#[cfg(feature = "async-streaming")]
#[async_trait::async_trait]
impl AsyncDataSource for ReqwestSource {
    async fn into_async_read(
        self,
    ) -> Result<Pin<Box<dyn AsyncRead + Send + Unpin>>, DataProfilerError> {
        use futures::TryStreamExt;
        use tokio_util::io::StreamReader;

        let byte_stream = self.response.bytes_stream().map_err(std::io::Error::other);

        Ok(Box::pin(StreamReader::new(byte_stream)))
    }

    fn source_info(&self) -> AsyncSourceInfo {
        self.info.clone()
    }

    fn http_identity(&self) -> Option<crate::HttpSourceIdentity> {
        let headers = self.response.headers();
        // decode-audit: no-data — an absent or non-text validator header means
        // no validator was recorded, kept as `None`.
        let etag = headers
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let last_modified = headers
            .get(reqwest::header::LAST_MODIFIED)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        Some(crate::HttpSourceIdentity::new(etag, last_modified, true))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn test_bytes_source_roundtrip() {
        let csv_data = b"name,age\nAlice,30\nBob,25\n";
        let source = BytesSource::new(
            bytes::Bytes::from_static(csv_data),
            AsyncSourceInfo {
                label: "test-buffer".into(),
                format: FileFormat::Csv,
                size_hint: Some(csv_data.len() as u64),
                source_system: None,
                has_header: None,
            },
        );

        let info = source.source_info();
        assert_eq!(info.label, "test-buffer");
        assert_eq!(info.size_hint, Some(csv_data.len() as u64));

        let mut reader = source.into_async_read().await.unwrap();
        let mut buf = String::new();
        reader.read_to_string(&mut buf).await.unwrap();
        assert_eq!(buf, "name,age\nAlice,30\nBob,25\n");
    }

    #[tokio::test]
    async fn test_bytes_source_take_bytes() {
        let csv_data = b"name,age\nAlice,30\n";
        let source = BytesSource::new(
            bytes::Bytes::from_static(csv_data),
            AsyncSourceInfo::new("test-buffer", FileFormat::Csv),
        );
        let taken = source.take_bytes().expect("a byte buffer is materialized");
        assert_eq!(taken.as_ref(), csv_data.as_slice());
    }

    #[tokio::test]
    async fn test_a_stream_hands_itself_back_instead_of_being_consumed() {
        // The caller only learns a source is not materialized by asking, and it
        // still needs to stream afterwards -- so the default must return the
        // source, not destroy it to answer.
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("data.csv");
        std::fs::write(&path, "name,age\nAlice,30\n").expect("write");

        let file = tokio::fs::File::open(&path).await.expect("open");
        let info = AsyncSourceInfo::new(path.display().to_string(), FileFormat::Csv);

        let mut reader = (file, info)
            .take_bytes()
            .expect_err("an open file is not a materialized buffer")
            .into_async_read()
            .await
            .expect("the handed-back source still reads");

        let mut buf = String::new();
        reader.read_to_string(&mut buf).await.expect("read");
        assert_eq!(buf, "name,age\nAlice,30\n");
    }

    #[tokio::test]
    async fn test_file_source() {
        use std::io::Write;

        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        writeln!(tmp, "x,y").unwrap();
        writeln!(tmp, "1,2").unwrap();
        tmp.flush().unwrap();

        let file = tokio::fs::File::open(tmp.path()).await.unwrap();
        let info = AsyncSourceInfo {
            label: tmp.path().display().to_string(),
            format: FileFormat::Csv,
            size_hint: Some(std::fs::metadata(tmp.path()).unwrap().len()),
            source_system: None,
            has_header: None,
        };

        let source = (file, info);
        let mut reader = source.into_async_read().await.unwrap();
        let mut buf = String::new();
        reader.read_to_string(&mut buf).await.unwrap();
        assert!(buf.contains("x,y"));
        assert!(buf.contains("1,2"));
    }
}
