//! Asynchronous Parquet HTTP reading module
use bytes::Bytes;
use dataprof_core::{
    AnalysisOptions, DataProfilerError, DataSource, ExecutionMetadata, FileFormat, ParquetMetadata,
    QualityDimension, SemanticHints, redact_url,
};
use dataprof_runtime::{HttpSourceIdentity, ProfileReport, ReportAssembler, SourceIdentity};
use futures::future::BoxFuture;
use parquet::arrow::async_reader::AsyncFileReader;
use reqwest::{Client, header};
use std::ops::Range;

use crate::{
    ParquetConfig, RecordBatchAnalyzer,
    parser::{ParquetRowSample, projection_mask_for_roots},
};

/// An asynchronous reader that fetches byte ranges from an HTTP server
/// using HTTP Range requests. Designed specifically for remote Parquet parsing.
///
/// Every ranged read is tied to the version of the object the size came from
/// (#865). The `ETag` of the HEAD response, or of the size probe, is pinned:
/// each range is requested with `If-Match` on it, and each `206` answer's
/// `ETag` is compared with it, because some servers ignore `If-Match` on GET.
/// Either check failing makes the read fail with
/// [`DataProfilerError::SourceChanged`] instead of decoding a footer from one
/// version and pages from another. A server that sends no `ETag` leaves
/// nothing to pin, and is read as before.
#[derive(Clone)]
pub struct HttpParquetReader {
    client: Client,
    url: String,
    content_length: usize,
    etag: Option<String>,
    last_modified: Option<String>,
}

/// The object's size and validators, from the same response.
struct ObjectVersion {
    content_length: usize,
    etag: Option<String>,
    last_modified: Option<String>,
}

/// The object changed between two ranged reads. Carried out of
/// [`AsyncFileReader::get_bytes`] as a `ParquetError::External`, and turned
/// into [`DataProfilerError::SourceChanged`] by [`read_error`].
#[derive(Debug)]
struct ObjectChanged {
    detail: String,
}

impl std::fmt::Display for ObjectChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}

impl std::error::Error for ObjectChanged {}

fn object_changed(detail: String) -> parquet::errors::ParquetError {
    parquet::errors::ParquetError::External(Box::new(ObjectChanged { detail }))
}

/// A ranged request's diagnostic and original failure, kept together while
/// crossing the Parquet reader interface instead of stringifying the source.
#[derive(Debug)]
struct HttpReadError {
    message: String,
    source: reqwest::Error,
}

impl std::fmt::Display for HttpReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for HttpReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

fn http_read_error(context: &str, source: reqwest::Error) -> parquet::errors::ParquetError {
    // The error prints the requested URL with its query.
    let source = source.without_url();
    parquet::errors::ParquetError::External(Box::new(HttpReadError {
        message: format!("{context}: {source}"),
        source,
    }))
}

// decode-audit: no-data — an absent or non-text `ETag` is no validator; the
// read is then unpinned, as it is for a server that sends none.
fn etag_from_headers(headers: &header::HeaderMap) -> Option<String> {
    headers.get(header::ETAG)?.to_str().ok().map(str::to_string)
}

// decode-audit: no-data — an absent or non-text `Last-Modified` header means
// no validator was recorded, kept as `None`.
fn last_modified_from_headers(headers: &header::HeaderMap) -> Option<String> {
    headers
        .get(header::LAST_MODIFIED)?
        .to_str()
        .ok()
        .map(str::to_string)
}

/// Whether two entity tags name the same version under the weak comparison
/// of RFC 9110 §8.8.3.2: equal opaque tags, with or without the `W/` prefix.
fn same_version(pinned: &str, current: &str) -> bool {
    let opaque = |tag: &str| tag.strip_prefix("W/").unwrap_or(tag).to_string();
    opaque(pinned) == opaque(current)
}

/// A failed Parquet read, as the profiling error for `url`: a change of the
/// object becomes [`DataProfilerError::SourceChanged`], anything else a
/// Parquet error with `context`.
fn read_error(url: &str, context: &str, error: parquet::errors::ParquetError) -> DataProfilerError {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    while let Some(current) = cause {
        if let Some(changed) = current.downcast_ref::<ObjectChanged>() {
            return DataProfilerError::source_changed(&redact_url(url), changed.detail.clone());
        }
        if let Some(http) = current.downcast_ref::<HttpReadError>() {
            // `External` has a different Display prefix from the old `General`
            // error. Keep the original diagnostic while retaining the source.
            let message = format!("{context}: Parquet error: {}", http.message);
            return DataProfilerError::parquet_with_source(message, error);
        }
        cause = current.source();
    }
    DataProfilerError::parquet_with_source(format!("{context}: {error}"), error)
}

impl HttpParquetReader {
    /// Creates a new `HttpParquetReader` by performing a HEAD request
    /// to ascertain the target file's size, returning the initialized reader.
    pub async fn try_new(url: &str) -> Result<Self, DataProfilerError> {
        let client = Client::builder()
            .connect_timeout(std::time::Duration::from_secs(10))
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|e| {
                DataProfilerError::parquet_with_source(
                    format!("Reqwest client builder failed: {}", e),
                    e,
                )
            })?;

        let ObjectVersion {
            content_length,
            etag,
            last_modified,
        } = Self::discover_content_length(&client, url).await?;

        Ok(Self {
            client,
            url: url.to_string(),
            content_length,
            etag,
            last_modified,
        })
    }

    /// HTTP validators captured when initializing this reader.
    ///
    /// `pinned` is true only when a strong `ETag` (not prefixed with `W/`) was
    /// captured, so every ranged GET carries `If-Match` and rejects mismatches.
    pub fn http_identity(&self) -> HttpSourceIdentity {
        let pinned = self
            .etag
            .as_deref()
            .is_some_and(|tag| !tag.starts_with("W/"));
        HttpSourceIdentity::new(self.etag.clone(), self.last_modified.clone(), pinned)
    }

    async fn discover_content_length(
        client: &Client,
        url: &str,
    ) -> Result<ObjectVersion, DataProfilerError> {
        let (head_failure, head_transport_error) = match client.head(url).send().await {
            Ok(head_res) if head_res.status().is_success() => {
                if let Some(content_length) = Self::content_length_from_headers(head_res.headers())
                {
                    return Ok(ObjectVersion {
                        content_length,
                        etag: etag_from_headers(head_res.headers()),
                        last_modified: last_modified_from_headers(head_res.headers()),
                    });
                }
                (
                    "Server did not provide Content-Length header on HEAD".to_string(),
                    None,
                )
            }
            Ok(head_res) => (
                format!("HTTP HEAD request returned status {}", head_res.status()),
                None,
            ),
            Err(error) => {
                // The error prints the requested URL with its query.
                let error = error.without_url();
                (
                    format!("Failed to HEAD url: {error} for url ({})", redact_url(url)),
                    Some(error),
                )
            }
        };

        Self::probe_content_length_with_range(client, url)
            .await
            .map_err(|probe_failure| {
                let mut message = head_failure;
                message.push_str("; range probe fallback failed: ");
                message.push_str(&probe_failure.message);

                // The probe is the more proximate failure, so its transport
                // error is the cause when there is one; the HEAD error is the
                // fallback for a probe that failed on a protocol condition
                // (a 200 where 206 was required) rather than on transport.
                // Neither exists when both failed on protocol alone, and then
                // the error correctly reports no cause at all.
                match probe_failure.transport_error.or(head_transport_error) {
                    Some(error) => DataProfilerError::parquet_with_source(message, error),
                    None => DataProfilerError::parquet_error(&message),
                }
            })
    }

    // decode-audit: no-data — an absent or malformed size header means "size
    // unknown"; callers keep the None distinct and fall back to a range probe
    // or fail with an explicit error, so nothing is fabricated.
    fn content_length_from_headers(headers: &header::HeaderMap) -> Option<usize> {
        headers
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<usize>().ok())
    }

    // decode-audit: no-data — same contract as content_length_from_headers.
    fn content_length_from_content_range(headers: &header::HeaderMap) -> Option<usize> {
        let content_range = headers.get(header::CONTENT_RANGE)?.to_str().ok()?;
        let (_, total_size) = content_range.split_once('/')?;
        if total_size == "*" {
            return None;
        }

        total_size.parse::<usize>().ok()
    }

    async fn probe_content_length_with_range(
        client: &Client,
        url: &str,
    ) -> Result<ObjectVersion, ProbeFailure> {
        let response = client
            .get(url)
            .header(reqwest::header::RANGE, "bytes=0-0")
            .send()
            .await
            .map_err(|error| {
                let error = error.without_url();
                ProbeFailure::transport(
                    format!("failed to fetch byte-range probe: {}", error),
                    error,
                )
            })?;

        if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
            return Err(ProbeFailure::protocol(match response.status() {
                reqwest::StatusCode::OK => {
                    "server ignored Range header during size probe and returned 200 OK. This server does not support HTTP Range requests, which remote Parquet profiling needs. Download the file and profile the local copy instead.".to_string()
                }
                status => format!(
                    "expected 206 Partial Content from size probe, got {}",
                    status
                ),
            }));
        }

        let content_length = Self::content_length_from_content_range(response.headers())
            .ok_or_else(|| {
                ProbeFailure::protocol(
                    "server answered the size probe with 206 but no parseable Content-Range total. Download the file and profile the local copy instead."
                        .to_string(),
                )
            })?;
        Ok(ObjectVersion {
            content_length,
            etag: etag_from_headers(response.headers()),
            last_modified: last_modified_from_headers(response.headers()),
        })
    }
}

/// Why a byte-range size probe could not determine the object's size.
///
/// Carries the transport error when there was one, so a network failure
/// survives into the profiling error's cause chain instead of being flattened
/// into the message. A probe that failed on a protocol condition — a 200 where
/// 206 was required, an unparseable `Content-Range` — genuinely has no
/// underlying error, and reports none.
struct ProbeFailure {
    message: String,
    transport_error: Option<reqwest::Error>,
}

impl ProbeFailure {
    fn transport(message: String, error: reqwest::Error) -> Self {
        Self {
            message,
            transport_error: Some(error),
        }
    }

    fn protocol(message: String) -> Self {
        Self {
            message,
            transport_error: None,
        }
    }
}

impl AsyncFileReader for HttpParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        Box::pin(async move {
            let limit = self.content_length as u64;
            if range.start > limit {
                return Err(parquet::errors::ParquetError::General(format!(
                    "Out of bounds request start {} vs limit {}",
                    range.start, limit
                )));
            }
            if range.start >= range.end {
                return Ok(Bytes::new());
            }
            let mut req = self.client.get(&self.url).header(
                reqwest::header::RANGE,
                format!("bytes={}-{}", range.start, range.end - 1),
            );
            // `If-Match` compares strongly, so a weak tag never satisfies it
            // (RFC 9110 §13.1.1); it is still compared on the answer below.
            let if_match = self.etag.as_deref().filter(|tag| !tag.starts_with("W/"));
            if let Some(etag) = if_match {
                req = req.header(header::IF_MATCH, etag);
            }
            let req = req.build().map_err(|e| {
                parquet::errors::ParquetError::General(format!(
                    "invalid request: {}",
                    e.without_url()
                ))
            })?;

            let res = self
                .client
                .execute(req)
                .await
                .map_err(|e| http_read_error("network err", e))?;

            // A 412 says the object changed only when `If-Match` was sent.
            if let Some(etag) = if_match
                && res.status() == reqwest::StatusCode::PRECONDITION_FAILED
            {
                return Err(object_changed(format!(
                    "the server answered 412 Precondition Failed to If-Match {etag}"
                )));
            }
            if res.status() != reqwest::StatusCode::PARTIAL_CONTENT {
                if res.status() == reqwest::StatusCode::OK {
                    return Err(parquet::errors::ParquetError::General(
                        "Server ignored Range header and returned 200 OK. Aborting to prevent full file download. This server does not support HTTP Range requests, which remote Parquet profiling needs. Download the file and profile the local copy instead.".to_string(),
                    ));
                }
                return Err(parquet::errors::ParquetError::General(format!(
                    "Expected 206 Partial Content, got {}",
                    res.status()
                )));
            }

            if let (Some(pinned), Some(current)) =
                (self.etag.as_deref(), etag_from_headers(res.headers()))
                && !same_version(pinned, &current)
            {
                return Err(object_changed(format!(
                    "its ETag changed from {pinned} to {current} between ranged reads"
                )));
            }

            let bytes = res
                .bytes()
                .await
                .map_err(|e| http_read_error("failed to fetch byte body from http stream", e))?;

            Ok(bytes)
        })
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a parquet::arrow::arrow_reader::ArrowReaderOptions>,
    ) -> BoxFuture<
        'a,
        parquet::errors::Result<std::sync::Arc<parquet::file::metadata::ParquetMetaData>>,
    > {
        use futures::FutureExt;
        use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};

        async move {
            let limit = self.content_length as u64;
            let metadata_opts = options.map(|o| o.metadata_options().clone());
            let metadata_reader = ParquetMetaDataReader::new()
                .with_column_index_policy(
                    options.map_or(PageIndexPolicy::Skip, |o| o.column_index_policy()),
                )
                .with_offset_index_policy(
                    options.map_or(PageIndexPolicy::Skip, |o| o.offset_index_policy()),
                )
                .with_metadata_options(metadata_opts);

            let parquet_metadata = metadata_reader.load_and_finish(self, limit).await?;
            Ok(std::sync::Arc::new(parquet_metadata))
        }
        .boxed()
    }
}

use futures::StreamExt;
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;

/// Analyzes a remote Parquet file by fetching it via HTTP Range requests.
pub async fn analyze_parquet_async_http(
    url: &str,
    config: &ParquetConfig,
) -> Result<ProfileReport, DataProfilerError> {
    analyze_parquet_async_http_dims(url, config, None).await
}

/// Like [`analyze_parquet_async_http`] but only computes the requested quality dimensions.
pub async fn analyze_parquet_async_http_dims(
    url: &str,
    config: &ParquetConfig,
    quality_dimensions: Option<Vec<QualityDimension>>,
) -> Result<ProfileReport, DataProfilerError> {
    analyze_parquet_async_http_dims_with_hints(
        url,
        config,
        quality_dimensions,
        &SemanticHints::default(),
    )
    .await
}

pub async fn analyze_parquet_async_http_dims_with_hints(
    url: &str,
    config: &ParquetConfig,
    quality_dimensions: Option<Vec<QualityDimension>>,
    semantic_hints: &SemanticHints,
) -> Result<ProfileReport, DataProfilerError> {
    let options = AnalysisOptions::default()
        .with_quality_dimensions(quality_dimensions)
        .with_semantic_hints(semantic_hints.clone());
    analyze_parquet_async_http_with_options(url, config, &options).await
}

/// Like [`analyze_parquet_async_http`], honouring the caller's full analysis
/// selection so a remote Parquet profile matches the local one option for option.
pub async fn analyze_parquet_async_http_with_options(
    url: &str,
    config: &ParquetConfig,
    options: &AnalysisOptions,
) -> Result<ProfileReport, DataProfilerError> {
    options.null_values().validate()?;
    let semantic_hints = options.semantic_hints();
    let start = std::time::Instant::now();

    let reader = HttpParquetReader::try_new(url).await?;
    let content_length = reader.content_length as u64;
    let http_identity = reader.http_identity();

    let builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(|e| read_error(url, "Failed to create Parquet stream builder", e))?;

    let parquet_meta = builder.metadata().clone();
    let file_metadata = parquet_meta.file_metadata();
    let row_sample = ParquetRowSample::new(file_metadata.num_rows(), config.max_rows)?;

    let num_row_groups = parquet_meta.num_row_groups();
    let version = file_metadata.version();

    let compression = if num_row_groups > 0 && parquet_meta.row_group(0).num_columns() > 0 {
        format!("{:?}", parquet_meta.row_group(0).column(0).compression())
    } else {
        "UNKNOWN".to_string()
    };

    let compressed_size_bytes: u64 = (0..num_row_groups)
        .map(|i| parquet_meta.row_group(i).compressed_size() as u64)
        .sum();

    let source_arrow_schema = builder.schema().clone();
    let schema_summary = format!("{source_arrow_schema}");
    let available_columns = source_arrow_schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let projection = options.column_indices(&available_columns)?;

    let mut stream_builder = builder.with_batch_size(config.batch_size);
    if let Some(indices) = projection {
        let mask = projection_mask_for_roots(stream_builder.parquet_schema(), &indices);
        stream_builder = stream_builder.with_projection(mask);
    }
    if let Some(sample) = &row_sample {
        stream_builder = stream_builder.with_row_selection(sample.selection());
    }
    let mut stream = stream_builder.build().map_err(|e| {
        DataProfilerError::parquet_with_source(format!("Failed to build Parquet stream: {}", e), e)
    })?;
    let arrow_schema = stream.schema().clone();

    let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(options);
    analyzer.initialize_projected_schema(arrow_schema.as_ref())?;

    while let Some(batch_result) = stream.next().await {
        let batch =
            batch_result.map_err(|e| read_error(url, "Failed to read Parquet async batch", e))?;
        analyzer.process_batch(&batch)?;
    }

    let column_profiles = analyzer.to_profiles_with_hints(
        !options.include_statistics(),
        !options.include_patterns(),
        options.locale(),
        semantic_hints,
    );
    let total_rows = analyzer.total_rows();

    let sample_columns = analyzer.create_sample_columns();

    let scan_time_ms = start.elapsed().as_millis();

    let parquet_metadata = Some(ParquetMetadata {
        num_row_groups,
        compression,
        version,
        schema_summary,
        compressed_size_bytes,
        uncompressed_size_bytes: None,
    });

    let num_columns = column_profiles.len();
    let mut execution =
        ExecutionMetadata::new(total_rows, num_columns, scan_time_ms).with_engine("parquet");
    if let Some(sample) = &row_sample {
        execution = sample.record(execution);
    }

    Ok(ReportAssembler::new(
        DataSource::File {
            path: redact_url(url),
            format: FileFormat::Parquet,
            size_bytes: content_length,
            modified_at: None,
            parquet_metadata,
            csv_metadata: None,
        },
        execution,
    )
    .columns(column_profiles)
    .with_row_duplicates(analyzer.row_duplicate_summary())
    .with_composite_keys(analyzer.composite_key_summaries()?)
    .with_row_completeness(analyzer.row_completeness_summary())
    .with_quality_data(sample_columns)
    .with_lexical_tallies(analyzer.lexical_tallies())
    .with_timeliness_tallies(analyzer.timeliness_tallies())
    .with_analysis_options(options)
    .with_source_identity(SourceIdentity::with_http(http_identity))
    .build())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;
    use std::thread::JoinHandle;
    use std::time::Duration;

    /// How the mock server answers a ranged GET. `IgnoreRange` models the real
    /// servers that answer 200 with the whole body regardless of `Range`, which
    /// is the size probe's protocol-failure branch.
    #[derive(Clone, Copy)]
    enum RangeBehavior {
        PartialContent,
        IgnoreRange,
    }

    #[derive(Clone, Copy)]
    enum HeadBehavior {
        WithContentLength,
        MissingContentLength,
        MethodNotAllowed,
    }

    struct MockServer {
        url: String,
        handle: JoinHandle<()>,
    }

    impl MockServer {
        fn url(&self) -> &str {
            &self.url
        }

        fn join(self) {
            self.handle.join().unwrap();
        }
    }

    fn read_http_request(stream: &mut TcpStream) -> std::io::Result<String> {
        stream.set_read_timeout(Some(Duration::from_secs(2)))?;

        let mut request = Vec::new();
        let mut buffer = [0; 1024];

        loop {
            let bytes_read = stream.read(&mut buffer)?;
            if bytes_read == 0 {
                break;
            }

            request.extend_from_slice(&buffer[..bytes_read]);

            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }

            if request.len() > 16 * 1024 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "request headers exceeded test limit",
                ));
            }
        }

        Ok(String::from_utf8_lossy(&request).into_owned())
    }

    // decode-audit: no-data — test-only mock server; a request without a
    // parseable Range header is served without one.
    fn parse_range_header(request: &str) -> Option<(usize, usize)> {
        let range_line = request
            .lines()
            .find(|line| line.to_ascii_lowercase().starts_with("range: bytes="))?;
        let range_value = range_line.split_once(':')?.1.trim();
        let byte_range = range_value.strip_prefix("bytes=")?;
        let (start, end) = byte_range.split_once('-')?;

        Some((start.parse().ok()?, end.parse().ok()?))
    }

    fn spawn_mock_server(data: Vec<u8>, head_behavior: HeadBehavior) -> MockServer {
        spawn_mock_server_with(data, head_behavior, RangeBehavior::PartialContent)
    }

    fn spawn_mock_server_with(
        data: Vec<u8>,
        head_behavior: HeadBehavior,
        range_behavior: RangeBehavior,
    ) -> MockServer {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let data = Arc::new(data);

        let handle = std::thread::spawn(move || {
            let mut idle_loops = 0;
            loop {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        idle_loops = 0;
                        // The listener is non-blocking so this loop can poll for
                        // shutdown, but on Windows the accepted stream inherits that
                        // mode and the first read races the client's request
                        // (WSAEWOULDBLOCK). Only the listener should be non-blocking.
                        stream
                            .set_nonblocking(false)
                            .expect("mock server: reset accepted stream to blocking");
                        let request =
                            read_http_request(&mut stream).expect("mock server read failed");

                        if request.starts_with("HEAD") {
                            let response = match head_behavior {
                                HeadBehavior::WithContentLength => format!(
                                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                                    data.len()
                                ),
                                HeadBehavior::MissingContentLength => {
                                    "HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n".to_string()
                                }
                                HeadBehavior::MethodNotAllowed => {
                                    "HTTP/1.1 405 Method Not Allowed\r\nAllow: GET\r\nConnection: close\r\n\r\n".to_string()
                                }
                            };
                            stream
                                .write_all(response.as_bytes())
                                .expect("mock server HEAD response failed");
                        } else if request.starts_with("GET") {
                            if matches!(range_behavior, RangeBehavior::IgnoreRange) {
                                let response = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                    data.len()
                                );
                                stream
                                    .write_all(response.as_bytes())
                                    .expect("mock server GET response headers failed");
                                stream
                                    .write_all(&data)
                                    .expect("mock server GET response body failed");
                                continue;
                            }
                            let (start, end) = parse_range_header(&request)
                                .expect("mock server missing or invalid Range header");
                            let chunk = data
                                .get(start..=end)
                                .expect("mock server requested invalid byte range");
                            let response = format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                start,
                                end,
                                data.len(),
                                chunk.len()
                            );
                            stream
                                .write_all(response.as_bytes())
                                .expect("mock server GET response headers failed");
                            stream
                                .write_all(chunk)
                                .expect("mock server GET response body failed");
                        } else {
                            panic!("mock server received unexpected request: {request}");
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        idle_loops += 1;
                        if idle_loops > 50 {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    Err(error) => panic!("mock server accept failed: {error}"),
                }
            }
        });

        MockServer {
            url: format!("http://127.0.0.1:{}", port),
            handle,
        }
    }

    fn test_parquet_bytes() -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["rome", "milan", "turin"])),
            ],
        )
        .unwrap();

        let mut buffer = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        buffer
    }

    #[tokio::test]
    async fn transport_failure_retains_the_reqwest_error_as_source() {
        use std::error::Error as _;

        // Bind then drop, so the port is real but nothing is listening: both the
        // HEAD and the range probe fail on transport rather than on protocol.
        // This is the state the fix is meant to improve, not merely one it must
        // preserve.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let url = format!("http://127.0.0.1:{}/missing.parquet", port);

        // `.err()` rather than `expect_err`: the reader is not `Debug`.
        let err = HttpParquetReader::try_new(&url)
            .await
            .err()
            .expect("connecting to a closed port must fail");

        assert!(matches!(err, DataProfilerError::ParquetError { .. }));
        let source = err
            .source()
            .expect("a transport failure must be retained as the cause");
        source
            .downcast_ref::<reqwest::Error>()
            .expect("source must downcast to the original reqwest::Error");
    }

    #[tokio::test]
    async fn protocol_only_failure_reports_no_source() {
        use std::error::Error as _;

        // The server answers both requests, so nothing fails at the transport
        // layer: HEAD returns 405 and the ranged GET returns 200 with the whole
        // body. "No cause" has to stay distinct from "cause dropped".
        let data: Vec<u8> = (0..64).collect();
        let server = spawn_mock_server_with(
            data,
            HeadBehavior::MethodNotAllowed,
            RangeBehavior::IgnoreRange,
        );
        let err = HttpParquetReader::try_new(server.url())
            .await
            .err()
            .expect("a server that ignores Range cannot yield a size");

        assert!(matches!(err, DataProfilerError::ParquetError { .. }));
        assert!(
            err.to_string().contains(
                "server ignored Range header during size probe and returned 200 OK. This server does not support HTTP Range requests, which remote Parquet profiling needs. Download the file and profile the local copy instead."
            ),
            "unexpected error message: {err}"
        );
        assert!(
            err.source().is_none(),
            "a protocol-only failure must not invent a cause: {:?}",
            err.source().map(|s| s.to_string())
        );

        server.join();
    }

    #[tokio::test]
    async fn test_http_parquet_reader_byte_ranges() {
        let dummy_data: Vec<u8> = (0..255).map(|x| x as u8).collect();
        let server = spawn_mock_server(dummy_data.clone(), HeadBehavior::WithContentLength);

        let mut reader = HttpParquetReader::try_new(server.url()).await.unwrap();
        assert_eq!(reader.content_length, 255);

        let bytes = reader.get_bytes(10..20).await.unwrap();
        assert_eq!(bytes.len(), 10);
        assert_eq!(&bytes[..], &dummy_data[10..20]);

        server.join();
    }

    #[tokio::test]
    async fn test_http_parquet_reader_byte_ranges_rejects_ignored_range() {
        let data: Vec<u8> = (0..255).map(|x| x as u8).collect();
        let server = spawn_mock_server_with(
            data,
            HeadBehavior::WithContentLength,
            RangeBehavior::IgnoreRange,
        );

        let mut reader = HttpParquetReader::try_new(server.url()).await.unwrap();
        let err = reader
            .get_bytes(0..10)
            .await
            .expect_err("server ignoring Range header should return an error");

        assert!(
            err.to_string()
                .contains("Download the file and profile the local copy instead")
        );

        server.join();
    }

    #[tokio::test]
    async fn test_http_parquet_reader_falls_back_without_head_content_length() {
        let dummy_data: Vec<u8> = (0..255).map(|x| x as u8).collect();
        let server = spawn_mock_server(dummy_data.clone(), HeadBehavior::MissingContentLength);

        let mut reader = HttpParquetReader::try_new(server.url()).await.unwrap();
        assert_eq!(reader.content_length, 255);

        let bytes = reader.get_bytes(10..20).await.unwrap();
        assert_eq!(&bytes[..], &dummy_data[10..20]);

        server.join();
    }

    #[tokio::test]
    async fn test_analyze_parquet_async_http_without_head_support() {
        let server = spawn_mock_server(test_parquet_bytes(), HeadBehavior::MethodNotAllowed);

        let report = analyze_parquet_async_http(server.url(), &ParquetConfig::default())
            .await
            .unwrap();

        assert_eq!(report.execution.rows_processed, 3);
        assert_eq!(report.column_profiles.len(), 2);

        server.join();
    }

    #[tokio::test]
    async fn capped_http_and_bytes_select_and_report_the_same_rows() {
        for cap in [0, 1, 2, 3, 4] {
            let data = test_parquet_bytes();
            let server = spawn_mock_server(data.clone(), HeadBehavior::WithContentLength);
            let config = ParquetConfig::batch_size(1).with_max_rows(cap);
            let remote = analyze_parquet_async_http(server.url(), &config)
                .await
                .unwrap();
            let local = crate::analyze_parquet_bytes(
                Bytes::from(data),
                "fixture",
                &config,
                None,
                &SemanticHints::default(),
            )
            .unwrap();
            assert_eq!(remote.execution.rows_processed, cap.min(3));
            assert_eq!(
                remote.execution.sampled_row_ranges,
                local.execution.sampled_row_ranges
            );
            assert_eq!(remote.execution.sampling_applied, cap < 3);
            assert_eq!(remote.execution.source_exhausted, cap >= 3);
            assert_eq!(
                serde_json::to_value(&remote.column_profiles).unwrap(),
                serde_json::to_value(&local.column_profiles).unwrap(),
            );
            assert_eq!(
                serde_json::to_value(&remote.quality).unwrap(),
                serde_json::to_value(&local.quality).unwrap(),
            );
            server.join();
        }
    }
}
