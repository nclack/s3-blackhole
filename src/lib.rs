#![forbid(unsafe_code)]
#![warn(missing_docs)]

//! Minimal, write-only S3-compatible request handling.
//!
//! `s3-blackhole` consumes upload bodies, counts their bytes, returns the
//! smallest useful S3 responses, and deliberately stores nothing.

use std::borrow::Cow;
use std::convert::Infallible;
use std::fmt::Display;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Body;
use hyper::header::{CONTENT_ENCODING, CONTENT_TYPE, ETAG, HeaderMap, HeaderValue};
use hyper::{Method, Request, Response, StatusCode, Uri};
use serde::Serialize;

/// In-memory body type used for the service's small synthetic responses.
pub type ResponseBody = Full<Bytes>;

/// Shared S3 request handler and statistics collector.
#[derive(Clone)]
pub struct Blackhole {
    counters: Arc<Counters>,
}

struct Counters {
    started: Instant,
    next_request_id: AtomicU64,
    statistics: Mutex<Statistics>,
}

#[derive(Default)]
struct Statistics {
    generation: u64,
    connections_accepted: u64,
    connections_active: u64,
    requests: u64,
    put_object_requests: u64,
    create_multipart_requests: u64,
    upload_part_requests: u64,
    complete_multipart_requests: u64,
    abort_multipart_requests: u64,
    head_requests: u64,
    unsupported_requests: u64,
    body_read_errors: u64,
    request_body_bytes: u64,
    object_bytes: u64,
    first_object_byte_ns: Option<u64>,
    last_object_byte_ns: Option<u64>,
}

/// A coherent point-in-time view of connection and workload counters.
#[derive(Clone, Debug, Serialize)]
pub struct Snapshot {
    /// Seconds since this [`Blackhole`] was created.
    pub uptime_seconds: f64,
    /// TCP connections accepted since startup.
    pub connections_accepted: u64,
    /// TCP connections currently being served.
    pub connections_active: u64,
    /// S3 requests observed since the last reset.
    pub requests: u64,
    /// `PutObject` requests observed since the last reset.
    pub put_object_requests: u64,
    /// `CreateMultipartUpload` requests observed since the last reset.
    pub create_multipart_requests: u64,
    /// `UploadPart` requests observed since the last reset.
    pub upload_part_requests: u64,
    /// `CompleteMultipartUpload` requests observed since the last reset.
    pub complete_multipart_requests: u64,
    /// `AbortMultipartUpload` requests observed since the last reset.
    pub abort_multipart_requests: u64,
    /// `HeadObject` requests observed since the last reset.
    pub head_requests: u64,
    /// Unsupported S3 requests observed since the last reset.
    pub unsupported_requests: u64,
    /// Request bodies that could not be completely read since the last reset.
    pub body_read_errors: u64,
    /// HTTP-decoded request-body bytes consumed since the last reset.
    pub request_body_bytes: u64,
    /// Object payload bytes consumed by `PutObject` and `UploadPart` requests.
    pub object_bytes: u64,
    /// Active receive interval used for the object-throughput calculation.
    pub object_receive_seconds: f64,
    /// Object throughput over the active receive interval, in GiB/s.
    pub object_gib_per_second: f64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Operation {
    Health,
    Stats,
    ResetStats,
    PutObject,
    CreateMultipartUpload,
    UploadPart,
    CompleteMultipartUpload,
    AbortMultipartUpload,
    HeadObject,
    Unsupported,
}

impl Default for Blackhole {
    fn default() -> Self {
        Self::new()
    }
}

impl Blackhole {
    /// Create an empty statistics collector and request handler.
    #[must_use]
    pub fn new() -> Self {
        Self {
            counters: Arc::new(Counters {
                started: Instant::now(),
                next_request_id: AtomicU64::new(1),
                statistics: Mutex::new(Statistics::default()),
            }),
        }
    }

    /// Record an accepted connection.
    pub fn connection_opened(&self) {
        let mut statistics = self.statistics();
        statistics.connections_accepted = statistics.connections_accepted.saturating_add(1);
        statistics.connections_active = statistics.connections_active.saturating_add(1);
    }

    /// Record that an accepted connection has closed.
    pub fn connection_closed(&self) {
        let mut statistics = self.statistics();
        statistics.connections_active = statistics.connections_active.saturating_sub(1);
    }

    /// Return a coherent snapshot of the current counters.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        let statistics = self.statistics();
        let uptime_seconds = self.counters.started.elapsed().as_secs_f64();
        let object_receive_seconds = match (
            statistics.first_object_byte_ns,
            statistics.last_object_byte_ns,
        ) {
            (Some(first), Some(last)) => {
                Duration::from_nanos(last.saturating_sub(first)).as_secs_f64()
            }
            _ => 0.0,
        };
        let object_gib_per_second = if object_receive_seconds > 0.0 {
            bytes_as_gib(statistics.object_bytes) / object_receive_seconds
        } else {
            0.0
        };

        Snapshot {
            uptime_seconds,
            connections_accepted: statistics.connections_accepted,
            connections_active: statistics.connections_active,
            requests: statistics.requests,
            put_object_requests: statistics.put_object_requests,
            create_multipart_requests: statistics.create_multipart_requests,
            upload_part_requests: statistics.upload_part_requests,
            complete_multipart_requests: statistics.complete_multipart_requests,
            abort_multipart_requests: statistics.abort_multipart_requests,
            head_requests: statistics.head_requests,
            unsupported_requests: statistics.unsupported_requests,
            body_read_errors: statistics.body_read_errors,
            request_body_bytes: statistics.request_body_bytes,
            object_bytes: statistics.object_bytes,
            object_receive_seconds,
            object_gib_per_second,
        }
    }

    /// Reset workload counters without restarting the listener.
    pub fn reset(&self) {
        let mut statistics = self.statistics();
        statistics.generation = statistics.generation.wrapping_add(1);
        statistics.requests = 0;
        statistics.put_object_requests = 0;
        statistics.create_multipart_requests = 0;
        statistics.upload_part_requests = 0;
        statistics.complete_multipart_requests = 0;
        statistics.abort_multipart_requests = 0;
        statistics.head_requests = 0;
        statistics.unsupported_requests = 0;
        statistics.body_read_errors = 0;
        statistics.request_body_bytes = 0;
        statistics.object_bytes = 0;
        statistics.first_object_byte_ns = None;
        statistics.last_object_byte_ns = None;
    }

    /// Drain and answer one management or S3 request.
    ///
    /// # Errors
    ///
    /// This handler is infallible. Request-body failures are represented by
    /// S3-shaped `400 Bad Request` responses.
    pub async fn handle<B>(&self, request: Request<B>) -> Result<Response<ResponseBody>, Infallible>
    where
        B: Body<Data = Bytes> + Unpin,
        B::Error: Display,
    {
        let (parts, body) = request.into_parts();
        let operation = classify(&parts.method, &parts.uri, &parts.headers);
        let path = parts.uri.path().to_owned();
        let object_length = object_length(operation, &parts.headers);
        let request_number = self
            .counters
            .next_request_id
            .fetch_add(1, Ordering::Relaxed);
        let request_id = format!("{request_number:016x}");
        let generation = (!operation.is_management()).then(|| self.begin_request(operation));
        let drained = drain(body, self.counters.started).await;

        if let Some(generation) = generation {
            self.finish_request(generation, operation, &drained, object_length);
        }

        if let Some(message) = drained.error {
            return Ok(s3_error_response(
                StatusCode::BAD_REQUEST,
                "IncompleteBody",
                &format!("request body could not be read: {message}"),
                &request_id,
            ));
        }
        if let ObjectLength::Invalid(message) = object_length {
            return Ok(s3_error_response(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                message,
                &request_id,
            ));
        }

        Ok(self.operation_response(operation, &path, &request_id))
    }

    fn operation_response(
        &self,
        operation: Operation,
        path: &str,
        request_id: &str,
    ) -> Response<ResponseBody> {
        match operation {
            Operation::Health => text_response(StatusCode::OK, "ok\n", request_id),
            Operation::Stats => match serde_json::to_vec_pretty(&self.snapshot()) {
                Ok(body) => response(
                    StatusCode::OK,
                    Bytes::from(body),
                    "application/json",
                    request_id,
                ),
                Err(error) => s3_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    &format!("statistics could not be serialized: {error}"),
                    request_id,
                ),
            },
            Operation::ResetStats => {
                self.reset();
                response(
                    StatusCode::NO_CONTENT,
                    Bytes::new(),
                    "text/plain",
                    request_id,
                )
            }
            Operation::PutObject
            | Operation::CreateMultipartUpload
            | Operation::UploadPart
            | Operation::CompleteMultipartUpload
            | Operation::AbortMultipartUpload
            | Operation::HeadObject
            | Operation::Unsupported => Self::s3_response(operation, path, request_id),
        }
    }

    fn s3_response(operation: Operation, path: &str, request_id: &str) -> Response<ResponseBody> {
        let (bucket, key) = bucket_and_key(path).unwrap_or(("blackhole", "object"));
        let decoded_bucket = percent_decode(bucket);
        let decoded_key = percent_decode(key);

        match operation {
            Operation::PutObject | Operation::UploadPart => {
                let etag = format!("\"blackhole-{request_id}\"");
                empty_with_etag(StatusCode::OK, &etag, request_id)
            }
            Operation::CreateMultipartUpload => {
                let body = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                     <InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                     <Bucket>{}</Bucket><Key>{}</Key><UploadId>blackhole-{}</UploadId>\
                     </InitiateMultipartUploadResult>",
                    xml_escape(&decoded_bucket),
                    xml_escape(&decoded_key),
                    request_id,
                );
                xml_response(StatusCode::OK, body, request_id)
            }
            Operation::CompleteMultipartUpload => {
                let body = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                     <CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                     <Location>http://s3-blackhole.invalid/{}/{}</Location>\
                     <Bucket>{}</Bucket><Key>{}</Key><ETag>&quot;blackhole-{}&quot;</ETag>\
                     </CompleteMultipartUploadResult>",
                    xml_escape(bucket),
                    xml_escape(key),
                    xml_escape(&decoded_bucket),
                    xml_escape(&decoded_key),
                    request_id,
                );
                xml_response(StatusCode::OK, body, request_id)
            }
            Operation::AbortMultipartUpload => response(
                StatusCode::NO_CONTENT,
                Bytes::new(),
                "text/plain",
                request_id,
            ),
            Operation::HeadObject => response(
                StatusCode::NOT_FOUND,
                Bytes::new(),
                "text/plain",
                request_id,
            ),
            Operation::Unsupported => s3_error_response(
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "s3-blackhole only implements write-path benchmark operations",
                request_id,
            ),
            Operation::Health | Operation::Stats | Operation::ResetStats => unreachable!(),
        }
    }

    fn begin_request(&self, operation: Operation) -> u64 {
        let mut statistics = self.statistics();
        statistics.requests = statistics.requests.saturating_add(1);
        let counter = match operation {
            Operation::PutObject => &mut statistics.put_object_requests,
            Operation::CreateMultipartUpload => &mut statistics.create_multipart_requests,
            Operation::UploadPart => &mut statistics.upload_part_requests,
            Operation::CompleteMultipartUpload => &mut statistics.complete_multipart_requests,
            Operation::AbortMultipartUpload => &mut statistics.abort_multipart_requests,
            Operation::HeadObject => &mut statistics.head_requests,
            Operation::Unsupported => &mut statistics.unsupported_requests,
            Operation::Health | Operation::Stats | Operation::ResetStats => unreachable!(),
        };
        *counter = counter.saturating_add(1);
        statistics.generation
    }

    fn finish_request(
        &self,
        generation: u64,
        operation: Operation,
        drained: &DrainResult,
        object_length: ObjectLength,
    ) {
        let mut statistics = self.statistics();
        if statistics.generation != generation {
            return;
        }

        statistics.request_body_bytes = statistics.request_body_bytes.saturating_add(drained.bytes);
        if drained.error.is_some() {
            statistics.body_read_errors = statistics.body_read_errors.saturating_add(1);
        }

        if operation.is_object_data() {
            let object_bytes = match object_length {
                ObjectLength::RequestBody => Some(drained.bytes),
                ObjectLength::Decoded(bytes) if drained.error.is_none() => Some(bytes),
                ObjectLength::Decoded(_) | ObjectLength::Invalid(_) => None,
            };
            if let Some(object_bytes) = object_bytes {
                statistics.object_bytes = statistics.object_bytes.saturating_add(object_bytes);
            }

            if object_bytes.is_some_and(|bytes| bytes > 0) {
                if let Some(first) = drained.first_byte_ns {
                    statistics.first_object_byte_ns = Some(
                        statistics
                            .first_object_byte_ns
                            .map_or(first, |current| current.min(first)),
                    );
                }
                if let Some(last) = drained.last_byte_ns {
                    statistics.last_object_byte_ns = Some(
                        statistics
                            .last_object_byte_ns
                            .map_or(last, |current| current.max(last)),
                    );
                }
            }
        }
    }

    fn statistics(&self) -> MutexGuard<'_, Statistics> {
        self.counters
            .statistics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Operation {
    const fn is_management(self) -> bool {
        matches!(self, Self::Health | Self::Stats | Self::ResetStats)
    }

    const fn is_object_data(self) -> bool {
        matches!(self, Self::PutObject | Self::UploadPart)
    }
}

fn classify(method: &Method, uri: &Uri, headers: &HeaderMap) -> Operation {
    let path = uri.path();
    if method == Method::GET && path == "/healthz" {
        return Operation::Health;
    }
    if method == Method::GET && path == "/_s3_blackhole/stats" {
        return Operation::Stats;
    }
    if method == Method::POST && path == "/_s3_blackhole/reset" {
        return Operation::ResetStats;
    }

    let query = uri.query().unwrap_or_default();
    let is_object_path = bucket_and_key(path).is_some();
    let has_part_number = query_has(query, "partNumber");
    let has_upload_id = query_has(query, "uploadId");
    let has_unsupported_put_subresource = ["acl", "legal-hold", "retention", "tagging", "uploads"]
        .iter()
        .any(|name| query_has(query, name));

    match *method {
        Method::PUT if is_object_path && headers.contains_key("x-amz-copy-source") => {
            Operation::Unsupported
        }
        Method::PUT
            if is_object_path
                && has_part_number
                && has_upload_id
                && !has_unsupported_put_subresource =>
        {
            Operation::UploadPart
        }
        Method::POST if is_object_path && query_has(query, "uploads") => {
            Operation::CreateMultipartUpload
        }
        Method::POST if is_object_path && has_upload_id => Operation::CompleteMultipartUpload,
        Method::DELETE if is_object_path && has_upload_id => Operation::AbortMultipartUpload,
        Method::PUT
            if is_object_path
                && !has_part_number
                && !has_upload_id
                && !has_unsupported_put_subresource =>
        {
            Operation::PutObject
        }
        Method::HEAD if is_object_path => Operation::HeadObject,
        _ => Operation::Unsupported,
    }
}

fn query_has(query: &str, expected: &str) -> bool {
    query
        .split('&')
        .filter_map(|pair| pair.split('=').next())
        .any(|name| name == expected)
}

fn bucket_and_key(path: &str) -> Option<(&str, &str)> {
    let path = path.strip_prefix('/')?;
    let (bucket, key) = path.split_once('/')?;
    if bucket.is_empty() || key.is_empty() {
        None
    } else {
        Some((bucket, key))
    }
}

#[derive(Clone, Copy)]
enum ObjectLength {
    RequestBody,
    Decoded(u64),
    Invalid(&'static str),
}

fn object_length(operation: Operation, headers: &HeaderMap) -> ObjectLength {
    if !operation.is_object_data() || !has_content_encoding(headers, "aws-chunked") {
        return ObjectLength::RequestBody;
    }

    let mut values = headers.get_all("x-amz-decoded-content-length").iter();
    let Some(value) = values.next() else {
        return ObjectLength::Invalid("aws-chunked requests require x-amz-decoded-content-length");
    };
    if values.next().is_some() {
        return ObjectLength::Invalid("x-amz-decoded-content-length must appear exactly once");
    }

    value
        .to_str()
        .ok()
        .and_then(|value| value.parse().ok())
        .map_or(
            ObjectLength::Invalid(
                "x-amz-decoded-content-length must be an unsigned 64-bit integer",
            ),
            ObjectLength::Decoded,
        )
}

fn has_content_encoding(headers: &HeaderMap, expected: &str) -> bool {
    headers
        .get_all(CONTENT_ENCODING)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|encoding| encoding.trim().eq_ignore_ascii_case(expected))
}

struct DrainResult {
    bytes: u64,
    first_byte_ns: Option<u64>,
    last_byte_ns: Option<u64>,
    error: Option<String>,
}

async fn drain<B>(mut body: B, started: Instant) -> DrainResult
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: Display,
{
    let mut bytes = 0_u64;
    let expected_bytes = body.size_hint().exact();
    let receive_started_ns = elapsed_ns(started);
    let mut last_byte_ns = None;
    while let Some(frame) = body.frame().await {
        match frame {
            Ok(frame) => {
                if let Some(data) = frame.data_ref() {
                    let data_bytes = data.len() as u64;
                    bytes += data_bytes;
                    if data_bytes > 0 && expected_bytes == Some(bytes) {
                        last_byte_ns = Some(elapsed_ns(started));
                    }
                }
            }
            Err(error) => {
                if bytes > 0 && last_byte_ns.is_none() {
                    last_byte_ns = Some(elapsed_ns(started));
                }
                return DrainResult {
                    bytes,
                    first_byte_ns: (bytes > 0).then_some(receive_started_ns),
                    last_byte_ns,
                    error: Some(error.to_string()),
                };
            }
        }
    }
    if bytes > 0 && last_byte_ns.is_none() {
        last_byte_ns = Some(elapsed_ns(started));
    }
    DrainResult {
        bytes,
        first_byte_ns: (bytes > 0).then_some(receive_started_ns),
        last_byte_ns,
        error: None,
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

// The public throughput metric is intentionally an approximate floating-point value.
#[allow(clippy::cast_precision_loss)]
fn bytes_as_gib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0 * 1024.0)
}

fn percent_decode(input: &str) -> Cow<'_, str> {
    if !input.as_bytes().contains(&b'%') {
        return Cow::Borrowed(input);
    }

    let input_bytes = input.as_bytes();
    let mut output = Vec::with_capacity(input_bytes.len());
    let mut index = 0;
    while index < input_bytes.len() {
        let decoded = (input_bytes[index] == b'%')
            .then(|| {
                input_bytes
                    .get(index + 1..index + 3)
                    .and_then(|digits| decode_hex_byte(digits[0], digits[1]))
            })
            .flatten();
        if let Some(decoded) = decoded {
            output.push(decoded);
            index += 3;
        } else {
            output.push(input_bytes[index]);
            index += 1;
        }
    }

    String::from_utf8(output)
        .map(Cow::Owned)
        .unwrap_or(Cow::Borrowed(input))
}

fn decode_hex_byte(high: u8, low: u8) -> Option<u8> {
    Some((hex_value(high)? << 4) | hex_value(low)?)
}

const fn hex_value(digit: u8) -> Option<u8> {
    match digit {
        b'0'..=b'9' => Some(digit - b'0'),
        b'a'..=b'f' => Some(digit - b'a' + 10),
        b'A'..=b'F' => Some(digit - b'A' + 10),
        _ => None,
    }
}

fn empty_with_etag(status: StatusCode, etag: &str, request_id: &str) -> Response<ResponseBody> {
    let mut response = response(status, Bytes::new(), "text/plain", request_id);
    response.headers_mut().insert(
        ETAG,
        HeaderValue::from_str(etag).expect("synthetic ETags are valid header values"),
    );
    response
}

fn text_response(status: StatusCode, body: &str, request_id: &str) -> Response<ResponseBody> {
    response(
        status,
        Bytes::copy_from_slice(body.as_bytes()),
        "text/plain; charset=utf-8",
        request_id,
    )
}

fn xml_response(status: StatusCode, body: String, request_id: &str) -> Response<ResponseBody> {
    response(status, Bytes::from(body), "application/xml", request_id)
}

fn s3_error_response(
    status: StatusCode,
    code: &str,
    message: &str,
    request_id: &str,
) -> Response<ResponseBody> {
    xml_response(
        status,
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <Error><Code>{}</Code><Message>{}</Message><RequestId>{}</RequestId></Error>",
            xml_escape(code),
            xml_escape(message),
            xml_escape(request_id),
        ),
        request_id,
    )
}

fn response(
    status: StatusCode,
    body: Bytes,
    content_type: &'static str,
    request_id: &str,
) -> Response<ResponseBody> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, content_type)
        .header("x-amz-request-id", request_id)
        .header("x-amz-id-2", request_id)
        .body(Full::new(body))
        .expect("static response headers are valid")
}

fn xml_escape(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    for character in input.chars() {
        match character {
            '&' => output.push_str("&amp;"),
            '<' => output.push_str("&lt;"),
            '>' => output.push_str("&gt;"),
            '"' => output.push_str("&quot;"),
            '\'' => output.push_str("&apos;"),
            '\u{9}'
            | '\u{A}'
            | '\u{D}'
            | '\u{20}'..='\u{D7FF}'
            | '\u{E000}'..='\u{FFFD}'
            | '\u{10000}'..='\u{10FFFF}' => {
                output.push(character);
            }
            _ => output.push('\u{FFFD}'),
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::error::Error;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use super::*;
    use hyper::body::Frame;
    use tokio::sync::{mpsc, oneshot};

    #[derive(Debug)]
    struct TestBodyError(&'static str);

    impl Display for TestBodyError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(self.0)
        }
    }

    impl Error for TestBodyError {}

    struct ChannelBody {
        receiver: mpsc::UnboundedReceiver<Result<Frame<Bytes>, TestBodyError>>,
        first_poll: Option<oneshot::Sender<()>>,
    }

    impl Body for ChannelBody {
        type Data = Bytes;
        type Error = TestBodyError;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            if let Some(first_poll) = self.first_poll.take() {
                let _ = first_poll.send(());
            }
            self.receiver.poll_recv(context)
        }
    }

    type BodySender = mpsc::UnboundedSender<Result<Frame<Bytes>, TestBodyError>>;

    fn channel_body() -> (BodySender, ChannelBody, oneshot::Receiver<()>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let (first_poll, polled) = oneshot::channel();
        (
            sender,
            ChannelBody {
                receiver,
                first_poll: Some(first_poll),
            },
            polled,
        )
    }

    async fn body_bytes(response: Response<ResponseBody>) -> Bytes {
        response
            .into_body()
            .collect()
            .await
            .expect("Full bodies are infallible")
            .to_bytes()
    }

    #[tokio::test]
    async fn put_object_is_drained_counted_and_discarded() {
        let blackhole = Blackhole::new();
        let request = Request::builder()
            .method(Method::PUT)
            .uri("/bench/an-object")
            .body(Full::new(Bytes::from_static(b"discard me")))
            .unwrap();

        let response = blackhole.handle(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(ETAG).is_some());
        let stats = blackhole.snapshot();
        assert_eq!(stats.put_object_requests, 1);
        assert_eq!(stats.request_body_bytes, 10);
        assert_eq!(stats.object_bytes, 10);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_uploads_produce_coherent_statistics_and_request_ids() {
        const REQUESTS: usize = 128;
        let request_count = u64::try_from(REQUESTS).unwrap();
        let blackhole = Blackhole::new();
        let mut uploads = Vec::new();
        for number in 0..REQUESTS {
            let blackhole = blackhole.clone();
            uploads.push(tokio::spawn(async move {
                let request = Request::builder()
                    .method(Method::PUT)
                    .uri(format!("/bench/object-{number}"))
                    .body(Full::new(Bytes::from_static(b"payload")))
                    .unwrap();
                blackhole.handle(request).await.unwrap()
            }));
        }

        let mut request_ids = HashSet::new();
        for upload in uploads {
            let response = upload.await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            request_ids.insert(response.headers().get("x-amz-request-id").unwrap().clone());
        }

        assert_eq!(request_ids.len(), REQUESTS);
        let stats = blackhole.snapshot();
        assert_eq!(stats.requests, request_count);
        assert_eq!(stats.put_object_requests, request_count);
        assert_eq!(stats.object_bytes, request_count * 7);
        assert_eq!(stats.requests, stats.put_object_requests);
    }

    #[tokio::test]
    async fn aws_chunked_upload_uses_the_decoded_object_length() {
        let blackhole = Blackhole::new();
        let encoded = Bytes::from_static(
            b"5;chunk-signature=ignored\r\nhello\r\n0;chunk-signature=ignored\r\n\r\n",
        );
        let request = Request::builder()
            .method(Method::PUT)
            .uri("/bench/an-object")
            .header(CONTENT_ENCODING, "gzip, aws-chunked")
            .header("x-amz-decoded-content-length", "5")
            .body(Full::new(encoded.clone()))
            .unwrap();

        let response = blackhole.handle(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let stats = blackhole.snapshot();
        assert_eq!(stats.request_body_bytes, encoded.len() as u64);
        assert_eq!(stats.object_bytes, 5);
    }

    #[tokio::test]
    async fn aws_chunked_upload_requires_one_valid_decoded_length() {
        for headers in [
            vec![],
            vec![("x-amz-decoded-content-length", "not-a-number")],
            vec![
                ("x-amz-decoded-content-length", "7"),
                ("x-amz-decoded-content-length", "7"),
            ],
        ] {
            let blackhole = Blackhole::new();
            let mut request = Request::builder()
                .method(Method::PUT)
                .uri("/bench/an-object")
                .header(CONTENT_ENCODING, "aws-chunked");
            for (name, value) in headers {
                request = request.header(name, value);
            }
            let request = request
                .body(Full::new(Bytes::from_static(b"encoded")))
                .unwrap();

            let response = blackhole.handle(request).await.unwrap();

            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let response_body = String::from_utf8(body_bytes(response).await.to_vec()).unwrap();
            assert!(response_body.contains("<Code>InvalidRequest</Code>"));
            let stats = blackhole.snapshot();
            assert_eq!(stats.request_body_bytes, 7);
            assert_eq!(stats.object_bytes, 0);
        }
    }

    #[tokio::test]
    async fn incomplete_aws_chunked_upload_does_not_invent_object_bytes() {
        let blackhole = Blackhole::new();
        let (sender, body, _) = channel_body();
        sender
            .send(Ok(Frame::data(Bytes::from_static(b"encoded-part"))))
            .unwrap();
        sender.send(Err(TestBodyError("broken stream"))).unwrap();
        drop(sender);
        let request = Request::builder()
            .method(Method::PUT)
            .uri("/bench/an-object")
            .header(CONTENT_ENCODING, "aws-chunked")
            .header("x-amz-decoded-content-length", "100")
            .body(body)
            .unwrap();

        let response = blackhole.handle(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let stats = blackhole.snapshot();
        assert_eq!(stats.body_read_errors, 1);
        assert_eq!(stats.request_body_bytes, 12);
        assert_eq!(stats.object_bytes, 0);
    }

    #[tokio::test]
    async fn body_read_errors_report_and_count_partial_data() {
        let blackhole = Blackhole::new();
        let (sender, body, _) = channel_body();
        sender
            .send(Ok(Frame::data(Bytes::from_static(b"part"))))
            .unwrap();
        sender.send(Err(TestBodyError("broken <body>"))).unwrap();
        drop(sender);
        let request = Request::builder()
            .method(Method::PUT)
            .uri("/bench/an-object")
            .body(body)
            .unwrap();

        let response = blackhole.handle(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let response_body = String::from_utf8(body_bytes(response).await.to_vec()).unwrap();
        assert!(response_body.contains("broken &lt;body&gt;"));
        let stats = blackhole.snapshot();
        assert_eq!(stats.body_read_errors, 1);
        assert_eq!(stats.request_body_bytes, 4);
        assert_eq!(stats.object_bytes, 4);
    }

    #[tokio::test]
    async fn management_requests_are_drained_but_not_counted() {
        let blackhole = Blackhole::new();
        let (sender, body, polled) = channel_body();
        let request = Request::builder()
            .method(Method::GET)
            .uri("/healthz")
            .body(body)
            .unwrap();
        let handler = {
            let blackhole = blackhole.clone();
            tokio::spawn(async move { blackhole.handle(request).await.unwrap() })
        };

        polled.await.unwrap();
        assert!(!handler.is_finished());
        sender
            .send(Ok(Frame::data(Bytes::from_static(b"ignored"))))
            .unwrap();
        drop(sender);
        let response = handler.await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(blackhole.snapshot().requests, 0);
        assert_eq!(blackhole.snapshot().request_body_bytes, 0);
    }

    #[tokio::test]
    async fn object_timing_includes_waiting_for_the_body() {
        let blackhole = Blackhole::new();
        let (sender, body, polled) = channel_body();
        let request = Request::builder()
            .method(Method::PUT)
            .uri("/bench/slow-object")
            .body(body)
            .unwrap();
        let handler = {
            let blackhole = blackhole.clone();
            tokio::spawn(async move { blackhole.handle(request).await.unwrap() })
        };

        polled.await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        sender
            .send(Ok(Frame::data(Bytes::from_static(b"payload"))))
            .unwrap();
        drop(sender);
        handler.await.unwrap();

        assert!(blackhole.snapshot().object_receive_seconds >= 0.001);
    }

    #[tokio::test]
    async fn reset_excludes_requests_that_were_already_in_flight() {
        let blackhole = Blackhole::new();
        let (sender, body, polled) = channel_body();
        let request = Request::builder()
            .method(Method::PUT)
            .uri("/bench/old-object")
            .body(body)
            .unwrap();
        let handler = {
            let blackhole = blackhole.clone();
            tokio::spawn(async move { blackhole.handle(request).await.unwrap() })
        };

        polled.await.unwrap();
        assert_eq!(blackhole.snapshot().requests, 1);
        blackhole.reset();
        sender
            .send(Ok(Frame::data(Bytes::from_static(b"old payload"))))
            .unwrap();
        drop(sender);
        assert_eq!(handler.await.unwrap().status(), StatusCode::OK);

        let stats = blackhole.snapshot();
        assert_eq!(stats.requests, 0);
        assert_eq!(stats.request_body_bytes, 0);
        assert_eq!(stats.object_bytes, 0);

        let new_request = Request::builder()
            .method(Method::PUT)
            .uri("/bench/new-object")
            .body(Full::new(Bytes::from_static(b"new")))
            .unwrap();
        blackhole.handle(new_request).await.unwrap();
        let stats = blackhole.snapshot();
        assert_eq!(stats.requests, 1);
        assert_eq!(stats.object_bytes, 3);
    }

    #[tokio::test]
    async fn multipart_sequence_returns_s3_shaped_responses() {
        let blackhole = Blackhole::new();

        let create = Request::builder()
            .method(Method::POST)
            .uri("/bench/large-object?uploads")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let create = blackhole.handle(create).await.unwrap();
        assert_eq!(create.status(), StatusCode::OK);
        let create_body = String::from_utf8(body_bytes(create).await.to_vec()).unwrap();
        assert!(create_body.contains("<UploadId>blackhole-"));

        let part = Request::builder()
            .method(Method::PUT)
            .uri("/bench/large-object?uploadId=id&partNumber=1")
            .body(Full::new(Bytes::from_static(b"part data")))
            .unwrap();
        let part = blackhole.handle(part).await.unwrap();
        assert_eq!(part.status(), StatusCode::OK);
        assert!(part.headers().get(ETAG).is_some());

        let complete = Request::builder()
            .method(Method::POST)
            .uri("/bench/large-object?uploadId=id")
            .body(Full::new(Bytes::from_static(b"<CompleteMultipartUpload/>")))
            .unwrap();
        let complete = blackhole.handle(complete).await.unwrap();
        assert_eq!(complete.status(), StatusCode::OK);
        let complete_body = String::from_utf8(body_bytes(complete).await.to_vec()).unwrap();
        assert!(complete_body.contains("<CompleteMultipartUploadResult"));

        let stats = blackhole.snapshot();
        assert_eq!(stats.create_multipart_requests, 1);
        assert_eq!(stats.upload_part_requests, 1);
        assert_eq!(stats.complete_multipart_requests, 1);
        assert_eq!(stats.object_bytes, 9);
        assert!(stats.request_body_bytes > stats.object_bytes);
    }

    #[tokio::test]
    async fn multipart_xml_decodes_and_escapes_object_paths() {
        let blackhole = Blackhole::new();
        let request = Request::builder()
            .method(Method::POST)
            .uri("/a%26bucket/a%20key%2Fwith%3Cmarkup?uploads")
            .body(Full::new(Bytes::new()))
            .unwrap();

        let response = blackhole.handle(request).await.unwrap();

        let body = String::from_utf8(body_bytes(response).await.to_vec()).unwrap();
        assert!(body.contains("<Bucket>a&amp;bucket</Bucket>"));
        assert!(body.contains("<Key>a key/with&lt;markup</Key>"));
    }

    #[tokio::test]
    async fn abort_multipart_upload_drains_its_body() {
        let blackhole = Blackhole::new();
        let request = Request::builder()
            .method(Method::DELETE)
            .uri("/bench/large-object?uploadId=id")
            .body(Full::new(Bytes::from_static(b"ignored")))
            .unwrap();

        let response = blackhole.handle(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        let stats = blackhole.snapshot();
        assert_eq!(stats.abort_multipart_requests, 1);
        assert_eq!(stats.request_body_bytes, 7);
        assert_eq!(stats.object_bytes, 0);
    }

    #[tokio::test]
    async fn copy_requests_are_not_counted_as_object_uploads() {
        let blackhole = Blackhole::new();
        let request = Request::builder()
            .method(Method::PUT)
            .uri("/bench/copied-object")
            .header("x-amz-copy-source", "/source/object")
            .body(Full::new(Bytes::from_static(b"manifest")))
            .unwrap();

        let response = blackhole.handle(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);
        let response_body = String::from_utf8(body_bytes(response).await.to_vec()).unwrap();
        assert!(response_body.contains("<Code>NotImplemented</Code>"));
        let stats = blackhole.snapshot();
        assert_eq!(stats.unsupported_requests, 1);
        assert_eq!(stats.put_object_requests, 0);
        assert_eq!(stats.request_body_bytes, 8);
        assert_eq!(stats.object_bytes, 0);
    }

    #[tokio::test]
    async fn head_reports_that_discarded_objects_do_not_exist() {
        let blackhole = Blackhole::new();
        let request = Request::builder()
            .method(Method::HEAD)
            .uri("/bench/gone")
            .body(Full::new(Bytes::new()))
            .unwrap();

        let response = blackhole.handle(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(blackhole.snapshot().head_requests, 1);
    }

    #[tokio::test]
    async fn stats_endpoint_reports_json() {
        let blackhole = Blackhole::new();
        let request = Request::builder()
            .method(Method::GET)
            .uri("/_s3_blackhole/stats")
            .body(Full::new(Bytes::new()))
            .unwrap();

        let response = blackhole.handle(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(&body_bytes(response).await).unwrap();
        assert_eq!(body["requests"], 0);
        assert_eq!(body["object_bytes"], 0);
    }

    #[tokio::test]
    async fn reset_endpoint_clears_workload_counters() {
        let blackhole = Blackhole::new();
        let put = Request::builder()
            .method(Method::PUT)
            .uri("/bench/object")
            .body(Full::new(Bytes::from_static(b"payload")))
            .unwrap();
        blackhole.handle(put).await.unwrap();
        assert_eq!(blackhole.snapshot().object_bytes, 7);

        let reset = Request::builder()
            .method(Method::POST)
            .uri("/_s3_blackhole/reset")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let response = blackhole.handle(reset).await.unwrap();

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(blackhole.snapshot().object_bytes, 0);
        assert_eq!(blackhole.snapshot().requests, 0);
    }

    #[test]
    fn routing_requires_an_object_key() {
        let headers = HeaderMap::new();
        assert_eq!(
            classify(&Method::PUT, &"/bucket".parse().unwrap(), &headers),
            Operation::Unsupported
        );
        assert_eq!(
            classify(&Method::PUT, &"/bucket/key".parse().unwrap(), &headers),
            Operation::PutObject
        );
        assert_eq!(
            classify(
                &Method::PUT,
                &"/bucket/key?uploadId=id".parse().unwrap(),
                &headers,
            ),
            Operation::Unsupported
        );
        assert_eq!(
            classify(
                &Method::PUT,
                &"/bucket/key?partNumber=1".parse().unwrap(),
                &headers,
            ),
            Operation::Unsupported
        );
    }

    #[test]
    fn routing_rejects_copy_and_object_subresource_operations() {
        let mut copy_headers = HeaderMap::new();
        copy_headers.insert("x-amz-copy-source", HeaderValue::from_static("/source/key"));
        assert_eq!(
            classify(&Method::PUT, &"/bucket/key".parse().unwrap(), &copy_headers),
            Operation::Unsupported
        );
        assert_eq!(
            classify(
                &Method::PUT,
                &"/bucket/key?uploadId=id&partNumber=1".parse().unwrap(),
                &copy_headers,
            ),
            Operation::Unsupported
        );

        let headers = HeaderMap::new();
        for subresource in ["acl", "legal-hold", "retention", "tagging", "uploads"] {
            let uri = format!("/bucket/key?{subresource}").parse().unwrap();
            assert_eq!(
                classify(&Method::PUT, &uri, &headers),
                Operation::Unsupported
            );
        }
    }

    #[test]
    fn closing_an_untracked_connection_does_not_underflow() {
        let blackhole = Blackhole::new();

        blackhole.connection_closed();

        assert_eq!(blackhole.snapshot().connections_active, 0);
    }

    #[test]
    fn percent_decoding_preserves_malformed_or_non_utf8_paths() {
        assert_eq!(percent_decode("plain"), "plain");
        assert_eq!(percent_decode("a%20key"), "a key");
        assert_eq!(percent_decode("bad%2"), "bad%2");
        assert_eq!(percent_decode("bad%GG"), "bad%GG");
        assert_eq!(percent_decode("bad%FF"), "bad%FF");
    }

    #[test]
    fn xml_values_are_escaped() {
        assert_eq!(xml_escape("<&>\"'"), "&lt;&amp;&gt;&quot;&apos;");
        assert_eq!(
            xml_escape("nul:\0 noncharacter:\u{FFFF} tab:\t"),
            "nul:\u{FFFD} noncharacter:\u{FFFD} tab:\t"
        );
    }
}
