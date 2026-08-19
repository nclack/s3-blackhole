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

/// How closely the sink imitates a real server's response timing.
///
/// A pure sink answers as soon as it has read the body, which hides the cost
/// of a client that does not keep enough uploads in flight. A real object
/// store answers a part only once the data is safe, so its acknowledgements
/// are both delayed and rate limited.
#[derive(Clone, Copy, Debug, Default)]
pub struct ResponseTiming {
    /// Fixed delay added to every S3 response.
    pub fixed_delay: Duration,
    /// Bytes per second each connection is allowed to acknowledge.
    pub connection_bytes_per_second: Option<u64>,
}

/// Startup settings for a [`Blackhole`].
#[derive(Clone, Debug)]
pub struct Settings {
    /// Number of independent counter shards, normally one per accept thread.
    pub shards: usize,
    /// Response timing model.
    pub timing: ResponseTiming,
    /// Connections served at once before further ones are told to slow down.
    pub max_connections: Option<u64>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            shards: 1,
            timing: ResponseTiming::default(),
            max_connections: None,
        }
    }
}

/// Shared S3 request handler and statistics collector.
///
/// Each clone carries a shard index. Counters live in per-shard cache lines so
/// that accept threads never write to the same line, and are summed when a
/// snapshot is taken.
#[derive(Clone)]
pub struct Blackhole {
    counters: Arc<Counters>,
    shard: usize,
}

struct Counters {
    started: Instant,
    generation: AtomicU64,
    active_connections: AtomicU64,
    shards: Vec<Shard>,
    settings: Settings,
}

#[repr(align(64))]
struct Shard {
    next_request_id: AtomicU64,
    statistics: Mutex<Statistics>,
}

#[derive(Default)]
struct Statistics {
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
    connections_rejected: u64,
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
    /// Connections told to slow down because the connection limit was reached.
    pub connections_rejected: u64,
    /// Object bytes per counter shard, for spotting an unbalanced accept load.
    pub shard_object_bytes: Vec<u64>,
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
    /// Create a single-shard collector with a pure-sink response timing.
    #[must_use]
    pub fn new() -> Self {
        Self::with_settings(Settings::default())
    }

    /// Create a collector sized and timed by `settings`.
    #[must_use]
    pub fn with_settings(settings: Settings) -> Self {
        let shard_count = settings.shards.max(1);
        let shards = (0..shard_count)
            .map(|index| Shard {
                next_request_id: AtomicU64::new(request_id_base(index)),
                statistics: Mutex::new(Statistics::default()),
            })
            .collect();
        Self {
            counters: Arc::new(Counters {
                started: Instant::now(),
                generation: AtomicU64::new(0),
                active_connections: AtomicU64::new(0),
                shards,
                settings,
            }),
            shard: 0,
        }
    }

    /// Return a handle whose counters live in the given shard.
    ///
    /// Give each accept thread its own shard so their counter writes never
    /// share a cache line.
    #[must_use]
    pub fn shard(&self, index: usize) -> Self {
        Self {
            counters: Arc::clone(&self.counters),
            shard: index % self.counters.shards.len(),
        }
    }

    /// Number of counter shards.
    #[must_use]
    pub fn shards(&self) -> usize {
        self.counters.shards.len()
    }

    /// Record an accepted connection, reporting whether it exceeds the limit.
    ///
    /// A connection over the limit is still served, but every request on it is
    /// answered with `SlowDown` so a client exercises its retry path.
    #[must_use]
    pub fn connection_opened(&self) -> Admission {
        let active = self
            .counters
            .active_connections
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        let mut statistics = self.statistics();
        statistics.connections_accepted = statistics.connections_accepted.saturating_add(1);
        statistics.connections_active = statistics.connections_active.saturating_add(1);
        match self.counters.settings.max_connections {
            Some(limit) if active > limit => {
                statistics.connections_rejected = statistics.connections_rejected.saturating_add(1);
                Admission::SlowDown
            }
            _ => Admission::Accepted,
        }
    }

    /// Record that an accepted connection has closed.
    pub fn connection_closed(&self) {
        self.counters
            .active_connections
            .fetch_sub(1, Ordering::Relaxed);
        let mut statistics = self.statistics();
        statistics.connections_active = statistics.connections_active.saturating_sub(1);
    }

    /// Return a snapshot of the current counters, summed over every shard.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        let mut total = Statistics::default();
        let mut shard_object_bytes = Vec::with_capacity(self.counters.shards.len());
        for shard in &self.counters.shards {
            let statistics = lock(&shard.statistics);
            shard_object_bytes.push(statistics.object_bytes);
            total.add(&statistics);
        }

        let uptime_seconds = self.counters.started.elapsed().as_secs_f64();
        let object_receive_seconds = match (total.first_object_byte_ns, total.last_object_byte_ns) {
            (Some(first), Some(last)) => {
                Duration::from_nanos(last.saturating_sub(first)).as_secs_f64()
            }
            _ => 0.0,
        };
        let object_gib_per_second = if object_receive_seconds > 0.0 {
            bytes_as_gib(total.object_bytes) / object_receive_seconds
        } else {
            0.0
        };

        Snapshot {
            uptime_seconds,
            connections_accepted: total.connections_accepted,
            connections_active: total.connections_active,
            requests: total.requests,
            put_object_requests: total.put_object_requests,
            create_multipart_requests: total.create_multipart_requests,
            upload_part_requests: total.upload_part_requests,
            complete_multipart_requests: total.complete_multipart_requests,
            abort_multipart_requests: total.abort_multipart_requests,
            head_requests: total.head_requests,
            unsupported_requests: total.unsupported_requests,
            body_read_errors: total.body_read_errors,
            request_body_bytes: total.request_body_bytes,
            object_bytes: total.object_bytes,
            object_receive_seconds,
            object_gib_per_second,
            connections_rejected: total.connections_rejected,
            shard_object_bytes,
        }
    }

    /// Reset workload counters without restarting the listener.
    pub fn reset(&self) {
        self.counters.generation.fetch_add(1, Ordering::SeqCst);
        for shard in &self.counters.shards {
            let mut statistics = lock(&shard.statistics);
            let connections_accepted = statistics.connections_accepted;
            let connections_active = statistics.connections_active;
            *statistics = Statistics {
                connections_accepted,
                connections_active,
                ..Statistics::default()
            };
        }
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
        self.respond(request, Admission::Accepted).await
    }

    async fn respond<B>(
        &self,
        request: Request<B>,
        admission: Admission,
    ) -> Result<Response<ResponseBody>, Infallible>
    where
        B: Body<Data = Bytes> + Unpin,
        B::Error: Display,
    {
        let (parts, body) = request.into_parts();
        let operation = classify(&parts.method, &parts.uri, &parts.headers);
        let path = parts.uri.path().to_owned();
        let object_length = object_length(operation, &parts.headers);
        let request_number = self.counters.shards[self.shard]
            .next_request_id
            .fetch_add(1, Ordering::Relaxed);
        let request_id = format!("{request_number:016x}");
        // A connection over the limit is drained but excluded from the workload
        // counters, because the client is being told to send those bytes again.
        let counted = !operation.is_management() && admission == Admission::Accepted;
        let generation = counted.then(|| self.begin_request(operation));
        let drained = drain(body, self.counters.started).await;

        if let Some(generation) = generation {
            self.finish_request(generation, operation, &drained, object_length);
        }
        if !operation.is_management() {
            self.wait_for_acknowledgement(&drained).await;
        }
        if admission == Admission::SlowDown {
            return Ok(s3_error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "SlowDown",
                "too many connections are open; reduce the connection count and retry",
                &request_id,
            ));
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

    /// Hold the response back so acknowledgements look like a real server's.
    ///
    /// A real object store answers a part only once the data is safe, so it
    /// both adds latency and caps how fast one connection can be answered.
    async fn wait_for_acknowledgement(&self, drained: &DrainResult) {
        let timing = &self.counters.settings.timing;
        let mut delay = timing.fixed_delay;
        if let Some(rate) = timing.connection_bytes_per_second.filter(|rate| *rate > 0) {
            #[allow(clippy::cast_precision_loss)]
            let budget = Duration::from_secs_f64(drained.bytes as f64 / rate as f64);
            delay += budget.saturating_sub(drained.receive_duration());
        }
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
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
        let generation = self.counters.generation.load(Ordering::SeqCst);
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
        generation
    }

    fn finish_request(
        &self,
        generation: u64,
        operation: Operation,
        drained: &DrainResult,
        object_length: ObjectLength,
    ) {
        if self.counters.generation.load(Ordering::SeqCst) != generation {
            return;
        }
        let mut statistics = self.statistics();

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
        lock(&self.counters.shards[self.shard].statistics)
    }
}

/// One accepted connection, holding the state that is per-connection.
///
/// Dropping this records the connection as closed.
pub struct Connection {
    blackhole: Blackhole,
    admission: Admission,
    requests: AtomicU64,
    max_requests: Option<u64>,
}

impl Blackhole {
    /// Register a newly accepted connection.
    #[must_use]
    pub fn accept_connection(&self, max_requests: Option<u64>) -> Connection {
        let admission = self.connection_opened();
        Connection {
            blackhole: self.clone(),
            admission,
            requests: AtomicU64::new(0),
            max_requests,
        }
    }
}

impl Connection {
    /// Drain and answer one request on this connection.
    ///
    /// # Errors
    ///
    /// This handler is infallible.
    pub async fn handle<B>(&self, request: Request<B>) -> Result<Response<ResponseBody>, Infallible>
    where
        B: Body<Data = Bytes> + Unpin,
        B::Error: Display,
    {
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.blackhole.respond(request, self.admission).await
    }

    /// Whether the server should stop reusing this connection.
    ///
    /// Real servers retire connections, so a client has to reconnect during a
    /// long run rather than holding one connection open forever.
    #[must_use]
    pub fn is_exhausted(&self) -> bool {
        self.max_requests
            .is_some_and(|limit| self.requests.load(Ordering::Relaxed) >= limit)
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.blackhole.connection_closed();
    }
}

/// Whether a newly accepted connection is within the connection limit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Admission {
    /// Serve the connection normally.
    Accepted,
    /// Answer every request on this connection with `SlowDown`.
    SlowDown,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Request ids stay unique across shards by giving each shard its own range.
const fn request_id_base(shard: usize) -> u64 {
    ((shard as u64) << 48) | 1
}

impl Statistics {
    fn add(&mut self, other: &Self) {
        self.connections_accepted += other.connections_accepted;
        self.connections_active += other.connections_active;
        self.requests += other.requests;
        self.put_object_requests += other.put_object_requests;
        self.create_multipart_requests += other.create_multipart_requests;
        self.upload_part_requests += other.upload_part_requests;
        self.complete_multipart_requests += other.complete_multipart_requests;
        self.abort_multipart_requests += other.abort_multipart_requests;
        self.head_requests += other.head_requests;
        self.unsupported_requests += other.unsupported_requests;
        self.body_read_errors += other.body_read_errors;
        self.request_body_bytes += other.request_body_bytes;
        self.object_bytes += other.object_bytes;
        self.connections_rejected += other.connections_rejected;
        self.first_object_byte_ns = merge(
            self.first_object_byte_ns,
            other.first_object_byte_ns,
            u64::min,
        );
        self.last_object_byte_ns = merge(
            self.last_object_byte_ns,
            other.last_object_byte_ns,
            u64::max,
        );
    }
}

fn merge(current: Option<u64>, incoming: Option<u64>, pick: fn(u64, u64) -> u64) -> Option<u64> {
    match (current, incoming) {
        (Some(current), Some(incoming)) => Some(pick(current, incoming)),
        (value, None) | (None, value) => value,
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

impl DrainResult {
    fn receive_duration(&self) -> Duration {
        match (self.first_byte_ns, self.last_byte_ns) {
            (Some(first), Some(last)) => Duration::from_nanos(last.saturating_sub(first)),
            _ => Duration::ZERO,
        }
    }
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

    fn upload_part(body: &'static str) -> Request<Full<Bytes>> {
        Request::builder()
            .method(Method::PUT)
            .uri("/bench/object?partNumber=1&uploadId=u")
            .body(Full::new(Bytes::from_static(body.as_bytes())))
            .unwrap()
    }

    #[tokio::test]
    async fn a_connection_over_the_limit_is_told_to_slow_down() {
        let blackhole = Blackhole::with_settings(Settings {
            max_connections: Some(1),
            ..Settings::default()
        });

        let first = blackhole.accept_connection(None);
        let second = blackhole.accept_connection(None);
        let accepted = first.handle(upload_part("payload")).await.unwrap();
        let refused = second.handle(upload_part("payload")).await.unwrap();

        assert_eq!(accepted.status(), StatusCode::OK);
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(
            String::from_utf8_lossy(&body_bytes(refused).await).contains("SlowDown"),
            "expected a SlowDown error code",
        );

        // The refused body was drained but must not inflate the workload, since
        // the client will send those bytes again.
        let snapshot = blackhole.snapshot();
        assert_eq!(snapshot.requests, 1);
        assert_eq!(snapshot.object_bytes, 7);
        assert_eq!(snapshot.connections_accepted, 2);
        assert_eq!(snapshot.connections_rejected, 1);
    }

    #[tokio::test]
    async fn a_fixed_delay_holds_the_response_back() {
        let blackhole = Blackhole::with_settings(Settings {
            timing: ResponseTiming {
                fixed_delay: Duration::from_millis(60),
                connection_bytes_per_second: None,
            },
            ..Settings::default()
        });

        let started = Instant::now();
        let response = blackhole.handle(upload_part("payload")).await.unwrap();
        let waited = started.elapsed();

        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            waited >= Duration::from_millis(50),
            "waited only {waited:?}"
        );
    }

    #[tokio::test]
    async fn a_connection_bandwidth_cap_delays_by_the_body_size() {
        let blackhole = Blackhole::with_settings(Settings {
            timing: ResponseTiming {
                fixed_delay: Duration::ZERO,
                connection_bytes_per_second: Some(100),
            },
            ..Settings::default()
        });

        // Seven bytes at 100 bytes per second is 70 ms.
        let started = Instant::now();
        blackhole.handle(upload_part("payload")).await.unwrap();
        let waited = started.elapsed();

        assert!(
            waited >= Duration::from_millis(60),
            "waited only {waited:?}"
        );
    }

    #[tokio::test]
    async fn management_requests_skip_the_delay() {
        let blackhole = Blackhole::with_settings(Settings {
            timing: ResponseTiming {
                fixed_delay: Duration::from_secs(30),
                connection_bytes_per_second: None,
            },
            ..Settings::default()
        });

        let request = Request::builder()
            .uri("/_s3_blackhole/stats")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let response = tokio::time::timeout(Duration::from_secs(2), blackhole.handle(request))
            .await
            .expect("statistics must stay answerable while uploads are delayed")
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn shards_keep_their_own_counters_and_request_ids() {
        let blackhole = Blackhole::with_settings(Settings {
            shards: 4,
            ..Settings::default()
        });
        assert_eq!(blackhole.shards(), 4);

        let mut etags = Vec::new();
        for index in 0..4 {
            let response = blackhole
                .shard(index)
                .handle(upload_part("payload"))
                .await
                .unwrap();
            etags.push(
                response
                    .headers()
                    .get(ETAG)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_owned(),
            );
        }

        etags.sort();
        etags.dedup();
        assert_eq!(etags.len(), 4, "request ids must stay unique across shards");

        let snapshot = blackhole.snapshot();
        assert_eq!(snapshot.requests, 4);
        assert_eq!(snapshot.object_bytes, 28);
        assert_eq!(snapshot.shard_object_bytes, vec![7, 7, 7, 7]);
    }

    #[test]
    fn a_connection_retires_after_its_request_limit() {
        let blackhole = Blackhole::new();
        let connection = blackhole.accept_connection(Some(2));

        assert!(!connection.is_exhausted());
        connection.requests.store(2, Ordering::Relaxed);
        assert!(connection.is_exhausted());
    }

    #[test]
    fn closing_a_connection_releases_its_slot() {
        let blackhole = Blackhole::with_settings(Settings {
            max_connections: Some(1),
            ..Settings::default()
        });

        drop(blackhole.accept_connection(None));
        let next = blackhole.accept_connection(None);

        assert_eq!(next.admission, Admission::Accepted);
        assert_eq!(blackhole.snapshot().connections_active, 1);
    }
}
