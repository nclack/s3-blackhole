//! Minimal, write-only S3-compatible request handling.
//!
//! `s3-blackhole` consumes upload bodies, counts their bytes, returns the
//! smallest useful S3 responses, and deliberately stores nothing.

use std::convert::Infallible;
use std::fmt::Display;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Body;
use hyper::header::{CONTENT_TYPE, ETAG, HeaderValue};
use hyper::{Method, Request, Response, StatusCode, Uri};
use serde::Serialize;

pub type ResponseBody = Full<Bytes>;

#[derive(Clone)]
pub struct Blackhole {
    counters: Arc<Counters>,
}

struct Counters {
    started: Instant,
    next_request_id: AtomicU64,
    connections_accepted: AtomicU64,
    connections_active: AtomicU64,
    requests: AtomicU64,
    put_object_requests: AtomicU64,
    create_multipart_requests: AtomicU64,
    upload_part_requests: AtomicU64,
    complete_multipart_requests: AtomicU64,
    abort_multipart_requests: AtomicU64,
    head_requests: AtomicU64,
    unsupported_requests: AtomicU64,
    body_read_errors: AtomicU64,
    request_body_bytes: AtomicU64,
    object_bytes: AtomicU64,
    first_object_byte_ns: AtomicU64,
    last_object_byte_ns: AtomicU64,
}

#[derive(Clone, Debug, Serialize)]
pub struct Snapshot {
    pub uptime_seconds: f64,
    pub connections_accepted: u64,
    pub connections_active: u64,
    pub requests: u64,
    pub put_object_requests: u64,
    pub create_multipart_requests: u64,
    pub upload_part_requests: u64,
    pub complete_multipart_requests: u64,
    pub abort_multipart_requests: u64,
    pub head_requests: u64,
    pub unsupported_requests: u64,
    pub body_read_errors: u64,
    pub request_body_bytes: u64,
    pub object_bytes: u64,
    pub object_receive_seconds: f64,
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
    #[must_use]
    pub fn new() -> Self {
        Self {
            counters: Arc::new(Counters {
                started: Instant::now(),
                next_request_id: AtomicU64::new(1),
                connections_accepted: AtomicU64::new(0),
                connections_active: AtomicU64::new(0),
                requests: AtomicU64::new(0),
                put_object_requests: AtomicU64::new(0),
                create_multipart_requests: AtomicU64::new(0),
                upload_part_requests: AtomicU64::new(0),
                complete_multipart_requests: AtomicU64::new(0),
                abort_multipart_requests: AtomicU64::new(0),
                head_requests: AtomicU64::new(0),
                unsupported_requests: AtomicU64::new(0),
                body_read_errors: AtomicU64::new(0),
                request_body_bytes: AtomicU64::new(0),
                object_bytes: AtomicU64::new(0),
                first_object_byte_ns: AtomicU64::new(0),
                last_object_byte_ns: AtomicU64::new(0),
            }),
        }
    }

    pub fn connection_opened(&self) {
        self.counters
            .connections_accepted
            .fetch_add(1, Ordering::Relaxed);
        self.counters
            .connections_active
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn connection_closed(&self) {
        self.counters
            .connections_active
            .fetch_sub(1, Ordering::Relaxed);
    }

    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        let uptime_seconds = self.counters.started.elapsed().as_secs_f64();
        let object_bytes = self.counters.object_bytes.load(Ordering::Relaxed);
        let first_object_byte_ns = self.counters.first_object_byte_ns.load(Ordering::Relaxed);
        let last_object_byte_ns = self.counters.last_object_byte_ns.load(Ordering::Relaxed);
        let object_receive_seconds =
            last_object_byte_ns.saturating_sub(first_object_byte_ns) as f64 / 1_000_000_000.0;
        let object_gib_per_second = if object_receive_seconds > 0.0 {
            object_bytes as f64 / (1024.0 * 1024.0 * 1024.0) / object_receive_seconds
        } else {
            0.0
        };

        Snapshot {
            uptime_seconds,
            connections_accepted: self.counters.connections_accepted.load(Ordering::Relaxed),
            connections_active: self.counters.connections_active.load(Ordering::Relaxed),
            requests: self.counters.requests.load(Ordering::Relaxed),
            put_object_requests: self.counters.put_object_requests.load(Ordering::Relaxed),
            create_multipart_requests: self
                .counters
                .create_multipart_requests
                .load(Ordering::Relaxed),
            upload_part_requests: self.counters.upload_part_requests.load(Ordering::Relaxed),
            complete_multipart_requests: self
                .counters
                .complete_multipart_requests
                .load(Ordering::Relaxed),
            abort_multipart_requests: self
                .counters
                .abort_multipart_requests
                .load(Ordering::Relaxed),
            head_requests: self.counters.head_requests.load(Ordering::Relaxed),
            unsupported_requests: self.counters.unsupported_requests.load(Ordering::Relaxed),
            body_read_errors: self.counters.body_read_errors.load(Ordering::Relaxed),
            request_body_bytes: self.counters.request_body_bytes.load(Ordering::Relaxed),
            object_bytes,
            object_receive_seconds,
            object_gib_per_second,
        }
    }

    /// Reset workload counters without restarting the listener.
    pub fn reset(&self) {
        for counter in [
            &self.counters.requests,
            &self.counters.put_object_requests,
            &self.counters.create_multipart_requests,
            &self.counters.upload_part_requests,
            &self.counters.complete_multipart_requests,
            &self.counters.abort_multipart_requests,
            &self.counters.head_requests,
            &self.counters.unsupported_requests,
            &self.counters.body_read_errors,
            &self.counters.request_body_bytes,
            &self.counters.object_bytes,
            &self.counters.first_object_byte_ns,
            &self.counters.last_object_byte_ns,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
    }

    pub async fn handle<B>(&self, request: Request<B>) -> Result<Response<ResponseBody>, Infallible>
    where
        B: Body<Data = Bytes> + Unpin,
        B::Error: Display,
    {
        let operation = classify(request.method(), request.uri());
        let path = request.uri().path().to_owned();
        let request_number = self
            .counters
            .next_request_id
            .fetch_add(1, Ordering::Relaxed);
        let request_id = format!("{request_number:016x}");

        if operation == Operation::Health {
            return Ok(text_response(StatusCode::OK, "ok\n", &request_id));
        }

        if operation == Operation::Stats {
            let body = serde_json::to_vec_pretty(&self.snapshot())
                .expect("serializing a statistics snapshot cannot fail");
            return Ok(response(
                StatusCode::OK,
                Bytes::from(body),
                "application/json",
                &request_id,
            ));
        }

        if operation == Operation::ResetStats {
            self.reset();
            return Ok(response(
                StatusCode::NO_CONTENT,
                Bytes::new(),
                "text/plain",
                &request_id,
            ));
        }

        self.counters.requests.fetch_add(1, Ordering::Relaxed);
        self.note_operation(operation);

        let object_started_ns = matches!(operation, Operation::PutObject | Operation::UploadPart)
            .then(|| self.elapsed_ns());
        if let Some(started_ns) = object_started_ns {
            let _ = self.counters.first_object_byte_ns.compare_exchange(
                0,
                started_ns,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }

        let (_, body) = request.into_parts();
        let (body_bytes, read_error) = drain(body).await;
        self.counters
            .request_body_bytes
            .fetch_add(body_bytes, Ordering::Relaxed);
        if matches!(operation, Operation::PutObject | Operation::UploadPart) {
            self.counters
                .object_bytes
                .fetch_add(body_bytes, Ordering::Relaxed);
            self.counters
                .last_object_byte_ns
                .store(self.elapsed_ns(), Ordering::Relaxed);
        }

        if let Some(message) = read_error {
            self.counters
                .body_read_errors
                .fetch_add(1, Ordering::Relaxed);
            return Ok(s3_error_response(
                StatusCode::BAD_REQUEST,
                "IncompleteBody",
                &format!("request body could not be read: {message}"),
                &request_id,
            ));
        }

        let (bucket, key) = bucket_and_key(&path).unwrap_or(("blackhole", "object"));
        let etag = format!("\"blackhole-{request_id}\"");

        let result = match operation {
            Operation::PutObject => empty_with_etag(StatusCode::OK, &etag, &request_id),
            Operation::CreateMultipartUpload => {
                let body = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                     <InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                     <Bucket>{}</Bucket><Key>{}</Key><UploadId>blackhole-{}</UploadId>\
                     </InitiateMultipartUploadResult>",
                    xml_escape(bucket),
                    xml_escape(key),
                    request_id,
                );
                xml_response(StatusCode::OK, body, &request_id)
            }
            Operation::UploadPart => empty_with_etag(StatusCode::OK, &etag, &request_id),
            Operation::CompleteMultipartUpload => {
                let body = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                     <CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                     <Location>http://s3-blackhole.invalid/{}/{}</Location>\
                     <Bucket>{}</Bucket><Key>{}</Key><ETag>&quot;blackhole-{}&quot;</ETag>\
                     </CompleteMultipartUploadResult>",
                    xml_escape(bucket),
                    xml_escape(key),
                    xml_escape(bucket),
                    xml_escape(key),
                    request_id,
                );
                xml_response(StatusCode::OK, body, &request_id)
            }
            Operation::AbortMultipartUpload => response(
                StatusCode::NO_CONTENT,
                Bytes::new(),
                "text/plain",
                &request_id,
            ),
            Operation::HeadObject => response(
                StatusCode::NOT_FOUND,
                Bytes::new(),
                "text/plain",
                &request_id,
            ),
            Operation::Unsupported => s3_error_response(
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "s3-blackhole only implements write-path benchmark operations",
                &request_id,
            ),
            Operation::Health | Operation::Stats | Operation::ResetStats => unreachable!(),
        };

        Ok(result)
    }

    fn note_operation(&self, operation: Operation) {
        let counter = match operation {
            Operation::PutObject => Some(&self.counters.put_object_requests),
            Operation::CreateMultipartUpload => Some(&self.counters.create_multipart_requests),
            Operation::UploadPart => Some(&self.counters.upload_part_requests),
            Operation::CompleteMultipartUpload => Some(&self.counters.complete_multipart_requests),
            Operation::AbortMultipartUpload => Some(&self.counters.abort_multipart_requests),
            Operation::HeadObject => Some(&self.counters.head_requests),
            Operation::Unsupported => Some(&self.counters.unsupported_requests),
            Operation::Health | Operation::Stats | Operation::ResetStats => None,
        };
        if let Some(counter) = counter {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn elapsed_ns(&self) -> u64 {
        u64::try_from(self.counters.started.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }
}

fn classify(method: &Method, uri: &Uri) -> Operation {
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

    match *method {
        Method::PUT
            if is_object_path && query_has(query, "partNumber") && query_has(query, "uploadId") =>
        {
            Operation::UploadPart
        }
        Method::POST if is_object_path && query_has(query, "uploads") => {
            Operation::CreateMultipartUpload
        }
        Method::POST if is_object_path && query_has(query, "uploadId") => {
            Operation::CompleteMultipartUpload
        }
        Method::DELETE if is_object_path && query_has(query, "uploadId") => {
            Operation::AbortMultipartUpload
        }
        Method::PUT if is_object_path => Operation::PutObject,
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

async fn drain<B>(mut body: B) -> (u64, Option<String>)
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: Display,
{
    let mut bytes = 0_u64;
    while let Some(frame) = body.frame().await {
        match frame {
            Ok(frame) => {
                if let Some(data) = frame.data_ref() {
                    bytes = bytes.saturating_add(data.len() as u64);
                }
            }
            Err(error) => return (bytes, Some(error.to_string())),
        }
    }
    (bytes, None)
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
            _ => output.push(character),
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(
            classify(&Method::PUT, &"/bucket".parse().unwrap()),
            Operation::Unsupported
        );
        assert_eq!(
            classify(&Method::PUT, &"/bucket/key".parse().unwrap()),
            Operation::PutObject
        );
    }

    #[test]
    fn xml_values_are_escaped() {
        assert_eq!(xml_escape("<&>\"'"), "&lt;&amp;&gt;&quot;&apos;");
    }
}
