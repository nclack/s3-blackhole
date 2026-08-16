# s3-blackhole

`s3-blackhole` is a write-only S3-compatible endpoint for benchmarking S3
clients and data producers. It consumes complete upload bodies, counts their
bytes, returns synthetic success responses, and stores nothing.

This is not useful for many things: Don't use it as an object store. Don't use
it for evaluating correctness or as a durability test.


## Run

```console
cargo run --release -- --listen 127.0.0.1:9000
```

The default listen address is `127.0.0.1:9000`. On macOS, loopback listeners
request a 128 KiB kernel receive buffer, which is faster than receive-window
autotuning for large local uploads on the benchmarked host. Other platforms and
non-loopback listeners retain the operating system default. Pass
`--socket-receive-buffer-size 0` to retain the OS default explicitly, or pass
another byte count to tune a particular network. The adaptive HTTP/1 connection
buffer defaults to 4 MiB and can be changed with `--http-buffer-size`.

Configure clients for path-style addressing, any region, and arbitrary
credentials. Signed requests are accepted, but their signatures are not
validated.

For example, a client might use the endpoint with:

```console
AWS_ACCESS_KEY_ID=blackhole AWS_SECRET_ACCESS_KEY=blackhole \
  ./build/bench/my-s3-writer-benchmark \
  --s3-bucket bench --s3-region us-east-1 \
  --s3-endpoint http://127.0.0.1:9000
```

Inspect counters while the server is running:

```console
curl http://127.0.0.1:9000/_s3_blackhole/stats
```

Reset workload counters immediately before a measured run without restarting
the listener:

```console
curl -X POST http://127.0.0.1:9000/_s3_blackhole/reset
```

On Ctrl-C (or `SIGTERM` on Unix), the server stops accepting connections and
gives active requests up to 30 seconds to finish before it closes them. Change
that limit with `--shutdown-timeout`; pass `--json` to print the final snapshot
after shutdown.

## Supported write path

| Operation | Behavior |
| --- | --- |
| `PutObject` | Drains the body, counts it as object data, returns a synthetic ETag |
| `CreateMultipartUpload` | Returns a synthetic upload ID |
| `UploadPart` | Drains and counts the part, returns a synthetic ETag |
| `CompleteMultipartUpload` | Drains the manifest and returns valid result XML |
| `AbortMultipartUpload` | Returns `204 No Content` |
| `HeadObject` | Always returns `404 Not Found` because nothing persists |

Other S3 operations return an S3-shaped `NotImplemented` response. Health is
available at `/healthz`.

`request_body_bytes` counts all HTTP-decoded request-body bytes, including a
multipart completion manifest and any `aws-chunked` content-encoding framing.
`object_bytes` counts only `PutObject` and `UploadPart` payloads; for a completed
`aws-chunked` request it uses `x-amz-decoded-content-length`, so signing and
trailer overhead does not inflate object throughput. An `aws-chunked` request
with a missing, duplicate, or invalid decoded length is drained and rejected.
Responses are sent only after their request bodies have been consumed.
Management request bodies are drained but excluded from workload counters.

A reset starts a new measurement generation. Requests that were already in
flight are excluded even if they complete afterward. `object_gib_per_second`
uses the interval from when the server starts receiving the first non-empty
object body until the last included object body data is received; health,
statistics, reset, startup, and later idle time are excluded.

## Benchmark interpretation

The result includes client-side encoding, signing, HTTP framing, socket copying,
and server receive overhead. It excludes storage, replication, encryption at
rest, and durability. On a single machine the client and server still compete
for CPU and memory bandwidth; use separate machines or reserved CPU cores when
that distinction matters.

Dated, machine-specific ceiling measurements are recorded in
[`BENCHMARKS.md`](BENCHMARKS.md).

## Security

The server intentionally accepts unauthenticated data and discards it. It binds
to localhost by default. Do not expose it to an untrusted network.

## License

MIT
