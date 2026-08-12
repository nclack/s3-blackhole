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

The default listen address is `127.0.0.1:9000`. Configure clients for path-style
addressing, any region, and arbitrary credentials. Signed requests are accepted,
but their signatures are not validated.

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

Pass `--json` to print the final snapshot when the server receives Ctrl-C.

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

`request_body_bytes` counts all decoded HTTP request-body bytes, including a
multipart completion manifest. `object_bytes` counts only `PutObject` and
`UploadPart` payloads. Responses are sent only after their request bodies have
been consumed. `object_gib_per_second` uses the interval from the first object
body starting until the last object body completes; health, statistics, reset,
startup, and later idle time are excluded.

## Benchmark interpretation

The result includes client-side encoding, signing, HTTP framing, socket copying,
and server receive overhead. It excludes storage, replication, encryption at
rest, and durability. On a single machine the client and server still compete
for CPU and memory bandwidth; use separate machines or reserved CPU cores when
that distinction matters.

## Security

The server intentionally accepts unauthenticated data and discards it. It binds
to localhost by default. Do not expose it to an untrusted network.

## License

MIT
