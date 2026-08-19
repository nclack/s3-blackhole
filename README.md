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

The default listen address is `127.0.0.1:9000`.

The adaptive HTTP/1 connection buffer defaults to 4 MiB and can be changed with
`--http-buffer-size`. On macOS, loopback listeners request a 128 KiB kernel
receive buffer, which is faster than receive-window autotuning for large local
uploads on the benchmarked host. Other platforms and non-loopback listeners
retain the operating system default; on Linux, setting
`--socket-receive-buffer-size` turns off receive-window autotuning, so leaving
it alone is usually faster. Pass `--socket-receive-buffer-size 0` to retain the
OS default explicitly, or another byte count to tune a particular network.

## Client configuration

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

## Connection handling

`--shards` sets how many accept threads run, each with its own listening socket
and its own counters. It defaults to four, or the core count when that is
smaller. Every thread binds the same address with `SO_REUSEPORT`, so the kernel
picks a thread for each new connection and keeps that connection there for its
whole life.

One connection is therefore served by one core, and aggregate throughput comes
from opening many connections rather than from a few fast ones. That matches a
real cluster, where each connection is handled start to finish by a single
protocol server. A single-threaded sink instead reports that a small connection
pool is best, which is the opposite of what a client should do against real
storage.

Repeat `--listen` to bind several addresses or ports at once:

```console
cargo run --release -- --listen 0.0.0.0:9000 --listen 0.0.0.0:9001
```

A client handed the whole set has to spread its connections the way it would
across a pool of storage endpoints, rather than being given one address and
never having to choose.

### Choosing a shard count

Four threads saturate a 200 Gbit/s link, so the default is enough for every
network measured so far. Raise it only after measuring that the wire is faster
than four threads can fill.

Do not raise it when the server shares a machine with the client. Each accept
thread takes a core the client could be sending from, and a client that opens
only a few dozen connections leaves most of the threads idle while still paying
for them. On a 64-core node with both on it, 64 threads ran 18% slower than
four and 23% slower than two. Across two nodes, where the server owns its cores, anything from two
threads up performed the same.

## Imitating a real server

A pure sink answers as soon as it has read the body. A real object store
answers a part only once the data is safe, so its acknowledgements are both
delayed and rate limited, and it retires connections rather than holding them
open forever. These settings add that back:

| Setting | Effect |
| --- | --- |
| `--response-delay-ms` | Holds every S3 response back by a fixed time |
| `--connection-bytes-per-second` | Caps how fast one connection is answered |
| `--max-connections` | Answers `SlowDown` on connections past the limit |
| `--max-requests-per-connection` | Closes a connection after that many requests |
| `--idle-timeout` | Closes a connection that waits too long for a request |

All of them are off by default, which keeps the sink an upper bound. Turning
them on shows whether a client keeps enough uploads in flight to cover
acknowledge latency, and whether it handles a closed connection and a
`SlowDown` retry.

The bandwidth cap works by delaying the response rather than by reading the
socket more slowly, so a client sees the throughput limit but not the exact TCP
backpressure real storage would produce. Connections past `--max-connections`
are drained but left out of the workload counters, because the client is being
told to send those bytes again. A connection that starts over the limit stays
over it until the client closes and reconnects.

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

`shard_object_bytes` reports object bytes per accept thread. A run where a few
shards hold most of the bytes means the kernel put the connections on few
threads, which caps throughput the same way an unbalanced endpoint pool caps a
real cluster. `connections_rejected` counts connections that were answered with
`SlowDown`.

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

Measure the network path before measuring the server. `iperf3` between the same
two hosts gives the rate the server cannot exceed, and a single `iperf3` stream
gives the rate one connection cannot exceed. Comparing those two numbers against
this server's tells you whether a result is limited by the network, by one core,
or by the client. Without them a throughput figure says very little.

Dated, machine-specific ceiling measurements are recorded in
[`BENCHMARKS.md`](BENCHMARKS.md).

## Security

The server intentionally accepts unauthenticated data and discards it. It binds
to localhost by default. Do not expose it to an untrusted network.

## License

MIT
