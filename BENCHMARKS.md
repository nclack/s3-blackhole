# Benchmarks

These results characterize particular machines and workloads. They are not a
portable performance guarantee. Add new dated sections rather than replacing
old results so changes in the program, toolchain, and host remain visible.

## 2026-08-19: shard count when the server shares the client's machine

The measurement in the next section held the server and client on separate
nodes. A sink is often run beside the thing it measures instead, and there the
old default of one thread per core is harmful. The default was changed to four
accept threads for this reason.

### Host and workload

- Same cluster and `cpu` partition, AMD Turin, 64 cores per allocation
- Client is a `chucky` benchmark using the AWS CRT S3 client, writing 37.5 GiB
  as 2 MiB chunks with no compression, `--s3-throughput-gbps 10`
- The client opens 26 connections in this scenario and holds that number at
  every shard count
- Co-located runs reach the server over loopback; two-node runs cross the
  network

### Server and client on one node

Shard sweep, three repeats, medians of client-measured GiB/s:

| Shards | 1 | 2 | 4 | 8 | 16 | 32 | 64 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| GiB/s | 6.14 | **7.01** | 6.56 | 6.45 | 5.48 | 5.43 | 5.37 |

Throughput peaks at two threads and falls to a floor from sixteen on. Sixty-four
threads, the old default on this node, is 18% below four and 23% below two.

Interleaved five-repeat comparison against the previous release, medians:

| Server | GiB/s | Wall | Sink stage |
| --- | ---: | ---: | ---: |
| `4dbcc7d`, single-threaded | 6.58 | 5.70 s | 3116 ms |
| `793ab5b`, 64 shards | 5.35 | 7.01 s | 4284 ms |
| `793ab5b`, `--shards 2` | 7.08 | 5.30 s | 2675 ms |

At its old default the sharded server was slower for this client than the
single-threaded server it replaced. Given a small shard count it is faster.

### The same client across two nodes

One repeat per point, server alone on its own node:

| Shards | 1 | 2 | 4 | 8 | 16 | 32 | 64 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| GiB/s | 6.63 | 7.84 | 8.15 | 7.83 | 8.09 | 8.04 | 7.90 |

There is no falloff. Everything from two threads up is the same to within the
spread of a single run, and `4dbcc7d` on the same path gave 6.22. So the cost is
not in the receive path: it is the accept threads taking cores away from the
client. A co-located run cannot tell a server change from a scheduling change,
which is worth remembering before reading one as the other.

Note that this client is far below the wire either way. It reaches 8 GiB/s
against a server that measures 22.6 GiB/s with `ceiling_client`, because it
waits for each write to be acknowledged before starting the next.

## 2026-08-19: one accept thread per core on a Linux cluster

The receive path was rebuilt to accept on many threads instead of one, and
measured between two nodes over a real network rather than over loopback. On
this path the server now runs at the speed of the wire.

### Host and build

- CoreWeave Slurm cluster (CZ Biohub Reef), `cpu` partition, two nodes held
  exclusively
- 192 cores and 1.5 TiB memory per node, AMD Turin
- Server and client on separate nodes; TCP congestion control `bbr`
- `net.ipv4.tcp_rmem` maximum 512 MiB, receive-window autotuning left on
- Rust 1.96.0, `cargo build --release --locked`

### Reference ladder

Three numbers bound the result. Each was measured on the same node pair.

| Measurement | Gbit/s | GiB/s |
| --- | ---: | ---: |
| `iperf3` raw TCP, 1 stream | 67.0 | 7.8 |
| `iperf3` raw TCP, 8 to 64 streams | 180 to 197 | 21.0 to 22.9 |
| `s3-blackhole` before this change, best pool | 69.7 | 8.11 |
| `s3-blackhole` after this change, best pool | 194.4 | 22.63 |

The single-threaded server reached 8.11 GiB/s no matter how many connections
the client opened, which is one TCP stream's worth of receive. It was limited
by its one thread, not by the network. The sharded server reaches 22.63 GiB/s,
which is 99% of the 22.9 GiB/s raw TCP ceiling, so the remaining cost of HTTP
parsing and byte counting is not measurable on this path.

Note that the interface reports a 10 Gbit/s link speed. That figure is
meaningless inside this container; the measured path carries 197 Gbit/s.

### Accept threads and connection count

Each run sent 64 GiB as 64 objects of 1 GiB with 16 MiB parts, over a fixed
pool of persistent HTTP/1.1 connections. Client-measured GiB/s:

| Connections | 1 shard | 2 | 4 | 8 | 16 | 32 | 96 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 5.84 | 5.59 | 5.55 | 6.21 | 6.06 | 5.72 | 5.58 |
| 2 | 4.82 | 5.74 | 4.71 | 6.01 | 6.61 | 5.78 | 5.76 |
| 4 | 6.42 | 8.53 | 8.98 | 9.39 | 10.04 | 9.34 | 9.44 |
| 8 | 8.09 | 12.88 | 13.31 | 16.16 | 15.15 | 17.83 | 17.08 |
| 16 | 8.11 | 14.96 | 20.01 | 20.37 | 21.99 | 22.43 | 22.55 |
| 32 | 8.08 | 15.24 | **22.44** | **22.59** | 22.44 | **22.63** | 22.62 |
| 64 | 7.88 | 14.85 | 22.01 | 22.31 | 22.29 | 22.29 | 22.38 |
| 128 | 7.49 | 14.28 | 21.07 | 21.63 | 21.69 | 21.66 | 21.86 |
| 256 | 7.14 | 13.31 | 20.51 | 19.73 | 20.16 | 20.11 | 20.23 |

Two accept threads roughly double the single-threaded result. Four reach the
wire, and more make no further difference, so on this network one thread per
core is well past what is needed. A one-thread server is the only configuration
that cannot get there. This is what set the default at four.

The shape across connections is the point of the change. Throughput rises
steeply to 16 or 32 connections and is flat after that, because the kernel keeps
each connection on the thread that first accepted it and one thread cannot
exceed one stream's rate. That matches a real cluster, where a connection is
served start to finish by one protocol server. The old single-threaded
measurements said the opposite, that two or three connections were best and
larger pools always hurt, which would have pushed a client toward exactly the
wrong connection pool for real storage.

The falloff past 128 connections is at least partly the client: the server's own
receive-interval rate stayed near 21.7 GiB/s while the client reported 20.2, and
`shard_object_bytes` showed the load evenly spread with no shard above 4% of the
total. Treat large-pool numbers as a client limit until measured otherwise.

### Response timing model

Holding responses back makes the sink behave like storage that acknowledges a
part only once the data is safe. 32 accept threads, 32 GiB per run, 16 MiB
parts:

| Per-connection cap | Added delay | 4 conns | 16 | 64 | 256 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| none | none | 9.34 | 22.43 | 22.29 | 20.11 |
| 5 GB/s | none | 9.67 | 22.06 | 21.84 | 18.97 |
| 5 GB/s | 20 ms | 2.28 | 8.76 | 20.75 | 18.83 |
| 1 GB/s | none | 3.49 | 13.88 | 21.82 | 18.93 |

A 20 ms acknowledge delay costs a four-connection client three quarters of its
throughput and still costs a sixteen-connection client more than half, while a
sixty-four-connection client barely notices. That gap is invisible against a
sink that answers instantly, and it is the main thing this model is for: it
shows how many uploads a client must keep in flight before acknowledge latency
stops mattering.

The 1 GB/s cap is accurate. Four connections gave 3.49 GiB/s, or 0.94 GB/s per
connection. The 5 GB/s cap does not bind at four connections because the
client's own request round trips already hold it below that rate.

### Method note: check the shard count

An earlier sweep produced results that were quietly wrong. Killing the server
between configurations left the old process alive briefly, and because every
accept thread binds with `SO_REUSEPORT`, a new server on the same port shared
that port with the old one and the client's connections were split between
them. Nothing failed and no error appeared; only the server-side counters
disagreed with the client.

Give every configuration its own port, and assert that the length of
`shard_object_bytes` equals the requested shard count before trusting a run.
The numbers above were taken that way, and the server's byte count and receive
rate agreed with the client's to within 1%, with no body read errors.

### Not retained

Reducing per-request allocations was not attempted. At 16 MiB parts and
22.6 GiB/s the server handles about 1,450 requests per second, so the request
id, path, and ETag formatting are far too small to measure. Discarding bodies
without copying them to userspace, with `splice` or io_uring, was also not
attempted: the server already runs at 99% of the raw TCP rate, so there is
nothing left on this path to recover.

## 2026-08-16: optimized receive path

The receive path was tuned against the same Apple M4 Pro host and multipart
shape recorded below. The changes use a current-thread local task scheduler,
raise Hyper's adaptive HTTP/1 buffer ceiling to 4 MiB, request a 128 KiB kernel
receive buffer for macOS loopback listeners, and avoid reading the monotonic
clock for every body frame. Other platforms and non-loopback listeners retain
the operating system's receive buffer default unless explicitly configured.

A same-time interleaved comparison used the original `1a437a8` binary and the
optimized worktree. Each run sent 8 GiB as 16 objects with 50 MiB parts over two
persistent connections:

| Binary | Runs | Median GiB/s | Observed GiB/s |
| --- | ---: | ---: | ---: |
| Original | 4 | 1.890 | 1.853–1.941 |
| Optimized | 4 | 2.024 | 2.002–2.063 |

The optimized median is **7.1% higher**, and every optimized run exceeded every
original run. On the exact 16 GiB workload, optimized runs typically sustained
approximately 2.0 GiB/s. The observed range varied with host load; repeated
runs ranged from 1.93 to 2.10 GiB/s, and a continuous 64 GiB run sustained
2.012 GiB/s. All measured bodies were counted exactly and completed without
read errors.

The individual tuning experiments used rotating/interleaved order to limit
drift. Removing per-frame clock reads improved the median by about 1.6%; the
larger HTTP buffer improved it by about 1.8%; and the loopback receive-buffer
tuning improved exact-workload runs by about 4%. These changes interact, so
their individual percentages should not be added. Fat LTO, panic-abort builds,
native CPU code generation, and larger kernel receive buffers did not produce a
repeatable improvement and were not retained.

## 2026-08-14: Apple M4 Pro localhost ceiling

On this host, the release binary sustained approximately **1.8–1.9 GiB/s**
(15.5–16.3 Gbit/s) over TCP loopback. The highest observed full-workload run
was **1.967 GiB/s** (16.89 Gbit/s). A pool of two connections gave the most
consistent results; three connections produced the highest individual result
but was more variable. Larger pools did not improve aggregate throughput.

### Host and build

- MacBook Pro `Mac16,8`
- Apple M4 Pro, 12 cores (8 performance and 4 efficiency cores)
- 48 GB unified memory
- macOS 26.6.1, build `25G76`
- Rust 1.97.0 (`2d8144b78`, 2026-07-07)
- Repository commit `3b736b60ba0516a7b89035dbd3893cd4b8222f51`
- Built with `cargo build --release --locked`

### Full workload

The client uploaded 16 objects of 1 GiB each using 50 MiB parts. That produces
21 parts per object (20 at 50 MiB and one at 24 MiB), 336 `UploadPart` requests,
and 16 GiB of object data per run. Part jobs were assigned round-robin across
the 16 objects and sent over a fixed-size pool of persistent HTTP/1.1
connections.

| Connections | Runs | Median GiB/s | Observed GiB/s | Median wall time |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 1.816 | 1.816 | 8.813 s |
| 2 | 4 | 1.883 | 1.865–1.898 | 8.499 s |
| 3 | 7 | 1.843 | 1.811–1.967 | 8.682 s |
| 4 | 1 | 1.811 | 1.811 | 8.834 s |

The server's byte count and receive-interval rate agreed with the client
measurement to within 0.1%, and the measured requests completed without body
read errors.

### Pool-size sweep

A shorter 4 GiB run used the same 16-object, 50 MiB-part shape to explore a
wider range of pool sizes:

| Connections | GiB/s |
| ---: | ---: |
| 1 | 1.868 |
| 2 | 1.905 |
| 4 | 1.850 |
| 8 | 1.805 |
| 12 | 1.779 |
| 16 | 1.741 |
| 24 | 1.709 |
| 32 | 1.677 |
| 48 | 1.578 |
| 64 | 1.470 |

For this localhost workload, use two or three connections when maximizing
aggregate throughput. Do not infer that one connection is needed per object.
Higher-latency networks and clients doing more work may require a larger pool.

### Method

The benchmark client is [`examples/ceiling_client.rs`](examples/ceiling_client.rs),
a native Rust TCP program with one worker per connection. Each worker allocates
and touches a 50 MiB payload buffer before timing begins, reuses its connection,
writes a `Content-Length` request body, and waits for the complete `200 OK`
response before taking another part. Timing starts after all buffers and
connections are ready and ends after every part response arrives. Run the
recorded workload against a release server on port 9000 with:

```console
cargo run --release --example ceiling_client -- 127.0.0.1:9000 2 16 1024 50
```

The requests were unsigned, unencrypted, and did not use `aws-chunked`
encoding. The measured phase contained only `UploadPart` requests; multipart
creation and completion requests would add small fixed latency but essentially
no payload bytes. A stack sample during an active longer run was dominated by
socket receive and runtime wait paths. Statistics locking occurs at request
boundaries and did not appear to limit this part size and request rate.

### Interpretation

This is an upper-bound measurement for a memory-resident client and server on
the same machine. A real S3 SDK may be slower because of payload hashing,
signing, framing, buffer management, or data production. A remote run will
usually be limited by the network first; this loopback rate is already above
the payload capacity of a 10 Gbit/s link. The workload uses binary GiB and MiB,
not decimal GB and MB.
