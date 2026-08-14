# Benchmarks

These results characterize particular machines and workloads. They are not a
portable performance guarantee. Add new dated sections rather than replacing
old results so changes in the program, toolchain, and host remain visible.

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

The one-off benchmark client was a native Rust TCP program with one worker per
connection. Each worker allocated and touched a 50 MiB payload buffer before
timing began, reused its connection, wrote a `Content-Length` request body, and
waited for the complete `200 OK` response before taking another part. Timing
started after all buffers and connections were ready and ended after every part
response arrived.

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
