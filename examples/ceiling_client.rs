#![forbid(unsafe_code)]

//! Minimal HTTP/1.1 load generator for measuring the localhost receive ceiling.
//!
//! This intentionally avoids an S3 SDK so SDK signing, hashing, and scheduling
//! do not obscure the server's receive-path limit.

use std::env;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

fn main() {
    let mut arguments = env::args().skip(1);
    let address = arguments.next().expect("address argument");
    let pool: usize = parse_argument(arguments.next(), "pool size", "2");
    let objects: usize = parse_argument(arguments.next(), "object count", "16");
    let object_mib: usize = parse_argument(arguments.next(), "object MiB", "1024");
    let part_mib: usize = parse_argument(arguments.next(), "part MiB", "50");

    assert!(pool > 0, "pool size must be nonzero");
    assert!(objects > 0, "object count must be nonzero");
    assert!(object_mib > 0, "object size must be nonzero");
    assert!(part_mib > 0, "part size must be nonzero");

    let mib = 1024usize * 1024;
    let object_bytes = object_mib.checked_mul(mib).expect("object size overflow");
    let part_bytes = part_mib.checked_mul(mib).expect("part size overflow");
    let parts_per_object = object_bytes.div_ceil(part_bytes);
    let jobs = objects
        .checked_mul(parts_per_object)
        .expect("request count overflow");
    let total_bytes = objects
        .checked_mul(object_bytes)
        .expect("total size overflow");

    let next_job = Arc::new(AtomicUsize::new(0));
    let ready = Arc::new(Barrier::new(pool + 1));
    let go = Arc::new(Barrier::new(pool + 1));
    let mut workers = Vec::with_capacity(pool);

    for worker_id in 0..pool {
        let address = address.clone();
        let next_job = Arc::clone(&next_job);
        let ready = Arc::clone(&ready);
        let go = Arc::clone(&go);
        workers.push(thread::spawn(move || {
            let mut stream = TcpStream::connect(&address).expect("connect to server");
            stream.set_nodelay(true).expect("set TCP_NODELAY");
            let payload = vec![(worker_id % 251) as u8; part_bytes];
            let mut response = Vec::with_capacity(512);
            ready.wait();
            go.wait();

            loop {
                let job = next_job.fetch_add(1, Ordering::Relaxed);
                if job >= jobs {
                    break;
                }

                // Send one part for every object before advancing the part number.
                let part_index = job / objects;
                let object_index = job % objects;
                let offset = part_index * part_bytes;
                let length = (object_bytes - offset).min(part_bytes);
                let header = format!(
                    "PUT /bench/object-{object_index}?partNumber={}&uploadId=ceiling HTTP/1.1\r\n\
                     Host: {address}\r\n\
                     Content-Length: {length}\r\n\
                     Connection: keep-alive\r\n\r\n",
                    part_index + 1,
                );
                stream.write_all(header.as_bytes()).expect("write headers");
                stream
                    .write_all(&payload[..length])
                    .expect("write request body");
                read_empty_success(&mut stream, &mut response);
            }
        }));
    }

    ready.wait();
    let started = Instant::now();
    go.wait();
    for worker in workers {
        worker.join().expect("worker thread");
    }
    let elapsed = started.elapsed().as_secs_f64();
    let gib = total_bytes as f64 / 1024.0_f64.powi(3);
    println!(
        "address={address} pool={pool} objects={objects} parts={jobs} bytes={total_bytes} \
         seconds={elapsed:.6} GiB/s={:.6} Gbit/s={:.3}",
        gib / elapsed,
        total_bytes as f64 * 8.0 / elapsed / 1e9,
    );
}

fn parse_argument(value: Option<String>, name: &str, default: &str) -> usize {
    value
        .unwrap_or_else(|| default.to_owned())
        .parse()
        .unwrap_or_else(|_| panic!("invalid {name}"))
}

fn read_empty_success(stream: &mut TcpStream, response: &mut Vec<u8>) {
    response.clear();
    let mut chunk = [0u8; 1024];
    loop {
        let count = stream.read(&mut chunk).expect("read response");
        assert!(count > 0, "server closed before response");
        response.extend_from_slice(&chunk[..count]);
        if response.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
        assert!(response.len() < 16 * 1024, "oversized response headers");
    }
    assert!(
        response.starts_with(b"HTTP/1.1 200"),
        "unexpected response: {}",
        String::from_utf8_lossy(response),
    );
}
