#![forbid(unsafe_code)]
// `tokio::select!` deliberately generates `pub(crate)` helpers in a private scope.
#![allow(clippy::redundant_pub_crate)]

use std::error::Error;
use std::io;
use std::net::SocketAddr;
use std::thread;
use std::time::Duration;

use clap::Parser;
use hyper::Request;
use hyper::body::Incoming;
use hyper::header::{CONNECTION, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use s3_blackhole::{Blackhole, Connection, ResponseTiming, Settings};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::{JoinError, JoinSet, LocalSet};

const DEFAULT_HTTP_BUFFER_SIZE: usize = 4 * 1024 * 1024;
const MINIMUM_HTTP_BUFFER_SIZE: usize = 8192;
const LOOPBACK_RECEIVE_BUFFER_SIZE: usize = 128 * 1024;

/// Accept threads used when --shards is not given.
///
/// Four threads already reach the wire on a 200 Gbit/s link, so a larger
/// default buys nothing there and costs a client sharing the machine the cores
/// it needs to send.
const DEFAULT_SHARDS: usize = 4;

#[derive(Debug, Parser)]
#[command(
    version,
    about = "Receive S3 writes, count their bytes, and discard their contents"
)]
struct Args {
    /// Address on which to accept HTTP connections. Repeat for several
    /// addresses, which stands in for a pool of storage endpoints.
    #[arg(long, default_values_t = [SocketAddr::from(([127, 0, 0, 1], 9000))])]
    listen: Vec<SocketAddr>,

    /// Accept threads, each with its own listening socket and counters.
    ///
    /// The kernel sends each connection to one thread and keeps it there, so a
    /// single connection is served by one core for its whole life. Defaults to
    /// DEFAULT_SHARDS, or the core count when that is smaller. Raise it only
    /// after measuring a faster network.
    #[arg(long)]
    shards: Option<usize>,

    /// Kernel listen backlog. AWS CRT clients may open large connection pools.
    #[arg(long, default_value_t = 1024)]
    backlog: u32,

    /// Maximum adaptive HTTP/1 connection buffer in bytes.
    #[arg(long, default_value_t = DEFAULT_HTTP_BUFFER_SIZE)]
    http_buffer_size: usize,

    /// Kernel receive buffer in bytes; zero retains the OS default.
    ///
    /// Defaults to 128 KiB for macOS loopback listeners and the OS default
    /// otherwise. On Linux, setting this turns off receive-window autotuning,
    /// so leaving it alone is usually faster.
    #[arg(long)]
    socket_receive_buffer_size: Option<usize>,

    /// Milliseconds to hold every S3 response back.
    ///
    /// A real object store answers a part only once the data is safe. Adding
    /// that latency here shows whether a client keeps enough uploads in
    /// flight to cover it.
    #[arg(long, default_value_t = 0.0)]
    response_delay_ms: f64,

    /// Bytes per second each connection is allowed to be answered at.
    ///
    /// One connection to a real cluster is served by one protocol server, so
    /// its throughput is capped well below the whole cluster's.
    #[arg(long)]
    connection_bytes_per_second: Option<u64>,

    /// Connections served at once before further ones are told to slow down.
    #[arg(long)]
    max_connections: Option<u64>,

    /// Requests to serve on one connection before closing it.
    #[arg(long)]
    max_requests_per_connection: Option<u64>,

    /// Seconds an idle connection may stay open waiting for a request.
    #[arg(long)]
    idle_timeout: Option<u64>,

    /// Suppress non-JSON diagnostic messages.
    #[arg(long)]
    quiet: bool,

    /// Print the final statistics snapshot as JSON after shutdown.
    #[arg(long)]
    json: bool,

    /// Seconds to wait for active requests after a shutdown signal.
    #[arg(long, default_value_t = 30)]
    shutdown_timeout: u64,
}

#[derive(Clone, Copy)]
struct ConnectionLimits {
    http_buffer_size: usize,
    max_requests_per_connection: Option<u64>,
    idle_timeout: Option<Duration>,
    shutdown_timeout: Duration,
    quiet: bool,
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let backlog = i32::try_from(args.backlog)
        .ok()
        .filter(|value| *value > 0)
        .ok_or("--backlog must be between 1 and 2147483647")?;
    if args.http_buffer_size < MINIMUM_HTTP_BUFFER_SIZE {
        return Err("--http-buffer-size must be at least 8192".into());
    }
    if !args.response_delay_ms.is_finite() || args.response_delay_ms < 0.0 {
        return Err("--response-delay-ms must be zero or more".into());
    }
    if args.listen.is_empty() {
        return Err("--listen requires at least one address".into());
    }

    let shards = match args.shards {
        Some(0) => return Err("--shards must be at least 1".into()),
        Some(shards) => shards,
        None => thread::available_parallelism()
            .map_or(1, Into::into)
            .min(DEFAULT_SHARDS),
    };
    let blackhole = Blackhole::with_settings(Settings {
        shards,
        timing: ResponseTiming {
            fixed_delay: Duration::from_secs_f64(args.response_delay_ms / 1000.0),
            connection_bytes_per_second: args.connection_bytes_per_second,
        },
        max_connections: args.max_connections,
    });

    // Bind every socket up front so an address in use fails startup rather
    // than one accept thread.
    let mut shard_sockets = Vec::with_capacity(shards);
    for _ in 0..shards {
        let mut sockets = Vec::with_capacity(args.listen.len());
        for address in &args.listen {
            let receive_buffer =
                effective_receive_buffer_size(*address, args.socket_receive_buffer_size);
            sockets.push(bind(*address, backlog, receive_buffer)?);
        }
        shard_sockets.push(sockets);
    }

    if !args.quiet {
        for address in &args.listen {
            eprintln!("s3-blackhole listening on http://{address}");
        }
        eprintln!("{shards} accept threads; all uploaded object data will be discarded");
        eprintln!("statistics: http://{}/_s3_blackhole/stats", args.listen[0]);
    }

    let limits = ConnectionLimits {
        http_buffer_size: args.http_buffer_size,
        max_requests_per_connection: args.max_requests_per_connection,
        idle_timeout: args.idle_timeout.map(Duration::from_secs),
        shutdown_timeout: Duration::from_secs(args.shutdown_timeout),
        quiet: args.quiet,
    };
    let (shutdown_sender, _) = watch::channel(false);
    let mut threads = Vec::with_capacity(shards);
    for (index, sockets) in shard_sockets.into_iter().enumerate() {
        let blackhole = blackhole.shard(index);
        let shutdown = shutdown_sender.subscribe();
        threads.push(
            thread::Builder::new()
                .name(format!("blackhole-{index}"))
                .spawn(move || run_shard(sockets, blackhole, shutdown, limits))?,
        );
    }

    let signal = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(shutdown_signal());
    let _ = shutdown_sender.send(true);
    for thread in threads {
        match thread.join() {
            Ok(Ok(())) => {}
            Ok(Err(error)) if !args.quiet => eprintln!("accept thread error: {error}"),
            Ok(Err(_)) => {}
            Err(_) if !args.quiet => eprintln!("accept thread panicked"),
            Err(_) => {}
        }
    }
    signal?;

    let snapshot = blackhole.snapshot();
    if args.json {
        println!("{}", serde_json::to_string_pretty(&snapshot)?);
    } else if !args.quiet {
        eprintln!(
            "received {} object bytes in {:.3}s ({:.3} GiB/s), {} requests",
            snapshot.object_bytes,
            snapshot.object_receive_seconds,
            snapshot.object_gib_per_second,
            snapshot.requests,
        );
    }

    Ok(())
}

fn run_shard(
    sockets: Vec<std::net::TcpListener>,
    blackhole: Blackhole,
    shutdown: watch::Receiver<bool>,
    limits: ConnectionLimits,
) -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let local = LocalSet::new();
    runtime.block_on(local.run_until(async move {
        let mut listeners = JoinSet::new();
        for socket in sockets {
            let listener = TcpListener::from_std(socket)?;
            let blackhole = blackhole.clone();
            let shutdown = shutdown.clone();
            listeners.spawn_local(accept_loop(listener, blackhole, shutdown, limits));
        }
        while let Some(finished) = listeners.join_next().await {
            if let Ok(Err(error)) = finished {
                return Err(error);
            }
        }
        Ok(())
    }))
}

async fn accept_loop(
    listener: TcpListener,
    blackhole: Blackhole,
    mut shutdown: watch::Receiver<bool>,
    limits: ConnectionLimits,
) -> io::Result<()> {
    let mut connections = JoinSet::new();

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        if !limits.quiet {
                            eprintln!("accept error: {error}; retrying");
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                if let Err(error) = stream.set_nodelay(true) {
                    if !limits.quiet {
                        eprintln!("connection setup error: {error}");
                    }
                    continue;
                }

                let connection = blackhole.accept_connection(limits.max_requests_per_connection);
                let shutdown = shutdown.clone();
                connections.spawn_local(async move {
                    serve_connection(stream, connection, shutdown, limits).await
                });
            }
            completed = connections.join_next(), if !connections.is_empty() => {
                if let Some(completed) = completed {
                    report_connection_result(completed, limits.quiet);
                }
            }
            _ = shutdown.changed() => break,
        }
    }

    drop(listener);
    let drain = async {
        while let Some(completed) = connections.join_next().await {
            report_connection_result(completed, limits.quiet);
        }
    };
    if tokio::time::timeout(limits.shutdown_timeout, drain)
        .await
        .is_err()
    {
        connections.abort_all();
        while let Some(completed) = connections.join_next().await {
            report_connection_result(completed, limits.quiet);
        }
    }
    Ok(())
}

async fn serve_connection<I>(
    stream: I,
    connection: Connection,
    mut shutdown: watch::Receiver<bool>,
    limits: ConnectionLimits,
) -> Result<(), hyper::Error>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let io = TokioIo::new(stream);
    let connection = std::rc::Rc::new(connection);
    let service = service_fn(move |request: Request<Incoming>| {
        let connection = std::rc::Rc::clone(&connection);
        async move {
            let mut response = connection.handle(request).await?;
            if connection.is_exhausted() {
                response
                    .headers_mut()
                    .insert(CONNECTION, HeaderValue::from_static("close"));
            }
            Ok::<_, std::convert::Infallible>(response)
        }
    });
    let mut builder = http1::Builder::new();
    builder
        .keep_alive(true)
        .max_buf_size(limits.http_buffer_size);
    if let Some(idle_timeout) = limits.idle_timeout {
        builder.header_read_timeout(idle_timeout);
    }
    let served = builder.serve_connection(io, service);
    tokio::pin!(served);

    tokio::select! {
        result = &mut served => result,
        _ = shutdown.changed() => {
            served.as_mut().graceful_shutdown();
            served.await
        }
    }
}

fn report_connection_result(result: Result<Result<(), hyper::Error>, JoinError>, quiet: bool) {
    if quiet {
        return;
    }

    match result {
        Ok(Ok(())) => {}
        Ok(Err(error)) => eprintln!("connection error: {error}"),
        Err(error) if error.is_cancelled() => {}
        Err(error) => eprintln!("connection task failed: {error}"),
    }
}

fn effective_receive_buffer_size(
    listen_address: SocketAddr,
    configured_size: Option<usize>,
) -> Option<usize> {
    match configured_size {
        Some(0) => None,
        Some(size) => Some(size),
        None if cfg!(target_os = "macos") && listen_address.ip().is_loopback() => {
            Some(LOOPBACK_RECEIVE_BUFFER_SIZE)
        }
        None => None,
    }
}

#[cfg(unix)]
async fn shutdown_signal() -> io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() -> io::Result<()> {
    tokio::signal::ctrl_c().await
}

fn bind(
    address: SocketAddr,
    backlog: i32,
    socket_receive_buffer_size: Option<usize>,
) -> io::Result<std::net::TcpListener> {
    let socket = Socket::new(
        Domain::for_address(address),
        Type::STREAM,
        Some(Protocol::TCP),
    )?;
    socket.set_reuse_address(true)?;
    // Every accept thread binds the same address; the kernel then keeps each
    // connection on the thread it first landed on.
    socket.set_reuse_port(true)?;
    if let Some(size) = socket_receive_buffer_size {
        socket.set_recv_buffer_size(size)?;
    }
    socket.set_nonblocking(true)?;
    socket.bind(&address.into())?;
    socket.listen(backlog)?;
    Ok(socket.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn test_limits() -> ConnectionLimits {
        ConnectionLimits {
            http_buffer_size: DEFAULT_HTTP_BUFFER_SIZE,
            max_requests_per_connection: None,
            idle_timeout: None,
            shutdown_timeout: Duration::from_secs(30),
            quiet: true,
        }
    }

    #[test]
    fn command_line_defaults_select_throughput_tuning() {
        let args = Args::try_parse_from(["s3-blackhole"]).unwrap();

        assert_eq!(args.http_buffer_size, DEFAULT_HTTP_BUFFER_SIZE);
        assert_eq!(args.socket_receive_buffer_size, None);
        assert_eq!(args.listen.len(), 1);
        assert_eq!(args.shards, None);
        assert_eq!(args.max_connections, None);
        assert_eq!(
            effective_receive_buffer_size(args.listen[0], args.socket_receive_buffer_size),
            cfg!(target_os = "macos").then_some(LOOPBACK_RECEIVE_BUFFER_SIZE),
        );
    }

    #[test]
    fn several_listen_addresses_stand_in_for_an_endpoint_pool() {
        let args = Args::try_parse_from([
            "s3-blackhole",
            "--listen",
            "127.0.0.1:9000",
            "--listen",
            "127.0.0.1:9001",
        ])
        .unwrap();

        assert_eq!(
            args.listen,
            [
                SocketAddr::from(([127, 0, 0, 1], 9000)),
                SocketAddr::from(([127, 0, 0, 1], 9001)),
            ],
        );
    }

    #[test]
    fn receive_buffer_defaults_are_listener_aware() {
        let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9000);
        let remote = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 9000);

        assert_eq!(
            effective_receive_buffer_size(loopback, None),
            cfg!(target_os = "macos").then_some(LOOPBACK_RECEIVE_BUFFER_SIZE),
        );
        assert_eq!(effective_receive_buffer_size(remote, None), None);
        assert_eq!(effective_receive_buffer_size(loopback, Some(0)), None);
        assert_eq!(
            effective_receive_buffer_size(remote, Some(256 * 1024)),
            Some(256 * 1024),
        );
    }

    #[test]
    fn every_accept_thread_can_bind_the_same_address() {
        let address = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let first = bind(address, 128, None).unwrap();
        let bound = first.local_addr().unwrap();

        let second = bind(bound, 128, None).unwrap();
        assert_eq!(second.local_addr().unwrap(), bound);
    }

    #[tokio::test]
    async fn graceful_shutdown_finishes_an_active_request() {
        let (mut client, server) = tokio::io::duplex(4096);
        let blackhole = Blackhole::new();
        let (shutdown_sender, shutdown) = watch::channel(false);
        let tasks = tokio::task::LocalSet::new();
        let connection = blackhole.accept_connection(None);
        let task = tasks.spawn_local(serve_connection(
            server,
            connection,
            shutdown,
            test_limits(),
        ));

        tasks
            .run_until(async {
                client
                    .write_all(
                        b"PUT /bench/object HTTP/1.1\r\nHost: localhost\r\nContent-Length: 7\r\n\r\npay",
                    )
                    .await
                    .unwrap();
                tokio::time::timeout(Duration::from_secs(1), async {
                    while blackhole.snapshot().requests == 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();

                shutdown_sender.send(true).unwrap();
                client.write_all(b"load").await.unwrap();
                let mut response = Vec::new();
                tokio::time::timeout(Duration::from_secs(1), client.read_to_end(&mut response))
                    .await
                    .unwrap()
                    .unwrap();

                task.await.unwrap().unwrap();
                assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
            })
            .await;

        let snapshot = blackhole.snapshot();
        assert_eq!(snapshot.requests, 1);
        assert_eq!(snapshot.object_bytes, 7);
    }

    #[tokio::test]
    async fn an_exhausted_connection_is_closed() {
        let (mut client, server) = tokio::io::duplex(4096);
        let blackhole = Blackhole::new();
        let (_shutdown_sender, shutdown) = watch::channel(false);
        let mut limits = test_limits();
        limits.max_requests_per_connection = Some(1);
        let tasks = tokio::task::LocalSet::new();
        let connection = blackhole.accept_connection(limits.max_requests_per_connection);
        let task = tasks.spawn_local(serve_connection(server, connection, shutdown, limits));

        tasks
            .run_until(async {
                client
                    .write_all(
                        b"PUT /bench/object HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\n\r\nabc",
                    )
                    .await
                    .unwrap();
                let mut response = Vec::new();
                tokio::time::timeout(Duration::from_secs(2), client.read_to_end(&mut response))
                    .await
                    .unwrap()
                    .unwrap();
                task.await.unwrap().unwrap();

                let text = String::from_utf8_lossy(&response).to_ascii_lowercase();
                assert!(text.contains("connection: close"), "{text}");
            })
            .await;
    }
}
