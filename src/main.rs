#![forbid(unsafe_code)]
// `tokio::select!` deliberately generates `pub(crate)` helpers in a private scope.
#![allow(clippy::redundant_pub_crate)]

use std::error::Error;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use hyper::Request;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use s3_blackhole::Blackhole;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::{JoinError, JoinSet};

#[derive(Debug, Parser)]
#[command(
    version,
    about = "Receive S3 writes, count their bytes, and discard their contents"
)]
struct Args {
    /// Address on which to accept HTTP connections.
    #[arg(long, default_value = "127.0.0.1:9000")]
    listen: SocketAddr,

    /// Kernel listen backlog. AWS CRT clients may open large connection pools.
    #[arg(long, default_value_t = 1024)]
    backlog: u32,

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

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let backlog = i32::try_from(args.backlog)
        .ok()
        .filter(|value| *value > 0)
        .ok_or("--backlog must be between 1 and 2147483647")?;
    let listener = bind(args.listen, backlog)?;
    let listen_address = listener.local_addr()?;
    let blackhole = Blackhole::new();

    if !args.quiet {
        eprintln!("s3-blackhole listening on http://{listen_address}");
        eprintln!("all uploaded object data will be discarded");
        eprintln!("statistics: http://{listen_address}/_s3_blackhole/stats");
    }

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let (shutdown_sender, _) = watch::channel(false);
    let mut connections = JoinSet::new();

    let shutdown_result = loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        if !args.quiet {
                            eprintln!("accept error: {error}; retrying");
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let connection = ActiveConnection::new(blackhole.clone());
                if let Err(error) = stream.set_nodelay(true) {
                    if !args.quiet {
                        eprintln!("connection setup error: {error}");
                    }
                    continue;
                }

                let handler_state = blackhole.clone();
                let shutdown = shutdown_sender.subscribe();
                connections.spawn(async move {
                    let _connection = connection;
                    serve_connection(stream, handler_state, shutdown).await
                });
            }
            completed = connections.join_next(), if !connections.is_empty() => {
                if let Some(completed) = completed {
                    report_connection_result(completed, args.quiet);
                }
            }
            signal = &mut shutdown => {
                break signal;
            }
        }
    };

    drop(listener);
    let _ = shutdown_sender.send(true);
    let graceful_shutdown = async {
        while let Some(completed) = connections.join_next().await {
            report_connection_result(completed, args.quiet);
        }
    };
    if tokio::time::timeout(
        Duration::from_secs(args.shutdown_timeout),
        graceful_shutdown,
    )
    .await
    .is_err()
    {
        if !args.quiet {
            eprintln!(
                "graceful shutdown timed out after {}s; closing remaining connections",
                args.shutdown_timeout
            );
        }
        connections.abort_all();
        while let Some(completed) = connections.join_next().await {
            report_connection_result(completed, args.quiet);
        }
    }

    shutdown_result?;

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

struct ActiveConnection(Blackhole);

impl ActiveConnection {
    fn new(blackhole: Blackhole) -> Self {
        blackhole.connection_opened();
        Self(blackhole)
    }
}

impl Drop for ActiveConnection {
    fn drop(&mut self) {
        self.0.connection_closed();
    }
}

async fn serve_connection<I>(
    stream: I,
    blackhole: Blackhole,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), hyper::Error>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let io = TokioIo::new(stream);
    let service = service_fn(move |request: Request<Incoming>| {
        let blackhole = blackhole.clone();
        async move { blackhole.handle(request).await }
    });
    let connection = http1::Builder::new()
        .keep_alive(true)
        .serve_connection(io, service);
    tokio::pin!(connection);

    tokio::select! {
        result = &mut connection => result,
        _ = shutdown.changed() => {
            connection.as_mut().graceful_shutdown();
            connection.await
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

fn bind(address: SocketAddr, backlog: i32) -> io::Result<TcpListener> {
    let socket = Socket::new(
        Domain::for_address(address),
        Type::STREAM,
        Some(Protocol::TCP),
    )?;
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&address.into())?;
    socket.listen(backlog)?;
    TcpListener::from_std(socket.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn active_connection_tracks_its_lifetime() {
        let blackhole = Blackhole::new();

        {
            let _connection = ActiveConnection::new(blackhole.clone());
            let snapshot = blackhole.snapshot();
            assert_eq!(snapshot.connections_accepted, 1);
            assert_eq!(snapshot.connections_active, 1);
        }

        let snapshot = blackhole.snapshot();
        assert_eq!(snapshot.connections_accepted, 1);
        assert_eq!(snapshot.connections_active, 0);
    }

    #[tokio::test]
    async fn graceful_shutdown_finishes_an_active_request() {
        let (mut client, server) = tokio::io::duplex(4096);
        let blackhole = Blackhole::new();
        let (shutdown_sender, shutdown) = watch::channel(false);
        let connection = tokio::spawn(serve_connection(server, blackhole.clone(), shutdown));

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

        connection.await.unwrap().unwrap();
        assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
        let snapshot = blackhole.snapshot();
        assert_eq!(snapshot.requests, 1);
        assert_eq!(snapshot.object_bytes, 7);
    }
}
