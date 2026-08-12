use std::error::Error;
use std::io;
use std::net::SocketAddr;

use clap::Parser;
use hyper::Request;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use s3_blackhole::Blackhole;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::TcpListener;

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

    /// Suppress startup and connection-error messages.
    #[arg(long)]
    quiet: bool,

    /// Print the final statistics snapshot as JSON when interrupted.
    #[arg(long)]
    json: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let backlog = i32::try_from(args.backlog)
        .ok()
        .filter(|value| *value > 0)
        .ok_or("--backlog must be between 1 and 2147483647")?;
    let listener = bind(args.listen, backlog)?;
    let blackhole = Blackhole::new();

    if !args.quiet {
        eprintln!("s3-blackhole listening on http://{}", args.listen);
        eprintln!("all uploaded object data will be discarded");
        eprintln!("statistics: http://{}/_s3_blackhole/stats", args.listen);
    }

    let shutdown = tokio::signal::ctrl_c();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                stream.set_nodelay(true)?;
                blackhole.connection_opened();

                let connection_state = blackhole.clone();
                let handler_state = blackhole.clone();
                let quiet = args.quiet;
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |request: Request<Incoming>| {
                        let request_state = handler_state.clone();
                        async move { request_state.handle(request).await }
                    });
                    let result = http1::Builder::new()
                        .keep_alive(true)
                        .serve_connection(io, service)
                        .await;
                    connection_state.connection_closed();
                    if !quiet {
                        if let Err(error) = result {
                            eprintln!("connection error: {error}");
                        }
                    }
                });
            }
            signal = &mut shutdown => {
                signal?;
                break;
            }
        }
    }

    let snapshot = blackhole.snapshot();
    if args.json {
        println!("{}", serde_json::to_string_pretty(&snapshot)?);
    } else if !args.quiet {
        eprintln!(
            "received {} object bytes in {:.3}s ({:.3} GiB/s), {} requests",
            snapshot.object_bytes,
            snapshot.uptime_seconds,
            snapshot.object_gib_per_second,
            snapshot.requests,
        );
    }

    Ok(())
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
