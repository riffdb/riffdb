//! RiffDB application-driver host process.

#![forbid(unsafe_code)]

use std::path::Path;

use riffdb_driver_host::{
    DriverRuntime, SocketRejection, SocketRejectionObserver, SocketRejectionReason,
};

/// The binary's own reviewed output for refused local peers: a closed reason
/// and the verified peer uid, never a path or peer-supplied text.
struct PrintRejections;

impl SocketRejectionObserver for PrintRejections {
    fn observe(&self, rejection: SocketRejection) {
        if rejection.dropped_before != 0 {
            eprintln!(
                "riffdb-driverd: {} earlier local socket rejection(s) were not reported (queue full)",
                rejection.dropped_before
            );
        }
        let peer = rejection
            .peer_uid
            .map_or_else(|| "unknown".to_owned(), |uid| uid.to_string());
        match rejection.reason {
            SocketRejectionReason::PeerNotAllowed => eprintln!(
                "riffdb-driverd: rejected local socket connection: peer uid {peer} is neither the socket owner nor in allowed_peer_uids"
            ),
            SocketRejectionReason::PeerCredentialsUnavailable => eprintln!(
                "riffdb-driverd: rejected local socket connection: could not verify peer credentials"
            ),
            SocketRejectionReason::HandshakeRefused => {
                eprintln!("riffdb-driverd: rejected local socket handshake from peer uid {peer}")
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let mut arguments = std::env::args_os();
    let _program = arguments.next();
    let Some(config) = arguments.next() else {
        eprintln!(
            "riffdb-driverd: expected one protected configuration path (Usage: riffdb-driverd [--version] [--help] <CONFIG_PATH>)"
        );
        std::process::exit(2);
    };
    if arguments.next().is_some() {
        eprintln!(
            "riffdb-driverd: expected one protected configuration path (Usage: riffdb-driverd [--version] [--help] <CONFIG_PATH>)"
        );
        std::process::exit(2);
    }
    if config == "--version" || config == "-V" {
        println!("riffdb-driverd {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    if config == "--help" || config == "-h" {
        println!("Usage: riffdb-driverd [--version] [--help] <CONFIG_PATH>");
        return;
    }
    if config.as_encoded_bytes().starts_with(b"-") {
        eprintln!(
            "riffdb-driverd: unknown option '{}' (expected --version, --help, or one protected configuration path)",
            config.to_string_lossy()
        );
        std::process::exit(2);
    }
    let config_path = Path::new(&config);
    let runtime = match DriverRuntime::from_config_file(config_path).await {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!(
                "riffdb-driverd: {}",
                DriverRuntime::describe_config_error(config_path, error)
            );
            std::process::exit(1);
        }
    };
    if let Err(error) = runtime
        .serve_until_observed(std::sync::Arc::new(PrintRejections), shutdown_signal())
        .await
    {
        eprintln!("riffdb-driverd: {error}");
        std::process::exit(1);
    }
}

async fn shutdown_signal() {
    let interrupt = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let Ok(mut terminate) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        else {
            let _ = interrupt.await;
            return;
        };
        tokio::select! { _=interrupt=>{}, _=terminate.recv()=>{} }
    }
    #[cfg(not(unix))]
    {
        let _ = interrupt.await;
    }
}
