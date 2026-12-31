//! Pyre - Python Runtime Engine for QNTX
//!
//! A gRPC plugin that allows running Python code within QNTX.
//!
//! Usage:
//!     pyre --port 9000
//!     pyre --address localhost:9000

use pyre::proto::domain_plugin_service_server::DomainPluginServiceServer;
use pyre::proto::llm_service_server::LlmServiceServer;
use pyre::proto::python_service_server::PythonServiceServer;
use pyre::proto::rooms_service_server::RoomsServiceServer;
use pyre::PythonPluginService;
use std::net::SocketAddr;
use tokio::net::TcpListener;
use tokio::signal;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tracing::{debug, info, warn, Level};
use tracing_subscriber::prelude::*;

#[derive(clap::Parser, Debug)]
#[command(name = "pyre")]
#[command(about = "Python runtime engine for QNTX")]
#[command(version = pyre::version::version())]
struct Args {
    /// gRPC server port
    #[arg(short, long, default_value = "9000")]
    port: u16,

    /// gRPC server address (overrides port)
    #[arg(short, long)]
    address: Option<String>,

    /// Log level (debug, info, warn, error)
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Plugin name (reported in Metadata, used for handler prefixes).
    /// Defaults to name derived from binary: qntx-{name}-plugin -> {name}
    #[arg(long)]
    name: Option<String>,
}

/// Max port retries when the requested port is occupied (multi-session conflicts).
const MAX_PORT_RETRIES: u16 = 10;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Every thread the runtime starts hands its Sentry hub to telemetry, so the
    // client that arrives at Initialize reaches all of them.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .on_thread_start(pyre::telemetry::adopt_thread)
        .build()?
        .block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // Set up panic hook to log panics before they terminate the process
    std::panic::set_hook(Box::new(|panic_info| {
        eprintln!("PANIC: Plugin panicked during startup or execution");
        eprintln!(
            "  Location: {}",
            panic_info
                .location()
                .map(|l| l.to_string())
                .unwrap_or_else(|| "unknown".to_string())
        );
        eprintln!(
            "  Message: {}",
            panic_info
                .payload()
                .downcast_ref::<&str>()
                .unwrap_or(&"<no message>")
        );
    }));

    use clap::Parser;
    let args = Args::parse();

    // Set up logging
    let log_level = match args.log_level.as_str() {
        "debug" => Level::DEBUG,
        "warn" => Level::WARN,
        "error" => Level::ERROR,
        _ => Level::INFO,
    };

    // The Sentry layer is installed now and bound to a client at Initialize,
    // when the DSN arrives in the plugin's config. Before that it has nowhere
    // to send and drops what it is handed, so a plugin with no DSN pays
    // nothing.
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_target(false)
                .with_thread_ids(false)
                .with_file(false)
                .with_line_number(false)
                .with_filter(tracing_subscriber::filter::LevelFilter::from_level(log_level)),
        )
        .with(pyre::telemetry::layer())
        .init();

    debug!("Initializing Pyre v{}", pyre::version::version());

    // Bind with port retry to handle multi-session port conflicts.
    let listener = if let Some(address) = args.address {
        let addr: SocketAddr = address
            .parse()
            .map_err(|e| format!("Invalid address '{}': {}", address, e))?;
        TcpListener::bind(addr).await?
    } else {
        let mut port = args.port;
        let mut last_err = None;
        let mut bound = None;
        for _ in 0..MAX_PORT_RETRIES {
            // 「[Opus 5.5] The node that runs a plugin reaches it on this box; nothing else does.」
            let addr: SocketAddr = format!("127.0.0.1:{}", port).parse()?;
            match TcpListener::bind(addr).await {
                Ok(l) => {
                    bound = Some(l);
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
                    warn!("Port {} in use, trying {}", port, port + 1);
                    last_err = Some(e);
                    port += 1;
                }
                Err(e) => return Err(e.into()),
            }
        }
        bound.ok_or_else(|| {
            format!(
                "failed to bind after {} attempts (last port {}): {}",
                MAX_PORT_RETRIES,
                port,
                last_err.unwrap()
            )
        })?
    };

    let local_addr = listener.local_addr()?;

    // Announce actual port to the plugin manager via stdout protocol.
    println!("QNTX_PLUGIN_PORT={}", local_addr.port());

    // Derive plugin name from --name flag or binary name (qntx-{name}-plugin -> {name})
    let name = args.name.unwrap_or_else(|| {
        // A plugin that cannot read its own path names itself "python" and
        // registers under the wrong key, which looks like a missing plugin
        // rather than a failure to ask the OS a question.
        std::env::current_exe()
            .inspect_err(|e| eprintln!("WARNING: cannot read this binary's path, so the plugin name falls back to \"python\": {e}"))
            .ok()
            .and_then(|p| p.file_name().map(|f| f.to_string_lossy().into_owned()))
            .and_then(|bin| {
                bin.strip_prefix("qntx-")
                    .and_then(|s| s.strip_suffix("-plugin"))
                    .map(String::from)
            })
            .unwrap_or_else(|| "python".to_string())
    });

    // Create the Python plugin service
    let service = match PythonPluginService::new(&name) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("ERROR: Failed to create Python plugin service: {}", e);
            return Err(format!("Service creation failed: {}", e).into());
        }
    };

    info!("gRPC server listening on {}", local_addr);

    let service = std::sync::Arc::new(service);
    let incoming = TcpListenerStream::new(listener);
    Server::builder()
        .add_service(DomainPluginServiceServer::from_arc(service.clone()))
        .add_service(LlmServiceServer::from_arc(service.clone()))
        .add_service(RoomsServiceServer::from_arc(service.clone()))
        .add_service(PythonServiceServer::from_arc(service))
        .serve_with_incoming_shutdown(incoming, shutdown_signal())
        .await?;

    info!("Plugin shutdown complete");
    // The last lines are the ones that say why the process is ending. They
    // are not in Sentry until the batch is drained, and a returning main does
    // not wait for that.
    pyre::telemetry::flush();
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {
            info!("Received Ctrl+C, shutting down");
        }
        _ = terminate => {
            info!("Received terminate signal, shutting down");
        }
    }
}
