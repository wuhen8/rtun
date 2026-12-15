use std::net::SocketAddr;
use std::path::PathBuf;
use clap::Parser;
use tokio_util::sync::CancellationToken;
use tracing::info;
use tracing_subscriber::EnvFilter;

use rtun::server::{run_server, ServerConfig};

#[derive(Parser, Debug)]
#[command(
    name = "rtun-server",
    version = "0.1.0",
    about = "High-performance intranet penetration tunnel server"
)]
struct Args {
    /// Path to YAML configuration file (e.g., server.yaml)
    #[arg(short = 'c', long = "config")]
    config: Option<PathBuf>,

    /// Bind address and port for the server control channel (overrides config file)
    #[arg(short = 'b', long = "bind")]
    bind: Option<SocketAddr>,

    /// Pre-shared authentication token (overrides config file)
    #[arg(short = 't', long = "token")]
    token: Option<String>,

    /// Log level: trace, debug, info, warn, error (overrides config file)
    #[arg(long = "log-level")]
    log_level: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    // Determine config file path: explicit CLI arg or check default "./server.yaml"
    let mut config = if let Some(ref config_path) = args.config {
        ServerConfig::load_from_file(config_path)?
    } else if std::path::Path::new("server.yaml").exists() {
        info!("Loading default configuration from 'server.yaml'");
        ServerConfig::load_from_file("server.yaml")?
    } else {
        ServerConfig::default()
    };

    // Apply CLI overrides if provided
    if let Some(bind) = args.bind {
        config.bind_addr = bind;
    }
    if let Some(token) = args.token {
        config.token = token;
    }
    if let Some(log_level) = args.log_level {
        config.log_level = log_level;
    }

    // Initialize tracing logger
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(&config.log_level));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_thread_ids(false)
        .init();

    info!("Starting rtun-server...");
    info!("Control channel address: {}", config.bind_addr);
    info!("Token authentication: enabled");

    let cancel_token = CancellationToken::new();
    let cancel_clone = cancel_token.clone();

    // Spawn signal handler for graceful shutdown
    tokio::spawn(async move {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {
                info!("Received SIGINT/Ctrl+C, initiating graceful shutdown...");
                cancel_clone.cancel();
            }
            Err(e) => {
                tracing::error!("Failed to listen for shutdown signal: {}", e);
            }
        }
    });

    run_server(config, cancel_token).await?;
    info!("rtun-server shutdown complete.");
    Ok(())
}
