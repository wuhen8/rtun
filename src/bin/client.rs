use std::path::PathBuf;
use anyhow::{anyhow, Result};
use clap::Parser;
use tokio_util::sync::CancellationToken;
use tracing::info;
use tracing_subscriber::EnvFilter;

use rtun::client::{
    run_client, ClientFileConfig, P2pServiceConfigFile, P2pVisitorConfigFile, ProxyConfig,
};

#[derive(Parser, Debug)]
#[command(
    name = "rtun-client",
    version = "0.1.0",
    about = "High-performance intranet penetration tunnel client with P2P NAT hole punching"
)]
struct Args {
    /// Path to YAML configuration file (e.g., client.yaml)
    #[arg(short = 'c', long = "config")]
    config: Option<PathBuf>,

    /// Server address and port (overrides config file, e.g. "127.0.0.1:7000" or "dt.example.xyz:7000")
    #[arg(short = 's', long = "server")]
    server: Option<String>,

    /// Pre-shared authentication token (overrides config file)
    #[arg(short = 't', long = "token")]
    token: Option<String>,

    /// Remote port(s) to bind on the server (overrides config file, e.g. "8000-8010", "8000,8080")
    #[arg(short = 'r', long = "remote-ports")]
    remote_ports: Option<String>,

    /// Local port(s) to forward to (overrides config file, e.g. "9000-9010", "9000,9080")
    #[arg(short = 'l', long = "local-ports")]
    local_ports: Option<String>,

    /// Local target host (overrides config file, e.g. "127.0.0.1" or "localhost")
    #[arg(long = "local-host")]
    local_host: Option<String>,

    /// Forwarding protocol: "tcp", "udp", or "both" (overrides config file)
    #[arg(short = 'p', long = "protocol")]
    protocol: Option<String>,

    /// Heartbeat interval in seconds (overrides config file)
    #[arg(long = "heartbeat")]
    heartbeat_secs: Option<u64>,

    /// Log level: trace, debug, info, warn, error (overrides config file)
    #[arg(long = "log-level")]
    log_level: Option<String>,

    /// HTTP CONNECT proxy (e.g. "http://10.0.0.1:8080" or "http://user:pass@proxy.corp.com:8080")
    #[arg(long = "http-proxy")]
    http_proxy: Option<String>,

    // =========================================================================
    // P2P CLI Options
    // =========================================================================
    /// Register as provider for a P2P service by name (e.g. "ssh")
    #[arg(long = "p2p-service")]
    p2p_service: Option<String>,

    /// Local service port exposed by P2P provider (e.g. 22)
    #[arg(long = "p2p-local-port")]
    p2p_local_port: Option<u16>,

    /// Start a P2P visitor connecting to named service (e.g. "ssh")
    #[arg(long = "p2p-visitor")]
    p2p_visitor: Option<String>,

    /// Local port for visitor to listen on (e.g. 18022)
    #[arg(long = "p2p-bind-port")]
    p2p_bind_port: Option<u16>,

    /// Shared password for P2P service/visitor authentication
    #[arg(long = "p2p-password")]
    p2p_password: Option<String>,

    /// Disable automatic fallback to server relay when UDP punch fails
    #[arg(long = "p2p-no-relay")]
    p2p_no_relay: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    // 1. Determine config file path
    let mut file_config = if let Some(ref config_path) = args.config {
        ClientFileConfig::load_from_file(config_path)?
    } else if std::path::Path::new("client.yaml").exists() {
        info!("Loading default configuration from 'client.yaml'");
        ClientFileConfig::load_from_file("client.yaml")?
    } else {
        ClientFileConfig::default()
    };

    // 2. Apply CLI overrides to top-level options
    if let Some(server) = args.server {
        file_config.server_addr = server;
    }
    if let Some(token) = args.token {
        file_config.token = token;
    }
    if let Some(host) = args.local_host {
        file_config.local_host = host;
    }
    if let Some(hb) = args.heartbeat_secs {
        file_config.heartbeat_secs = hb;
    }
    if let Some(log_level) = args.log_level {
        file_config.log_level = log_level;
    }
    if let Some(proxy) = args.http_proxy {
        file_config.http_proxy = Some(proxy);
    }

    // 3. Apply CLI port overrides if provided
    if let (Some(remote_ports), Some(local_ports)) = (args.remote_ports, args.local_ports) {
        file_config.proxies = vec![ProxyConfig {
            name: Some("cli-override".to_string()),
            protocol: args.protocol.unwrap_or_else(|| "both".to_string()),
            remote_ports,
            local_ports,
            local_host: Some(file_config.local_host.clone()),
        }];
    }

    // 4. Apply CLI P2P provider overrides
    if let (Some(s_name), Some(local_port)) = (args.p2p_service, args.p2p_local_port) {
        file_config.p2p_services.push(P2pServiceConfigFile {
            name: s_name,
            local_port,
            local_host: Some(file_config.local_host.clone()),
            password: args.p2p_password.clone().unwrap_or_else(|| "default-p2p-password".to_string()),
            fallback_to_relay: !args.p2p_no_relay,
        });
    }

    // 5. Apply CLI P2P visitor overrides
    if let (Some(v_name), Some(bind_port)) = (args.p2p_visitor, args.p2p_bind_port) {
        file_config.p2p_visitors.push(P2pVisitorConfigFile {
            name: v_name,
            bind_port,
            bind_host: file_config.local_host.clone(),
            password: args.p2p_password.unwrap_or_else(|| "default-p2p-password".to_string()),
            fallback_to_relay: !args.p2p_no_relay,
        });
    }

    // 6. Validate that at least one mapping or P2P configuration exists
    if file_config.proxies.is_empty()
        && file_config.p2p_services.is_empty()
        && file_config.p2p_visitors.is_empty()
    {
        return Err(anyhow!(
            "No proxy mappings or P2P configurations found! Please configure 'proxies', 'p2p_services', or 'p2p_visitors' in your YAML config or pass CLI options."
        ));
    }

    // 7. Initialize tracing logger
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(&file_config.log_level));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_thread_ids(false)
        .init();

    // 8. Resolve mapping rules and runtime config
    let runtime_config = file_config.into_runtime_config().await?;

    info!("Starting rtun-client...");
    info!("Target server: {}", runtime_config.server_addr);
    if let Some(ref proxy) = runtime_config.http_proxy {
        let display_proxy = rtun::client::HttpProxyConfig::parse(proxy)
            .map(|p| p.to_display_string())
            .unwrap_or_else(|_| proxy.to_string());
        info!("Using HTTP proxy: {}", display_proxy);
    }

    if !runtime_config.mappings.is_empty() {
        info!(
            "Configured {} active port mapping rule(s)",
            runtime_config.mappings.len()
        );
    }
    if !runtime_config.p2p_services.is_empty() {
        info!(
            "Configured {} P2P service provider(s)",
            runtime_config.p2p_services.len()
        );
    }
    if !runtime_config.p2p_visitors.is_empty() {
        info!(
            "Configured {} P2P visitor(s)",
            runtime_config.p2p_visitors.len()
        );
    }

    let cancel_token = CancellationToken::new();
    let cancel_clone = cancel_token.clone();

    // 9. Spawn signal handler for graceful shutdown
    tokio::spawn(async move {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {
                info!("Received SIGINT/Ctrl+C, initiating graceful client shutdown...");
                cancel_clone.cancel();
            }
            Err(e) => {
                tracing::error!("Failed to listen for shutdown signal: {}", e);
            }
        }
    });

    run_client(runtime_config, cancel_token).await?;
    info!("rtun-client shutdown complete.");
    Ok(())
}
