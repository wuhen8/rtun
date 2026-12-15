pub mod config;
pub mod connector;
pub mod control;
pub mod p2p;
pub mod tcp_bridge;
pub mod udp_bridge;

use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

pub use config::{
    ClientConfig, ClientFileConfig, P2pServiceConfigFile, P2pServiceRuntime, P2pVisitorConfigFile,
    P2pVisitorRuntime, ProxyConfig,
};
pub use connector::{connect_target, HttpProxyConfig};
pub use control::run_control_session;

/// Run client with automatic reconnection and backoff until cancel_token is triggered
pub async fn run_client(
    config: ClientConfig,
    cancel_token: CancellationToken,
) -> anyhow::Result<()> {
    let mut backoff = Duration::from_secs(1);
    loop {
        tokio::select! {
            _ = cancel_token.cancelled() => {
                info!("Client shutting down gracefully");
                break;
            }
            res = control::run_control_session(&config, cancel_token.clone()) => {
                match res {
                    Ok(()) => {
                        info!("Session finished cleanly. Reconnecting in {:?}...", backoff);
                    }
                    Err(e) => {
                        warn!("Client session error: {}. Reconnecting in {:?}...", e, backoff);
                    }
                }
            }
        }

        tokio::select! {
            _ = cancel_token.cancelled() => break,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = std::cmp::min(backoff * 2, Duration::from_secs(15));
    }
    Ok(())
}
