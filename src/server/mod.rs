pub mod config;
pub mod listener;
pub mod p2p_stun;
pub mod session;
pub mod state;
pub mod tcp_proxy;
pub mod udp_proxy;

use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub use config::ServerConfig;
pub use state::ServerState;

/// Run the rtun server until cancel_token is triggered
pub async fn run_server(
    config: ServerConfig,
    cancel_token: CancellationToken,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(config.bind_addr).await?;
    let state = Arc::new(ServerState::new(config.token, cancel_token.clone()));

    // Spawn server UDP STUN listener on bind_addr for P2P address discovery
    let stun_cancel = cancel_token.child_token();
    let stun_state = state.clone();
    let bind_addr = config.bind_addr;
    tokio::spawn(async move {
        p2p_stun::run_server_stun_listener(stun_state, bind_addr, stun_cancel).await;
    });

    listener::run_server_listener(state, listener, cancel_token).await;
    Ok(())
}
