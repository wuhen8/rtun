use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::common::protocol::{P2pRole, P2pUdpMessage};
use crate::server::state::ServerState;

/// Start server-side UDP STUN listener on bind_addr for NAT address discovery and P2P rendezvous
pub async fn run_server_stun_listener(
    state: Arc<ServerState>,
    bind_addr: SocketAddr,
    cancel_token: CancellationToken,
) {
    let socket = match UdpSocket::bind(bind_addr).await {
        Ok(s) => {
            info!("Server P2P STUN listener active on UDP {}", bind_addr);
            Arc::new(s)
        }
        Err(e) => {
            error!(
                "Failed to bind server P2P STUN UDP listener on {}: {}",
                bind_addr, e
            );
            return;
        }
    };

    let mut buf = vec![0u8; 2048];

    loop {
        tokio::select! {
            _ = cancel_token.cancelled() => {
                info!("Server P2P STUN listener shutting down");
                break;
            }
            res = socket.recv_from(&mut buf) => {
                match res {
                    Ok((len, peer_addr)) => {
                        let data = &buf[..len];
                        if let Some(msg) = P2pUdpMessage::from_bytes(data) {
                            match msg {
                                P2pUdpMessage::StunProbe { session_id, role, local_addrs } => {
                                    debug!(
                                        "Received StunProbe from {} for session #{}, role: {:?}",
                                        peer_addr, session_id, role
                                    );

                                    // Reply with client's mapped public address
                                    let resp = P2pUdpMessage::StunResponse {
                                        session_id,
                                        mapped_addr: peer_addr,
                                    };
                                    if let Ok(bytes) = resp.to_bytes() {
                                        let _ = socket.send_to(&bytes, peer_addr).await;
                                    }

                                    // Update rendezvous state if session exists
                                    if let Some(rendezvous_arc) = state.p2p_rendezvous.get(&session_id) {
                                        let r_arc = rendezvous_arc.clone();
                                        {
                                            let mut r = r_arc.lock().await;
                                            match role {
                                                P2pRole::Visitor => {
                                                    r.visitor_public_addr = Some(peer_addr);
                                                    if !local_addrs.is_empty() {
                                                        r.visitor_local_addrs = local_addrs;
                                                    }
                                                }
                                                P2pRole::Provider => {
                                                    r.provider_public_addr = Some(peer_addr);
                                                    if !local_addrs.is_empty() {
                                                        r.provider_local_addrs = local_addrs;
                                                    }
                                                }
                                            }
                                        }
                                        ServerState::try_notify_punch(&r_arc).await;
                                    }
                                }
                                P2pUdpMessage::StunResponse { .. } => {}
                                P2pUdpMessage::Punch { .. } => {}
                                P2pUdpMessage::PunchAck { .. } => {}
                            }
                        }
                    }
                    Err(e) => {
                        warn!("Server STUN socket recv_from error: {}", e);
                    }
                }
            }
        }
    }
}
