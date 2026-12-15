use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use portable_atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use dashmap::DashMap;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::common::codec::FramedStream;
use crate::common::protocol::{HandshakeRequest, HandshakeResponse, UdpPacket};
use crate::common::utils::current_epoch_secs;

const UDP_SESSION_TIMEOUT_SECS: u64 = 60;

/// Represents an active UDP session bound to an ephemeral socket for a specific external peer
struct UdpSession {
    socket: Arc<UdpSocket>,
    last_active: Arc<AtomicU64>,
}

/// Run client UDP tunnel worker
pub async fn run_udp_tunnel(
    server_addr: String,
    http_proxy: Option<String>,
    token: String,
    local_host: IpAddr,
    port_mappings: HashMap<u16, u16>,
    cancel_token: CancellationToken,
) -> anyhow::Result<()> {
    debug!("Connecting client UDP tunnel to server {}", server_addr);
    let stream = crate::client::connector::connect_target(&server_addr, http_proxy.as_deref()).await?;
    let mut framed = FramedStream::new(stream);

    // Handshake
    let req = HandshakeRequest::ConnectUdpTunnel { token };
    framed.send(&req).await?;

    match framed.recv::<HandshakeResponse>().await? {
        Some(resp) if resp.success => {
            info!("Client UDP tunnel authenticated and connected");
        }
        Some(resp) => {
            return Err(anyhow::anyhow!("UDP tunnel handshake failed: {}", resp.message));
        }
        None => {
            return Err(anyhow::anyhow!("Server closed connection during UDP handshake"));
        }
    }

    let (mut writer, mut reader) = framed.split();
    let (resp_tx, mut resp_rx) = mpsc::channel::<UdpPacket>(2048);
    let sessions: Arc<DashMap<(u16, SocketAddr), Arc<UdpSession>>> = Arc::new(DashMap::new());

    // Task 1: Forward responses from local UDP services back to the server over the UDP tunnel
    let cancel_writer = cancel_token.clone();
    let write_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel_writer.cancelled() => break,
                pkt = resp_rx.recv() => {
                    match pkt {
                        Some(packet) => {
                            if let Err(e) = writer.send(&packet).await {
                                warn!("Failed to write UDP packet to server: {}", e);
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    });

    // Task 2: Read UDP packets from server and route to local target services
    let cancel_reader = cancel_token.clone();
    let sessions_reader = sessions.clone();
    let mappings = Arc::new(port_mappings);
    let mappings_clone = mappings.clone();
    let resp_tx_clone = resp_tx.clone();

    let read_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel_reader.cancelled() => break,
                res = reader.recv::<UdpPacket>() => {
                    match res {
                        Ok(Some(packet)) => {
                            let local_port = match mappings_clone.get(&packet.remote_port) {
                                Some(p) => *p,
                                None => {
                                    warn!("No local mapping found for UDP remote port {}", packet.remote_port);
                                    continue;
                                }
                            };

                            let target_addr = SocketAddr::new(local_host, local_port);
                            let session_key = (packet.remote_port, packet.peer_addr);

                            let session = match sessions_reader.get(&session_key) {
                                Some(s) => s.clone(),
                                None => {
                                    debug!(
                                        "Allocating new local UDP session for remote:{} peer:{} -> local:{}",
                                        packet.remote_port, packet.peer_addr, target_addr
                                    );
                                    match UdpSocket::bind("0.0.0.0:0").await {
                                        Ok(socket) => {
                                            let socket = Arc::new(socket);
                                            let last_active = Arc::new(AtomicU64::new(current_epoch_secs()));
                                            let session = Arc::new(UdpSession {
                                                socket: socket.clone(),
                                                last_active: last_active.clone(),
                                            });

                                            // Spawn background listener on this ephemeral socket
                                            let s_socket = socket.clone();
                                            let s_tx = resp_tx_clone.clone();
                                            let s_active = last_active.clone();
                                            let s_remote_port = packet.remote_port;
                                            let s_peer_addr = packet.peer_addr;
                                            let s_cancel = cancel_reader.clone();

                                            tokio::spawn(async move {
                                                let mut buf = vec![0u8; 65535];
                                                loop {
                                                    tokio::select! {
                                                        _ = s_cancel.cancelled() => break,
                                                        res = s_socket.recv_from(&mut buf) => {
                                                            match res {
                                                                Ok((n, _src)) => {
                                                                    s_active.store(current_epoch_secs(), Ordering::Relaxed);
                                                                    let reply = UdpPacket {
                                                                        remote_port: s_remote_port,
                                                                        peer_addr: s_peer_addr,
                                                                        data: buf[..n].to_vec(),
                                                                    };
                                                                    if s_tx.send(reply).await.is_err() {
                                                                        break;
                                                                    }
                                                                }
                                                                Err(_) => break,
                                                            }
                                                        }
                                                    }
                                                }
                                            });

                                            sessions_reader.insert(session_key, session.clone());
                                            session
                                        }
                                        Err(e) => {
                                            error!("Failed to bind local ephemeral UDP socket: {}", e);
                                            continue;
                                        }
                                    }
                                }
                            };

                            session.last_active.store(current_epoch_secs(), Ordering::Relaxed);
                            if let Err(e) = session.socket.send_to(&packet.data, target_addr).await {
                                debug!("Failed to forward UDP packet to local service {}: {}", target_addr, e);
                            }
                        }
                        Ok(None) => {
                            info!("UDP tunnel closed by server");
                            break;
                        }
                        Err(e) => {
                            warn!("UDP tunnel read error: {}", e);
                            break;
                        }
                    }
                }
            }
        }
    });

    // Task 3: Session timeout cleaner (sweeps inactive sessions every 10 seconds)
    let cancel_cleaner = cancel_token.clone();
    let sessions_cleaner = sessions.clone();
    let cleaner_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(10));
        loop {
            tokio::select! {
                _ = cancel_cleaner.cancelled() => break,
                _ = interval.tick() => {
                    let now = current_epoch_secs();
                    sessions_cleaner.retain(|(remote_port, peer_addr), session| {
                        let last = session.last_active.load(Ordering::Relaxed);
                        if now.saturating_sub(last) > UDP_SESSION_TIMEOUT_SECS {
                            debug!("Evicting expired UDP session for remote:{} peer:{}", remote_port, peer_addr);
                            false
                        } else {
                            true
                        }
                    });
                }
            }
        }
    });

    tokio::select! {
        _ = write_task => {},
        _ = read_task => {},
        _ = cleaner_task => {},
        _ = cancel_token.cancelled() => {},
    }

    Ok(())
}
