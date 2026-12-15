use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use anyhow::{anyhow, Result};
use dashmap::DashMap;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::common::codec::FramedStream;
use crate::common::protocol::{
    ControlMessage, HandshakeRequest, HandshakeResponse, P2pRole, P2pUdpMessage,
};

/// Events delivered from the control channel to active P2P session workers
#[derive(Clone, Debug)]
pub enum P2pSessionEvent {
    ConnectResponse {
        success: bool,
        error: Option<String>,
    },
    PunchInfo {
        peer_public_addr: SocketAddr,
        peer_local_addrs: Vec<SocketAddr>,
    },
    FallbackToRelay,
}

/// Shared P2P runtime context for a client instance
#[derive(Clone)]
pub struct P2pContext {
    pub server_addr: String,
    pub http_proxy: Option<String>,
    pub token: String,
    pub control_tx: mpsc::Sender<ControlMessage>,
    pub active_sessions: Arc<DashMap<u64, broadcast::Sender<P2pSessionEvent>>>,
}

impl P2pContext {
    pub fn new(
        server_addr: String,
        http_proxy: Option<String>,
        token: String,
        control_tx: mpsc::Sender<ControlMessage>,
    ) -> Self {
        Self {
            server_addr,
            http_proxy,
            token,
            control_tx,
            active_sessions: Arc::new(DashMap::new()),
        }
    }

    /// Register a session event channel for a session_id
    pub fn create_session_channel(&self, session_id: u64) -> broadcast::Receiver<P2pSessionEvent> {
        let (tx, rx) = broadcast::channel(16);
        self.active_sessions.insert(session_id, tx);
        rx
    }

    /// Remove a session event channel when finished
    pub fn remove_session_channel(&self, session_id: u64) {
        self.active_sessions.remove(&session_id);
    }

    /// Dispatch incoming control message to the matching session channel
    pub fn dispatch_event(&self, session_id: u64, event: P2pSessionEvent) {
        if let Some(tx) = self.active_sessions.get(&session_id) {
            let _ = tx.send(event);
        }
    }
}

/// Discover local network interface IP addresses for direct LAN traversal
pub async fn get_local_addrs(port: u16) -> Vec<SocketAddr> {
    let mut addrs = Vec::new();
    addrs.push(SocketAddr::new(
        std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        port,
    ));

    // Query OS routing table via dummy UDP connect
    if let Ok(socket) = UdpSocket::bind("0.0.0.0:0").await {
        if socket.connect("8.8.8.8:80").await.is_ok() {
            if let Ok(local_addr) = socket.local_addr() {
                let candidate = SocketAddr::new(local_addr.ip(), port);
                if !addrs.contains(&candidate) {
                    addrs.push(candidate);
                }
            }
        }
    }

    addrs
}

/// Perform UDP hole punching to establish a direct KCP stream with peer
pub async fn punch_and_establish_kcp(
    socket: UdpSocket,
    server_addr: SocketAddr,
    session_id: u64,
    role: P2pRole,
    mut event_rx: broadcast::Receiver<P2pSessionEvent>,
) -> Result<tokio_kcp::KcpStream> {
    let local_port = socket.local_addr()?.port();
    let local_addrs = get_local_addrs(local_port).await;

    // 1. Send StunProbe to server UDP port periodically while waiting for PunchInfo
    let socket = Arc::new(socket);
    let probe_socket = socket.clone();
    let probe_cancel = CancellationToken::new();
    let probe_token = probe_cancel.clone();

    let probe_task = tokio::spawn(async move {
        let probe_msg = P2pUdpMessage::StunProbe {
            session_id,
            role,
            local_addrs,
        };
        if let Ok(bytes) = probe_msg.to_bytes() {
            let mut interval = tokio::time::interval(Duration::from_millis(100));
            loop {
                tokio::select! {
                    _ = probe_token.cancelled() => break,
                    _ = interval.tick() => {
                        let _ = probe_socket.send_to(&bytes, server_addr).await;
                    }
                }
            }
        }
    });

    // Await PunchInfo from server
    let (peer_public_addr, peer_local_addrs) = loop {
        match tokio::time::timeout(Duration::from_secs(6), event_rx.recv()).await {
            Ok(Ok(P2pSessionEvent::PunchInfo {
                peer_public_addr,
                peer_local_addrs,
            })) => break (peer_public_addr, peer_local_addrs),
            Ok(Ok(P2pSessionEvent::ConnectResponse { success: false, error })) => {
                probe_cancel.cancel();
                let _ = probe_task.await;
                return Err(anyhow!("P2P connection rejected: {:?}", error));
            }
            Ok(Ok(P2pSessionEvent::FallbackToRelay)) => {
                probe_cancel.cancel();
                let _ = probe_task.await;
                return Err(anyhow!("Server instructed fallback to relay"));
            }
            Ok(Ok(_)) => continue,
            Ok(Err(_)) => {
                probe_cancel.cancel();
                let _ = probe_task.await;
                return Err(anyhow!("Session event channel closed"));
            }
            Err(_) => {
                probe_cancel.cancel();
                let _ = probe_task.await;
                return Err(anyhow!("Timeout waiting for P2P punch coordinates from server"));
            }
        }
    };

    probe_cancel.cancel();
    let _ = probe_task.await;

    debug!(
        "Initiating UDP hole punch for session #{}: peer_public={}, peer_locals={:?}",
        session_id, peer_public_addr, peer_local_addrs
    );

    // 2. Simultaneous punching
    let mut targets = vec![peer_public_addr];
    for l_addr in peer_local_addrs {
        if !targets.contains(&l_addr) {
            targets.push(l_addr);
        }
    }

    let punch_msg = P2pUdpMessage::Punch {
        session_id,
        role,
        nonce: crate::common::utils::current_epoch_millis(),
    };
    let punch_bytes = punch_msg.to_bytes()?;

    let punch_socket = socket.clone();
    let punch_cancel = CancellationToken::new();
    let punch_token = punch_cancel.clone();
    let punch_targets = targets.clone();

    // Spurt punch packets
    let punch_sender = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(80));
        loop {
            tokio::select! {
                _ = punch_token.cancelled() => break,
                _ = interval.tick() => {
                    for target in &punch_targets {
                        let _ = punch_socket.send_to(&punch_bytes, *target).await;
                    }
                }
            }
        }
    });

    let mut recv_buf = vec![0u8; 2048];
    let punch_timeout = Duration::from_millis(2500);

    let verified_peer = match tokio::time::timeout(punch_timeout, async {
        loop {
            match socket.recv_from(&mut recv_buf).await {
                Ok((len, from_addr)) => {
                    if let Some(msg) = P2pUdpMessage::from_bytes(&recv_buf[..len]) {
                        match msg {
                            P2pUdpMessage::Punch {
                                session_id: sid,
                                nonce,
                                ..
                            } if sid == session_id => {
                                debug!(
                                    "Received Punch packet from {} for session #{}, replying PunchAck",
                                    from_addr, session_id
                                );
                                let ack = P2pUdpMessage::PunchAck {
                                    session_id,
                                    role,
                                    nonce,
                                };
                                if let Ok(ack_bytes) = ack.to_bytes() {
                                    let _ = socket.send_to(&ack_bytes, from_addr).await;
                                }
                                return Ok::<SocketAddr, anyhow::Error>(from_addr);
                            }
                            P2pUdpMessage::PunchAck {
                                session_id: sid, ..
                            } if sid == session_id => {
                                debug!(
                                    "Received PunchAck packet from {} for session #{}",
                                    from_addr, session_id
                                );
                                return Ok::<SocketAddr, anyhow::Error>(from_addr);
                            }
                            _ => {}
                        }
                    }
                }
                Err(e) => {
                    warn!("Socket recv_from error during punch: {}", e);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    })
    .await
    {
        Ok(Ok(addr)) => addr,
        Ok(Err(e)) => {
            punch_cancel.cancel();
            let _ = punch_sender.await;
            return Err(e);
        }
        Err(_) => {
            punch_cancel.cancel();
            let _ = punch_sender.await;
            return Err(anyhow!("UDP hole punch timed out (symmetric NAT or unreachable)"));
        }
    };

    punch_cancel.cancel();
    let _ = punch_sender.await;

    // Send one final confirmation PunchAck
    let final_ack = P2pUdpMessage::PunchAck {
        session_id,
        role,
        nonce: 0,
    };
    if let Ok(ack_bytes) = final_ack.to_bytes() {
        let _ = socket.send_to(&ack_bytes, verified_peer).await;
    }

    // Drain any lingering in-flight punch packets from the socket buffer before handing off to KCP
    let mut drain_buf = [0u8; 2048];
    while let Ok(Ok(_)) = tokio::time::timeout(Duration::from_millis(60), socket.recv_from(&mut drain_buf)).await {}

    info!(
        "P2P hole punch SUCCEEDED for session #{}: direct link verified with {}",
        session_id, verified_peer
    );

    // Unpack inner UdpSocket and initialize KcpStream
    let raw_socket = Arc::try_unwrap(socket).map_err(|_| anyhow!("Failed to unwrap UdpSocket Arc"))?;

    let conv = (session_id & 0xFFFF_FFFF) as u32;
    let mut kcp_config = tokio_kcp::KcpConfig::default();
    kcp_config.nodelay = tokio_kcp::KcpNoDelayConfig::fastest();

    let stream = tokio_kcp::KcpStream::connect_with_socket_conv(&kcp_config, conv, raw_socket, verified_peer).await
        .map_err(|e| anyhow!("Failed to initialize KCP stream: {}", e))?;

    Ok(stream)
}

/// Fallback to server TCP relay if direct hole punch fails
pub async fn connect_server_relay(
    server_addr: &str,
    http_proxy: Option<&str>,
    token: &str,
    session_id: u64,
    role: P2pRole,
) -> Result<(TcpStream, bytes::BytesMut)> {
    info!(
        "Connecting to server relay for P2P session #{}, role: {:?}",
        session_id, role
    );
    let stream = crate::client::connector::connect_target(server_addr, http_proxy).await?;
    let mut framed = FramedStream::new(stream);

    let req = HandshakeRequest::ConnectP2pRelay {
        token: token.to_string(),
        session_id,
        role,
    };
    framed.send(&req).await?;

    match framed.recv::<HandshakeResponse>().await? {
        Some(resp) if resp.success => {
            debug!("Relay connection acknowledged by server for session #{}", session_id);
            let (raw_stream, leftover) = framed.into_parts();
            Ok((raw_stream, leftover))
        }
        Some(resp) => Err(anyhow!("Server rejected relay handshake: {}", resp.message)),
        None => Err(anyhow!("Server closed connection during relay handshake")),
    }
}

/// Run P2P visitor listener on local bind port
pub async fn start_p2p_visitor(
    name: String,
    bind_host: String,
    bind_port: u16,
    password: String,
    fallback_to_relay: bool,
    p2p_ctx: P2pContext,
    cancel_token: CancellationToken,
) -> Result<()> {
    let bind_addr = format!("{}:{}", bind_host, bind_port);
    let listener = TcpListener::bind(&bind_addr).await
        .map_err(|e| anyhow!("Failed to bind P2P visitor listener on {}: {}", bind_addr, e))?;

    info!(
        "Started P2P visitor listener for service '{}' on {}",
        name, bind_addr
    );

    let mut next_sid = crate::common::utils::current_epoch_millis();

    loop {
        tokio::select! {
            _ = cancel_token.cancelled() => {
                info!("P2P visitor listener on {} stopped", bind_addr);
                break;
            }
            res = listener.accept() => {
                match res {
                    Ok((mut visitor_stream, visitor_peer)) => {
                        next_sid += 1;
                        let session_id = next_sid;
                        let ctx = p2p_ctx.clone();
                        let s_name = name.clone();
                        let pwd = password.clone();

                        tokio::spawn(async move {
                            info!(
                                "Accepted visitor connection from {} for P2P service '{}' (session #{})",
                                visitor_peer, s_name, session_id
                            );

                            let event_rx = ctx.create_session_channel(session_id);

                            // Bind local UDP socket for punch
                            let udp_socket = match UdpSocket::bind("0.0.0.0:0").await {
                                Ok(s) => s,
                                Err(e) => {
                                    error!("Failed to bind ephemeral UDP socket for session #{}: {}", session_id, e);
                                    ctx.remove_session_channel(session_id);
                                    return;
                                }
                            };

                            let local_port = udp_socket.local_addr().map(|a| a.port()).unwrap_or(0);
                            let local_addrs = get_local_addrs(local_port).await;

                            // Request P2P connection from server
                            let req = ControlMessage::P2pConnectRequest {
                                session_id,
                                service_name: s_name.clone(),
                                password: pwd,
                                local_addrs,
                            };

                            if let Err(e) = ctx.control_tx.send(req).await {
                                error!("Failed to send P2pConnectRequest to server: {}", e);
                                ctx.remove_session_channel(session_id);
                                return;
                            }

                            // Resolve server socket address for UDP STUN
                            let server_sock_addr: SocketAddr = match tokio::net::lookup_host(&ctx.server_addr).await {
                                Ok(mut iter) => match iter.next() {
                                    Some(addr) => addr,
                                    None => {
                                        error!("Could not resolve server address {}", ctx.server_addr);
                                        ctx.remove_session_channel(session_id);
                                        return;
                                    }
                                },
                                Err(e) => {
                                    error!("Failed to resolve server address {}: {}", ctx.server_addr, e);
                                    ctx.remove_session_channel(session_id);
                                    return;
                                }
                            };

                            // Attempt direct UDP hole punch
                            match punch_and_establish_kcp(
                                udp_socket,
                                server_sock_addr,
                                session_id,
                                P2pRole::Visitor,
                                event_rx,
                            ).await {
                                Ok(mut kcp_stream) => {
                                    info!("Bridging visitor stream to direct P2P KCP link for session #{}", session_id);
                                    match tokio::io::copy_bidirectional(&mut visitor_stream, &mut kcp_stream).await {
                                        Ok((up, down)) => {
                                            info!("P2P session #{} finished: visitor->peer {} bytes, peer->visitor {} bytes", session_id, up, down);
                                        }
                                        Err(e) => {
                                            debug!("P2P session #{} closed with error: {}", session_id, e);
                                        }
                                    }
                                }
                                Err(e) => {
                                    warn!("P2P hole punch failed for session #{}: {}", session_id, e);
                                    if fallback_to_relay {
                                        info!("Falling back to server relay for session #{}", session_id);
                                        // Request server relay
                                        let _ = ctx.control_tx.send(ControlMessage::P2pFallbackToRelay { session_id }).await;
                                        match connect_server_relay(
                                            &ctx.server_addr,
                                            ctx.http_proxy.as_deref(),
                                            &ctx.token,
                                            session_id,
                                            P2pRole::Visitor,
                                        ).await {
                                            Ok((mut relay_stream, leftover)) => {
                                                if !leftover.is_empty() {
                                                    let _ = visitor_stream.write_all(&leftover).await;
                                                }
                                                info!("Bridging visitor stream via server relay for session #{}", session_id);
                                                let _ = tokio::io::copy_bidirectional(&mut visitor_stream, &mut relay_stream).await;
                                                info!("Relay session #{} ended", session_id);
                                            }
                                            Err(err) => {
                                                error!("Server relay failed for session #{}: {}", session_id, err);
                                            }
                                        }
                                    }
                                }
                            }

                            ctx.remove_session_channel(session_id);
                        });
                    }
                    Err(e) => {
                        error!("Accept error on P2P visitor listener {}: {}", bind_addr, e);
                    }
                }
            }
        }
    }

    Ok(())
}

/// Handle incoming P2P connection request on the provider side
pub async fn handle_provider_incoming(
    session_id: u64,
    service_name: String,
    _visitor_local_addrs: Vec<SocketAddr>,
    p2p_ctx: P2pContext,
    services_map: Arc<HashMap<String, (SocketAddr, bool)>>, // name -> (local_target_addr, fallback_to_relay)
) {
    let (local_target, fallback_to_relay) = match services_map.get(&service_name) {
        Some(pair) => *pair,
        None => {
            warn!("Received P2P connection request for unknown local service '{}'", service_name);
            return;
        }
    };

    info!(
        "Handling incoming P2P request for service '{}' (session #{}) -> local target {}",
        service_name, session_id, local_target
    );

    let event_rx = p2p_ctx.create_session_channel(session_id);

    // Bind local UDP socket for hole punch
    let udp_socket = match UdpSocket::bind("0.0.0.0:0").await {
        Ok(s) => s,
        Err(e) => {
            error!("Provider failed to bind ephemeral UDP socket for session #{}: {}", session_id, e);
            p2p_ctx.remove_session_channel(session_id);
            return;
        }
    };

    let server_sock_addr: SocketAddr = match tokio::net::lookup_host(&p2p_ctx.server_addr).await {
        Ok(mut iter) => match iter.next() {
            Some(addr) => addr,
            None => {
                error!("Could not resolve server address {}", p2p_ctx.server_addr);
                p2p_ctx.remove_session_channel(session_id);
                return;
            }
        },
        Err(e) => {
            error!("Failed to resolve server address {}: {}", p2p_ctx.server_addr, e);
            p2p_ctx.remove_session_channel(session_id);
            return;
        }
    };

    // Attempt direct UDP hole punch
    match punch_and_establish_kcp(
        udp_socket,
        server_sock_addr,
        session_id,
        P2pRole::Provider,
        event_rx,
    ).await {
        Ok(mut kcp_stream) => {
            match TcpStream::connect(local_target).await {
                Ok(mut local_stream) => {
                    info!("Direct P2P established, bridging to local target {}", local_target);
                    let _ = tokio::io::copy_bidirectional(&mut local_stream, &mut kcp_stream).await;
                    info!("Direct P2P stream for session #{} ended", session_id);
                }
                Err(e) => {
                    error!("Provider failed to connect to local target {}: {}", local_target, e);
                }
            }
        }
        Err(e) => {
            warn!("Provider P2P hole punch failed for session #{}: {}", session_id, e);
            if fallback_to_relay {
                info!("Provider connecting to server relay for session #{}", session_id);
                match connect_server_relay(
                    &p2p_ctx.server_addr,
                    p2p_ctx.http_proxy.as_deref(),
                    &p2p_ctx.token,
                    session_id,
                    P2pRole::Provider,
                ).await {
                    Ok((mut relay_stream, leftover)) => {
                        match TcpStream::connect(local_target).await {
                            Ok(mut local_stream) => {
                                if !leftover.is_empty() {
                                    let _ = local_stream.write_all(&leftover).await;
                                }
                                info!("Bridging provider relay stream to local target {}", local_target);
                                let _ = tokio::io::copy_bidirectional(&mut local_stream, &mut relay_stream).await;
                                info!("Provider relay stream for session #{} ended", session_id);
                            }
                            Err(err) => {
                                error!("Provider failed to connect to local target {}: {}", local_target, err);
                            }
                        }
                    }
                    Err(err) => {
                        error!("Provider server relay failed for session #{}: {}", session_id, err);
                    }
                }
            }
        }
    }

    p2p_ctx.remove_session_channel(session_id);
}
