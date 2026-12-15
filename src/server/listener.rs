use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::common::auth::verify_token;
use crate::common::codec::FramedStream;
use crate::common::protocol::{
    ControlMessage, HandshakeRequest, HandshakeResponse, P2pRole, P2pServiceResult,
    PortBindingResult, PortMappingRule, Protocol,
};
use crate::server::session::ClientSession;
use crate::server::state::{P2pRendezvousState, P2pServiceEntry, ServerState};
use crate::server::tcp_proxy::handle_visitor_tcp;
use crate::server::udp_proxy::{handle_udp_tunnel, start_udp_listener};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(45);

/// Main server listener accepting incoming connections on bind_addr
pub async fn run_server_listener(
    state: Arc<ServerState>,
    listener: TcpListener,
    cancel_token: CancellationToken,
) {
    info!(
        "Server listening on {} (waiting for client connections)",
        listener.local_addr().unwrap()
    );

    loop {
        tokio::select! {
            _ = cancel_token.cancelled() => {
                info!("Server listener shutting down");
                break;
            }
            res = listener.accept() => {
                match res {
                    Ok((stream, peer_addr)) => {
                        let state = state.clone();
                        tokio::spawn(async move {
                            if let Err(e) = handle_incoming_connection(state, stream, peer_addr).await {
                                debug!("Connection from {} closed with error: {}", peer_addr, e);
                            }
                        });
                    }
                    Err(e) => {
                        error!("Failed to accept connection: {}", e);
                    }
                }
            }
        }
    }
}

/// Dispatches an incoming connection based on its initial HandshakeRequest
async fn handle_incoming_connection(
    state: Arc<ServerState>,
    stream: TcpStream,
    peer_addr: SocketAddr,
) -> anyhow::Result<()> {
    let mut framed = FramedStream::new(stream);

    let handshake: HandshakeRequest = match tokio::time::timeout(HANDSHAKE_TIMEOUT, framed.recv()).await {
        Ok(Ok(Some(req))) => req,
        Ok(Ok(None)) => return Ok(()),
        Ok(Err(e)) => {
            warn!("Failed to decode handshake from {}: {}", peer_addr, e);
            return Ok(());
        }
        Err(_) => {
            warn!("Handshake timeout from {}", peer_addr);
            return Ok(());
        }
    };

    match handshake {
        HandshakeRequest::Control { token, version } => {
            if !verify_token(&state.token, &token) {
                warn!("Authentication rejected for control connection from {}", peer_addr);
                let _ = framed
                    .send(&HandshakeResponse {
                        success: false,
                        message: "Authentication failed: invalid token".into(),
                    })
                    .await;
                return Ok(());
            }

            info!(
                "Client authenticated successfully from {} (version: {})",
                peer_addr, version
            );
            if let Err(e) = framed
                .send(&HandshakeResponse {
                    success: true,
                    message: "OK".into(),
                })
                .await
            {
                warn!("Failed to send handshake response: {}", e);
                return Ok(());
            }

            handle_control_channel(state, framed, peer_addr).await;
        }
        HandshakeRequest::ConnectData { token, tunnel_id } => {
            if !verify_token(&state.token, &token) {
                warn!("Authentication rejected for data tunnel #{} from {}", tunnel_id, peer_addr);
                let _ = framed
                    .send(&HandshakeResponse {
                        success: false,
                        message: "Invalid token".into(),
                    })
                    .await;
                return Ok(());
            }

            if let Some((_, tx)) = state.pending_tcp_tunnels.remove(&tunnel_id) {
                if framed
                    .send(&HandshakeResponse {
                        success: true,
                        message: "OK".into(),
                    })
                    .await
                    .is_ok()
                {
                    let (raw_stream, leftover) = framed.into_parts();
                    let _ = tx.send((raw_stream, leftover));
                    debug!("TCP data stream handed over for tunnel #{}", tunnel_id);
                }
            } else {
                warn!("Data connection received for expired/unknown tunnel #{}", tunnel_id);
                let _ = framed
                    .send(&HandshakeResponse {
                        success: false,
                        message: "Tunnel expired or not found".into(),
                    })
                    .await;
            }
        }
        HandshakeRequest::ConnectUdpTunnel { token } => {
            if !verify_token(&state.token, &token) {
                warn!("Authentication rejected for UDP tunnel from {}", peer_addr);
                let _ = framed
                    .send(&HandshakeResponse {
                        success: false,
                        message: "Invalid token".into(),
                    })
                    .await;
                return Ok(());
            }

            let session = match state.get_active_session().await {
                Some(s) => s,
                None => {
                    warn!("UDP tunnel rejected: no active client session found");
                    let _ = framed
                        .send(&HandshakeResponse {
                            success: false,
                            message: "No active client session".into(),
                        })
                        .await;
                    return Ok(());
                }
            };

            if let Err(e) = framed
                .send(&HandshakeResponse {
                    success: true,
                    message: "OK".into(),
                })
                .await
            {
                warn!("Failed to send UDP handshake response: {}", e);
                return Ok(());
            }

            let raw_stream = framed.into_inner();
            let cancel = session.cancel_token.clone();
            handle_udp_tunnel(session, raw_stream, cancel).await;
        }
        HandshakeRequest::ConnectP2pRelay { token, session_id, role } => {
            if !verify_token(&state.token, &token) {
                warn!("Authentication rejected for P2P relay connection from {}", peer_addr);
                let _ = framed
                    .send(&HandshakeResponse {
                        success: false,
                        message: "Invalid token".into(),
                    })
                    .await;
                return Ok(());
            }

            handle_p2p_relay(state, framed, session_id, role, peer_addr).await;
        }
    }

    Ok(())
}

/// Bridge a fallback TCP relay connection between two P2P peers
async fn handle_p2p_relay(
    state: Arc<ServerState>,
    mut framed: FramedStream<TcpStream>,
    session_id: u64,
    role: P2pRole,
    peer_addr: SocketAddr,
) {
    debug!(
        "Handling P2P relay connection for session #{}, role: {:?} from {}",
        session_id, role, peer_addr
    );

    if let Some((_, tx)) = state.pending_p2p_relays.remove(&session_id) {
        if framed
            .send(&HandshakeResponse {
                success: true,
                message: "OK".into(),
            })
            .await
            .is_ok()
        {
            let (raw_stream, leftover) = framed.into_parts();
            let _ = tx.send((raw_stream, leftover));
            debug!("P2P relay handed over for session #{}", session_id);
        }
    } else {
        let (tx, rx) = tokio::sync::oneshot::channel();
        state.pending_p2p_relays.insert(session_id, tx);

        if let Err(e) = framed
            .send(&HandshakeResponse {
                success: true,
                message: "Waiting for peer".into(),
            })
            .await
        {
            warn!("Failed to send relay handshake response: {}", e);
            state.pending_p2p_relays.remove(&session_id);
            return;
        }

        let (mut peer_stream, peer_leftover) = match tokio::time::timeout(Duration::from_secs(30), rx).await {
            Ok(Ok(pair)) => pair,
            _ => {
                warn!(
                    "Timeout waiting for second peer in P2P relay session #{}",
                    session_id
                );
                state.pending_p2p_relays.remove(&session_id);
                return;
            }
        };

        let (mut my_stream, my_leftover) = framed.into_parts();

        use tokio::io::AsyncWriteExt;
        if !peer_leftover.is_empty() {
            let _ = my_stream.write_all(&peer_leftover).await;
        }
        if !my_leftover.is_empty() {
            let _ = peer_stream.write_all(&my_leftover).await;
        }

        info!(
            "Bridging P2P relay stream for session #{} (peer: {})",
            session_id, peer_addr
        );
        let _ = tokio::io::copy_bidirectional(&mut my_stream, &mut peer_stream).await;
        info!("P2P relay stream for session #{} ended", session_id);
    }
}

/// Manage the persistent control channel loop for an authenticated client
async fn handle_control_channel(
    state: Arc<ServerState>,
    framed: FramedStream<TcpStream>,
    peer_addr: SocketAddr,
) {
    let session_id = state.alloc_session_id();
    let session_cancel = state.cancel_token.child_token();
    let (control_tx, mut control_rx) = mpsc::channel::<ControlMessage>(128);

    let session = Arc::new(ClientSession::new(
        session_id,
        control_tx,
        session_cancel.clone(),
    ));

    state.set_active_session(session.clone()).await;
    info!("Registered active client session #{}", session_id);

    let (mut writer, mut reader) = framed.split();

    // Writer task: sends control messages (e.g., StartTcpTunnel, Pong) to client
    let cancel_writer = session_cancel.clone();
    let writer_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel_writer.cancelled() => break,
                msg = control_rx.recv() => {
                    match msg {
                        Some(msg) => {
                            if let Err(e) = writer.send(&msg).await {
                                warn!("Failed to send control message: {}", e);
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    });

    // Reader task: processes control requests (e.g., RegisterPorts, Ping) from client
    let session_reader = session.clone();
    let state_reader = state.clone();
    let cancel_reader = session_cancel.clone();
    let reader_task = tokio::spawn(async move {
        loop {
            let next_msg = tokio::time::timeout(HEARTBEAT_TIMEOUT, reader.recv::<ControlMessage>());
            tokio::select! {
                _ = cancel_reader.cancelled() => break,
                res = next_msg => {
                    match res {
                        Ok(Ok(Some(msg))) => match msg {
                            ControlMessage::RegisterPorts(rules) => {
                                handle_register_ports(
                                    state_reader.clone(),
                                    session_reader.clone(),
                                    rules,
                                ).await;
                            }
                            ControlMessage::Ping { timestamp } => {
                                debug!("Received Ping from client session #{}, replying Pong", session_reader.id);
                                if let Err(e) = session_reader.send_control(ControlMessage::Pong { timestamp }).await {
                                    warn!("Failed to send Pong to client: {}", e);
                                    break;
                                }
                            }
                            ControlMessage::Pong { .. } => {}
                            ControlMessage::StartTcpTunnel { .. } => {}
                            ControlMessage::RegisterPortsResponse(_) => {}
                            ControlMessage::Notice { message } => {
                                info!("Notice from client: {}", message);
                            }
                            ControlMessage::RegisterP2pServices(rules) => {
                                let mut results = Vec::new();
                                for rule in rules {
                                    state_reader.p2p_services.insert(
                                        rule.name.clone(),
                                        P2pServiceEntry {
                                            name: rule.name.clone(),
                                            password: rule.password,
                                            session_id: session_reader.id,
                                            session: session_reader.clone(),
                                        },
                                    );
                                    info!(
                                        "Client session #{} registered P2P service '{}'",
                                        session_reader.id, rule.name
                                    );
                                    results.push(P2pServiceResult {
                                        name: rule.name,
                                        success: true,
                                        error: None,
                                    });
                                }
                                let _ = session_reader
                                    .send_control(ControlMessage::RegisterP2pServicesResponse(results))
                                    .await;
                            }
                            ControlMessage::P2pConnectRequest {
                                session_id,
                                service_name,
                                password,
                                local_addrs,
                            } => {
                                match state_reader.p2p_services.get(&service_name) {
                                    Some(entry) => {
                                        if !verify_token(&entry.password, &password) {
                                            warn!(
                                                "P2P authentication failed for service '{}' requested by session #{}",
                                                service_name, session_reader.id
                                            );
                                            let _ = session_reader
                                                .send_control(ControlMessage::P2pConnectResponse {
                                                    session_id,
                                                    success: false,
                                                    error: Some("Invalid service password".into()),
                                                })
                                                .await;
                                        } else {
                                            info!(
                                                "Visitor session #{} initiated P2P connection (session #{}) to service '{}' hosted by session #{}",
                                                session_reader.id, session_id, service_name, entry.session_id
                                            );
                                            let rendezvous = Arc::new(tokio::sync::Mutex::new(P2pRendezvousState {
                                                session_id,
                                                service_name: service_name.clone(),
                                                visitor_session: session_reader.clone(),
                                                provider_session: entry.session.clone(),
                                                visitor_local_addrs: local_addrs.clone(),
                                                provider_local_addrs: Vec::new(),
                                                visitor_public_addr: None,
                                                provider_public_addr: None,
                                                punch_notified: false,
                                            }));
                                            state_reader.p2p_rendezvous.insert(session_id, rendezvous);

                                            // Acknowledge visitor request
                                            let _ = session_reader
                                                .send_control(ControlMessage::P2pConnectResponse {
                                                    session_id,
                                                    success: true,
                                                    error: None,
                                                })
                                                .await;

                                            // Notify provider of incoming P2P request
                                            let _ = entry.session.send_control(ControlMessage::P2pIncomingRequest {
                                                session_id,
                                                service_name: service_name.clone(),
                                                visitor_local_addrs: local_addrs,
                                            }).await;
                                        }
                                    }
                                    None => {
                                        warn!(
                                            "P2P connection requested for non-existent service '{}' by session #{}",
                                            service_name, session_reader.id
                                        );
                                        let _ = session_reader
                                            .send_control(ControlMessage::P2pConnectResponse {
                                                session_id,
                                                success: false,
                                                error: Some(format!("P2P service '{}' not found", service_name)),
                                            })
                                            .await;
                                    }
                                }
                            }
                            ControlMessage::P2pFallbackToRelay { session_id } => {
                                if let Some(r_arc) = state_reader.p2p_rendezvous.get(&session_id) {
                                    let r = r_arc.lock().await;
                                    info!("Relay fallback requested for P2P session #{}", session_id);
                                    let _ = r.visitor_session.send_control(ControlMessage::P2pFallbackToRelay { session_id }).await;
                                    let _ = r.provider_session.send_control(ControlMessage::P2pFallbackToRelay { session_id }).await;
                                }
                            }
                            ControlMessage::RegisterP2pServicesResponse(_) => {}
                            ControlMessage::P2pConnectResponse { .. } => {}
                            ControlMessage::P2pIncomingRequest { .. } => {}
                            ControlMessage::P2pPunchInfo { .. } => {}
                        },
                        Ok(Ok(None)) => {
                            info!("Control connection closed by client session #{}", session_reader.id);
                            break;
                        }
                        Ok(Err(e)) => {
                            warn!("Control channel decode error from session #{}: {}", session_reader.id, e);
                            break;
                        }
                        Err(_) => {
                            warn!("Heartbeat timeout for client session #{}, dropping connection", session_reader.id);
                            break;
                        }
                    }
                }
            }
        }
    });

    tokio::select! {
        _ = writer_task => {},
        _ = reader_task => {},
        _ = session_cancel.cancelled() => {},
    }

    info!("Cleaning up client session #{} resources from {}", session_id, peer_addr);
    state.clear_session_if_match(session_id).await;
    session_cancel.cancel();
}

/// Dynamically bind remote TCP and UDP listening ports requested by the client
async fn handle_register_ports(
    state: Arc<ServerState>,
    session: Arc<ClientSession>,
    rules: Vec<PortMappingRule>,
) {
    info!(
        "Client session #{} requested registration of {} port mapping(s)",
        session.id,
        rules.len()
    );

    let mut results = Vec::new();

    for rule in rules {
        let mut success = true;
        let mut error_msg = None;

        // Bind TCP listener if requested
        if rule.protocol == Protocol::Tcp || rule.protocol == Protocol::Both {
            let bind_addr = format!("0.0.0.0:{}", rule.remote_port);
            match TcpListener::bind(&bind_addr).await {
                Ok(listener) => {
                    info!(
                        "Bound remote TCP listener on port {} for local port {}",
                        rule.remote_port, rule.local_port
                    );
                    let state_clone = state.clone();
                    let session_clone = session.clone();
                    let cancel_token = session.cancel_token.clone();
                    let remote_port = rule.remote_port;

                    tokio::spawn(async move {
                        loop {
                            tokio::select! {
                                _ = cancel_token.cancelled() => {
                                    debug!("TCP listener on port {} cancelled", remote_port);
                                    break;
                                }
                                res = listener.accept() => {
                                    match res {
                                        Ok((visitor_stream, visitor_addr)) => {
                                            let state = state_clone.clone();
                                            let session = session_clone.clone();
                                            tokio::spawn(async move {
                                                handle_visitor_tcp(
                                                    state,
                                                    session,
                                                    remote_port,
                                                    visitor_stream,
                                                    visitor_addr,
                                                )
                                                .await;
                                            });
                                        }
                                        Err(e) => {
                                            error!("Accept error on remote port {}: {}", remote_port, e);
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    });
                }
                Err(e) => {
                    error!(
                        "Failed to bind remote TCP port {}: {}",
                        rule.remote_port, e
                    );
                    success = false;
                    error_msg = Some(format!("TCP bind failed: {}", e));
                }
            }
        }

        // Bind UDP socket if requested
        if (rule.protocol == Protocol::Udp || rule.protocol == Protocol::Both) && success {
            let bind_addr = format!("0.0.0.0:{}", rule.remote_port);
            match UdpSocket::bind(&bind_addr).await {
                Ok(socket) => {
                    info!(
                        "Bound remote UDP socket on port {} for local port {}",
                        rule.remote_port, rule.local_port
                    );
                    let socket = Arc::new(socket);
                    session.udp_listeners.insert(rule.remote_port, socket.clone());
                    let session_clone = session.clone();
                    let cancel_token = session.cancel_token.clone();
                    let remote_port = rule.remote_port;

                    tokio::spawn(async move {
                        start_udp_listener(session_clone, remote_port, socket, cancel_token).await;
                    });
                }
                Err(e) => {
                    error!(
                        "Failed to bind remote UDP port {}: {}",
                        rule.remote_port, e
                    );
                    success = false;
                    error_msg = Some(format!("UDP bind failed: {}", e));
                }
            }
        }

        results.push(PortBindingResult {
            protocol: rule.protocol,
            remote_port: rule.remote_port,
            local_port: rule.local_port,
            success,
            error: error_msg,
        });
    }

    if let Err(e) = session
        .send_control(ControlMessage::RegisterPortsResponse(results))
        .await
    {
        warn!("Failed to send RegisterPortsResponse to client: {}", e);
    }
}
