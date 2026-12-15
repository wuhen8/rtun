use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::client::config::ClientConfig;
use crate::client::p2p::{handle_provider_incoming, P2pContext, P2pSessionEvent};
use crate::client::tcp_bridge::bridge_tcp_connection;
use crate::client::udp_bridge::run_udp_tunnel;
use crate::common::codec::FramedStream;
use crate::common::protocol::{
    ControlMessage, HandshakeRequest, HandshakeResponse, P2pServiceRule, Protocol,
};
use crate::common::utils::current_epoch_millis;

const CONTROL_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(45);

/// Establish persistent control session with the server
pub async fn run_control_session(
    config: &ClientConfig,
    cancel_token: CancellationToken,
) -> anyhow::Result<()> {
    // Resolve local host
    let local_host_ip = crate::common::utils::resolve_local_host(&config.local_host).await?;

    info!(
        "Connecting to rtun server at {}{}...",
        config.server_addr,
        if let Some(ref p) = config.http_proxy {
            format!(" (via HTTP proxy '{}')", p)
        } else {
            String::new()
        }
    );
    let stream = crate::client::connector::connect_target(&config.server_addr, config.http_proxy.as_deref()).await?;
    let mut framed = FramedStream::new(stream);

    // 1. Initial Handshake & Authentication
    let req = HandshakeRequest::Control {
        token: config.token.clone(),
        version: "0.1.0".to_string(),
    };
    framed.send(&req).await?;

    match framed.recv::<HandshakeResponse>().await? {
        Some(resp) if resp.success => {
            info!("Successfully authenticated with rtun server");
        }
        Some(resp) => {
            return Err(anyhow::anyhow!("Server authentication rejected: {}", resp.message));
        }
        None => {
            return Err(anyhow::anyhow!("Server closed connection during authentication"));
        }
    }

    let session_cancel = cancel_token.child_token();

    // 2. Start UDP tunnel worker if UDP mappings exist
    let mut udp_mappings = HashMap::new();
    let mut tcp_mappings = HashMap::new();

    for rule in &config.mappings {
        if rule.protocol == Protocol::Udp || rule.protocol == Protocol::Both {
            udp_mappings.insert(rule.remote_port, rule.local_port);
        }
        if rule.protocol == Protocol::Tcp || rule.protocol == Protocol::Both {
            tcp_mappings.insert(rule.remote_port, rule.local_port);
        }
    }

    if !udp_mappings.is_empty() {
        let server_addr = config.server_addr.clone();
        let http_proxy = config.http_proxy.clone();
        let token = config.token.clone();
        let local_host = local_host_ip;
        let udp_cancel = session_cancel.child_token();

        tokio::spawn(async move {
            if let Err(e) = run_udp_tunnel(server_addr, http_proxy, token, local_host, udp_mappings, udp_cancel).await {
                warn!("UDP tunnel encountered error: {}", e);
            }
        });
    }

    // 3. Register port mappings and P2P services with server
    let (control_tx, mut control_rx) = mpsc::channel::<ControlMessage>(128);
    let (mut writer, mut reader) = framed.split();

    // Send RegisterPorts request if mappings exist
    if !config.mappings.is_empty() {
        writer
            .send(&ControlMessage::RegisterPorts(config.mappings.clone()))
            .await?;
    }

    // Send RegisterP2pServices request if P2P services are configured
    if !config.p2p_services.is_empty() {
        let p2p_rules: Vec<P2pServiceRule> = config
            .p2p_services
            .iter()
            .map(|s| P2pServiceRule {
                name: s.name.clone(),
                password: s.password.clone(),
            })
            .collect();
        writer
            .send(&ControlMessage::RegisterP2pServices(p2p_rules))
            .await?;
    }

    // Initialize P2P context
    let p2p_ctx = P2pContext::new(
        config.server_addr.clone(),
        config.http_proxy.clone(),
        config.token.clone(),
        control_tx.clone(),
    );

    // Start P2P visitor listeners
    for visitor in &config.p2p_visitors {
        let v_name = visitor.name.clone();
        let v_host = visitor.bind_host.clone();
        let v_port = visitor.bind_port;
        let v_pwd = visitor.password.clone();
        let v_fallback = visitor.fallback_to_relay;
        let v_ctx = p2p_ctx.clone();
        let v_cancel = session_cancel.child_token();

        tokio::spawn(async move {
            if let Err(e) = crate::client::p2p::start_p2p_visitor(
                v_name, v_host, v_port, v_pwd, v_fallback, v_ctx, v_cancel,
            )
            .await
            {
                error!("P2P visitor listener error: {}", e);
            }
        });
    }

    // Setup map of local targets for P2P service provider
    let services_map = Arc::new(
        config
            .p2p_services
            .iter()
            .map(|s| (s.name.clone(), (s.local_target, s.fallback_to_relay)))
            .collect::<HashMap<_, _>>(),
    );

    // Task A: Write control messages to server
    let cancel_writer = session_cancel.clone();
    let write_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel_writer.cancelled() => break,
                msg = control_rx.recv() => {
                    match msg {
                        Some(m) => {
                            if let Err(e) = writer.send(&m).await {
                                warn!("Failed to write control message: {}", e);
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    });

    // Task B: Heartbeat ping generator
    let cancel_ping = session_cancel.clone();
    let ping_tx = control_tx.clone();
    let heartbeat_interval = config.heartbeat_interval;
    let ping_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(heartbeat_interval);
        // Skip first immediate tick
        interval.tick().await;
        loop {
            tokio::select! {
                _ = cancel_ping.cancelled() => break,
                _ = interval.tick() => {
                    let ts = current_epoch_millis();
                    debug!("Sending heartbeat Ping (ts: {})", ts);
                    if ping_tx.send(ControlMessage::Ping { timestamp: ts }).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    // Task C: Main control message receiver
    let cancel_reader = session_cancel.clone();
    let server_addr = config.server_addr.clone();
    let http_proxy = config.http_proxy.clone();
    let token = config.token.clone();
    let local_host = local_host_ip;
    let p2p_ctx_reader = p2p_ctx.clone();

    let read_task = tokio::spawn(async move {
        loop {
            let next_msg = tokio::time::timeout(CONTROL_HEARTBEAT_TIMEOUT, reader.recv::<ControlMessage>());
            tokio::select! {
                _ = cancel_reader.cancelled() => break,
                res = next_msg => {
                    match res {
                        Ok(Ok(Some(msg))) => match msg {
                            ControlMessage::RegisterPortsResponse(results) => {
                                info!("================== Port Mapping Summary ==================");
                                for res in results {
                                    if res.success {
                                        info!(
                                            "  [OK]   Remote {:>5}  -->  Local {:>5}  [{:^7}]",
                                             res.remote_port, res.local_port, res.protocol
                                        );
                                    } else {
                                        error!(
                                            "  [FAIL] Remote {:>5}  -->  Local {:>5}  [{:^7}]: {}",
                                            res.remote_port,
                                            res.local_port,
                                            res.protocol,
                                            res.error.unwrap_or_else(|| "Unknown error".into())
                                        );
                                    }
                                }
                                info!("==========================================================");
                            }
                            ControlMessage::RegisterP2pServicesResponse(results) => {
                                info!("================== P2P Service Summary ==================");
                                for res in results {
                                    if res.success {
                                        info!("  [OK]   P2P Service '{}' registered successfully", res.name);
                                    } else {
                                        error!(
                                            "  [FAIL] P2P Service '{}': {}",
                                            res.name,
                                            res.error.unwrap_or_else(|| "Unknown error".into())
                                        );
                                    }
                                }
                                info!("=========================================================");
                            }
                            ControlMessage::StartTcpTunnel { tunnel_id, remote_port } => {
                                let local_port = match tcp_mappings.get(&remote_port) {
                                    Some(p) => *p,
                                    None => {
                                        error!("Received StartTcpTunnel for unmapped remote port {}", remote_port);
                                        continue;
                                    }
                                };
                                let local_addr = SocketAddr::new(local_host, local_port);
                                let token = token.clone();
                                let s_addr = server_addr.clone();
                                let h_proxy = http_proxy.clone();
                                tokio::spawn(async move {
                                    bridge_tcp_connection(s_addr, h_proxy, token, local_addr, tunnel_id).await;
                                });
                            }
                            ControlMessage::P2pConnectResponse { session_id, success, error } => {
                                p2p_ctx_reader.dispatch_event(session_id, P2pSessionEvent::ConnectResponse { success, error });
                            }
                            ControlMessage::P2pPunchInfo { session_id, peer_public_addr, peer_local_addrs, .. } => {
                                p2p_ctx_reader.dispatch_event(session_id, P2pSessionEvent::PunchInfo { peer_public_addr, peer_local_addrs });
                            }
                            ControlMessage::P2pFallbackToRelay { session_id } => {
                                p2p_ctx_reader.dispatch_event(session_id, P2pSessionEvent::FallbackToRelay);
                            }
                            ControlMessage::P2pIncomingRequest { session_id, service_name, visitor_local_addrs } => {
                                let ctx = p2p_ctx_reader.clone();
                                let s_map = services_map.clone();
                                tokio::spawn(async move {
                                    handle_provider_incoming(session_id, service_name, visitor_local_addrs, ctx, s_map).await;
                                });
                            }
                            ControlMessage::Pong { timestamp } => {
                                let now = current_epoch_millis();
                                let rtt = now.saturating_sub(timestamp);
                                debug!("Received Pong from server (RTT: {}ms)", rtt);
                            }
                            ControlMessage::Notice { message } => {
                                info!("Server notice: {}", message);
                            }
                            ControlMessage::RegisterPorts(_) => {}
                            ControlMessage::RegisterP2pServices(_) => {}
                            ControlMessage::P2pConnectRequest { .. } => {}
                            ControlMessage::Ping { .. } => {}
                        },
                        Ok(Ok(None)) => {
                            info!("Control connection closed by server");
                            break;
                        }
                        Ok(Err(e)) => {
                            warn!("Control channel read error: {}", e);
                            break;
                        }
                        Err(_) => {
                            warn!("Control channel heartbeat timeout (no response from server)");
                            break;
                        }
                    }
                }
            }
        }
    });

    tokio::select! {
        _ = write_task => {},
        _ = ping_task => {},
        _ = read_task => {},
        _ = cancel_token.cancelled() => {},
    }

    session_cancel.cancel();
    Ok(())
}
