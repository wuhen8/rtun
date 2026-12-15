use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tracing::{debug, error, info, warn};

use crate::common::protocol::ControlMessage;
use crate::server::session::ClientSession;
use crate::server::state::ServerState;

/// Bridge an external visitor connection to an intranet service via an on-demand data channel
pub async fn handle_visitor_tcp(
    state: Arc<ServerState>,
    session: Arc<ClientSession>,
    remote_port: u16,
    mut visitor_stream: TcpStream,
    visitor_addr: SocketAddr,
) {
    let tunnel_id = state.alloc_tunnel_id();
    debug!(
        "Accepted visitor from {} on remote port {}, allocated tunnel #{}",
        visitor_addr, remote_port, tunnel_id
    );

    let (tx, rx) = oneshot::channel();
    state.pending_tcp_tunnels.insert(tunnel_id, tx);

    // Notify client via persistent control connection
    let msg = ControlMessage::StartTcpTunnel {
        tunnel_id,
        remote_port,
    };
    if let Err(e) = session.send_control(msg).await {
        error!(
            "Failed to notify client for TCP tunnel #{}: {}",
            tunnel_id, e
        );
        state.pending_tcp_tunnels.remove(&tunnel_id);
        return;
    }

    // Await client data channel connection with timeout
    let (mut client_stream, leftover_buf) = match tokio::time::timeout(Duration::from_secs(10), rx).await {
        Ok(Ok(pair)) => pair,
        Ok(Err(_)) => {
            warn!("Client tunnel channel dropped for tunnel #{}", tunnel_id);
            state.pending_tcp_tunnels.remove(&tunnel_id);
            return;
        }
        Err(_) => {
            warn!(
                "Timeout waiting for client data connection for tunnel #{}",
                tunnel_id
            );
            state.pending_tcp_tunnels.remove(&tunnel_id);
            return;
        }
    };

    if !leftover_buf.is_empty() {
        use tokio::io::AsyncWriteExt;
        if let Err(e) = visitor_stream.write_all(&leftover_buf).await {
            error!("Failed to flush leftover buffer to visitor stream: {}", e);
            return;
        }
    }

    debug!(
        "Bridging TCP stream for tunnel #{} (visitor: {})",
        tunnel_id, visitor_addr
    );

    // Bidirectional raw stream copy with zero overhead
    match tokio::io::copy_bidirectional(&mut visitor_stream, &mut client_stream).await {
        Ok((from_visitor, from_client)) => {
            info!(
                "TCP tunnel #{} closed normally: visitor->client {} bytes, client->visitor {} bytes",
                tunnel_id, from_visitor, from_client
            );
        }
        Err(e) => {
            debug!("TCP tunnel #{} finished with error: {}", tunnel_id, e);
        }
    }
}
