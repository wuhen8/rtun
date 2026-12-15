use std::net::SocketAddr;
use tokio::net::TcpStream;
use tracing::{debug, error, warn};

use crate::common::codec::FramedStream;
use crate::common::protocol::{HandshakeRequest, HandshakeResponse};

/// Connects to the local service and to the server data channel, then bridges them bidirectionally
pub async fn bridge_tcp_connection(
    server_addr: String,
    http_proxy: Option<String>,
    token: String,
    local_addr: SocketAddr,
    tunnel_id: u64,
) {
    debug!(
        "Initiating TCP bridge for tunnel #{} to local target {}",
        tunnel_id, local_addr
    );

    // 1. Connect to local service
    let mut local_stream = match TcpStream::connect(local_addr).await {
        Ok(s) => s,
        Err(e) => {
            error!("Failed to connect to local target {}: {}", local_addr, e);
            return;
        }
    };

    // 2. Connect to server (direct or via HTTP proxy)
    let server_stream = match crate::client::connector::connect_target(&server_addr, http_proxy.as_deref()).await {
        Ok(s) => s,
        Err(e) => {
            error!(
                "Failed to connect to server {} for tunnel #{}: {}",
                server_addr, tunnel_id, e
            );
            return;
        }
    };

    let mut framed = FramedStream::new(server_stream);

    // 3. Send ConnectData handshake
    let req = HandshakeRequest::ConnectData { token, tunnel_id };
    if let Err(e) = framed.send(&req).await {
        error!(
            "Failed to send ConnectData handshake for tunnel #{}: {}",
            tunnel_id, e
        );
        return;
    }

    // 4. Await HandshakeResponse
    match framed.recv::<HandshakeResponse>().await {
        Ok(Some(resp)) if resp.success => {
            debug!("Data tunnel #{} acknowledged by server", tunnel_id);
        }
        Ok(Some(resp)) => {
            warn!(
                "Data tunnel #{} rejected by server: {}",
                tunnel_id, resp.message
            );
            return;
        }
        Ok(None) => {
            warn!(
                "Server closed connection during handshake for tunnel #{}",
                tunnel_id
            );
            return;
        }
        Err(e) => {
            error!("Handshake error for tunnel #{}: {}", tunnel_id, e);
            return;
        }
    }

    // 5. Unpack raw TcpStream and bridge bidirectionally
    let (mut server_stream, leftover_buf) = framed.into_parts();
    if !leftover_buf.is_empty() {
        use tokio::io::AsyncWriteExt;
        if let Err(e) = local_stream.write_all(&leftover_buf).await {
            error!("Failed to flush leftover buffer to local stream: {}", e);
            return;
        }
    }

    match tokio::io::copy_bidirectional(&mut local_stream, &mut server_stream).await {
        Ok((from_local, from_server)) => {
            debug!(
                "TCP bridge for tunnel #{} ended: local->server {} bytes, server->local {} bytes",
                tunnel_id, from_local, from_server
            );
        }
        Err(e) => {
            debug!("TCP bridge for tunnel #{} ended with error: {}", tunnel_id, e);
        }
    }
}
