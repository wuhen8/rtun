use std::sync::Arc;
use tokio::net::{TcpStream, UdpSocket};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::common::codec::FramedStream;
use crate::common::protocol::UdpPacket;
use crate::server::session::ClientSession;

/// Listen on an external UDP remote port and send incoming datagrams over the client's UDP tunnel
pub async fn start_udp_listener(
    session: Arc<ClientSession>,
    remote_port: u16,
    socket: Arc<UdpSocket>,
    cancel_token: CancellationToken,
) {
    info!("Started UDP listener on remote port {}", remote_port);
    let mut buf = vec![0u8; 65535];
    loop {
        tokio::select! {
            _ = cancel_token.cancelled() => {
                debug!("UDP listener on port {} shutting down", remote_port);
                break;
            }
            res = socket.recv_from(&mut buf) => {
                match res {
                    Ok((n, peer_addr)) => {
                        let packet = UdpPacket {
                            remote_port,
                            peer_addr,
                            data: buf[..n].to_vec(),
                        };
                        if !session.send_udp_to_client(packet).await {
                            debug!(
                                "Dropped UDP packet on port {}: client UDP tunnel not ready or channel full",
                                remote_port
                            );
                        }
                    }
                    Err(e) => {
                        error!("UDP recv_from error on port {}: {}", remote_port, e);
                        break;
                    }
                }
            }
        }
    }
}

/// Handle the persistent UDP tunnel TCP connection with the client
pub async fn handle_udp_tunnel(
    session: Arc<ClientSession>,
    stream: TcpStream,
    cancel_token: CancellationToken,
) {
    let framed = FramedStream::new(stream);
    let (mut writer, mut reader) = framed.split();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<UdpPacket>(2048);

    session.set_udp_tx(tx).await;
    info!("Client session #{} UDP tunnel connected", session.id);

    // Forward packets arriving from public internet to client via UDP tunnel
    let cancel_writer = cancel_token.clone();
    let write_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel_writer.cancelled() => break,
                pkt = rx.recv() => {
                    match pkt {
                        Some(packet) => {
                            if let Err(e) = writer.send(&packet).await {
                                warn!("Failed to send UDP packet through tunnel: {}", e);
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    });

    // Forward return packets from client over UDP tunnel back to external client
    let session_reader = session.clone();
    let cancel_reader = cancel_token.clone();
    let read_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel_reader.cancelled() => break,
                res = reader.recv::<UdpPacket>() => {
                    match res {
                        Ok(Some(packet)) => {
                            if let Some(socket) = session_reader.udp_listeners.get(&packet.remote_port) {
                                if let Err(e) = socket.send_to(&packet.data, packet.peer_addr).await {
                                    debug!("Failed to send UDP reply to {}: {}", packet.peer_addr, e);
                                }
                            } else {
                                warn!("Received UDP return packet for unmapped port {}", packet.remote_port);
                            }
                        }
                        Ok(None) => {
                            debug!("UDP tunnel stream ended by client");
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

    tokio::select! {
        _ = write_task => {},
        _ = read_task => {},
        _ = cancel_token.cancelled() => {},
    }
    info!("Client session #{} UDP tunnel disconnected", session.id);
}
