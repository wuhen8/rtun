use std::sync::Arc;
use dashmap::DashMap;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, RwLock};
use tokio_util::sync::CancellationToken;

use crate::common::protocol::{ControlMessage, UdpPacket};

/// Encapsulates state for an active connected client
pub struct ClientSession {
    pub id: u64,
    pub control_tx: mpsc::Sender<ControlMessage>,
    pub udp_tx: Arc<RwLock<Option<mpsc::Sender<UdpPacket>>>>,
    pub udp_listeners: Arc<DashMap<u16, Arc<UdpSocket>>>,
    pub cancel_token: CancellationToken,
}

impl ClientSession {
    pub fn new(
        id: u64,
        control_tx: mpsc::Sender<ControlMessage>,
        cancel_token: CancellationToken,
    ) -> Self {
        Self {
            id,
            control_tx,
            udp_tx: Arc::new(RwLock::new(None)),
            udp_listeners: Arc::new(DashMap::new()),
            cancel_token,
        }
    }

    /// Send a control message to the client
    pub async fn send_control(&self, msg: ControlMessage) -> anyhow::Result<()> {
        self.control_tx
            .send(msg)
            .await
            .map_err(|_| anyhow::anyhow!("Control channel closed"))
    }

    /// Register the active UDP tunnel sender
    pub async fn set_udp_tx(&self, tx: mpsc::Sender<UdpPacket>) {
        let mut lock = self.udp_tx.write().await;
        *lock = Some(tx);
    }

    /// Forward a UDP packet from the public internet to the client over the UDP tunnel
    pub async fn send_udp_to_client(&self, packet: UdpPacket) -> bool {
        let guard = self.udp_tx.read().await;
        if let Some(ref tx) = *guard {
            tx.send(packet).await.is_ok()
        } else {
            false
        }
    }
}
