use portable_atomic::AtomicU64;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use dashmap::DashMap;
use tokio::net::TcpStream;
use tokio::sync::{oneshot, Mutex, RwLock};
use tokio_util::sync::CancellationToken;
use tracing::info;

use crate::common::protocol::{ControlMessage, P2pRole};
use crate::server::session::ClientSession;

/// Registered P2P service provider metadata
#[derive(Clone)]
pub struct P2pServiceEntry {
    pub name: String,
    pub password: String,
    pub session_id: u64,
    pub session: Arc<ClientSession>,
}

/// State tracking rendezvous and STUN hole punch exchange between two peers
pub struct P2pRendezvousState {
    pub session_id: u64,
    pub service_name: String,
    pub visitor_session: Arc<ClientSession>,
    pub provider_session: Arc<ClientSession>,
    pub visitor_local_addrs: Vec<SocketAddr>,
    pub provider_local_addrs: Vec<SocketAddr>,
    pub visitor_public_addr: Option<SocketAddr>,
    pub provider_public_addr: Option<SocketAddr>,
    pub punch_notified: bool,
}

/// Shared server state
pub struct ServerState {
    pub token: String,
    pub pending_tcp_tunnels: Arc<DashMap<u64, oneshot::Sender<(TcpStream, bytes::BytesMut)>>>,
    pub active_session: Arc<RwLock<Option<Arc<ClientSession>>>>,
    pub sessions: Arc<DashMap<u64, Arc<ClientSession>>>,
    pub p2p_services: Arc<DashMap<String, P2pServiceEntry>>,
    pub p2p_rendezvous: Arc<DashMap<u64, Arc<Mutex<P2pRendezvousState>>>>,
    pub pending_p2p_relays: Arc<DashMap<u64, oneshot::Sender<(TcpStream, bytes::BytesMut)>>>,
    pub next_tunnel_id: AtomicU64,
    pub next_session_id: AtomicU64,
    pub cancel_token: CancellationToken,
}

impl ServerState {
    pub fn new(token: String, cancel_token: CancellationToken) -> Self {
        Self {
            token,
            pending_tcp_tunnels: Arc::new(DashMap::new()),
            active_session: Arc::new(RwLock::new(None)),
            sessions: Arc::new(DashMap::new()),
            p2p_services: Arc::new(DashMap::new()),
            p2p_rendezvous: Arc::new(DashMap::new()),
            pending_p2p_relays: Arc::new(DashMap::new()),
            next_tunnel_id: AtomicU64::new(1),
            next_session_id: AtomicU64::new(1),
            cancel_token,
        }
    }

    pub fn alloc_tunnel_id(&self) -> u64 {
        self.next_tunnel_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn alloc_session_id(&self) -> u64 {
        self.next_session_id.fetch_add(1, Ordering::Relaxed)
    }

    pub async fn register_session(&self, session: Arc<ClientSession>) {
        self.sessions.insert(session.id, session.clone());
        let mut guard = self.active_session.write().await;
        // Keep active_session pointing to the most recently registered session for single-client backwards compatibility
        let _ = guard.replace(session);
    }

    pub async fn set_active_session(&self, session: Arc<ClientSession>) {
        self.register_session(session).await;
    }

    pub async fn get_active_session(&self) -> Option<Arc<ClientSession>> {
        let guard = self.active_session.read().await;
        guard.clone()
    }

    pub async fn clear_session_if_match(&self, session_id: u64) {
        if let Some((_, session)) = self.sessions.remove(&session_id) {
            info!("Client session #{} removed from session map", session_id);
            session.cancel_token.cancel();
        }

        // Clean up any P2P services registered by this session
        self.p2p_services.retain(|name, entry| {
            if entry.session_id == session_id {
                info!("Unregistered P2P service '{}' from session #{}", name, session_id);
                false
            } else {
                true
            }
        });

        // Clean up any active rendezvous referencing this session
        self.p2p_rendezvous.retain(|_, r| {
            if let Ok(guard) = r.try_lock() {
                guard.visitor_session.id != session_id && guard.provider_session.id != session_id
            } else {
                true
            }
        });

        let mut guard = self.active_session.write().await;
        if let Some(ref curr) = *guard {
            if curr.id == session_id {
                let _ = guard.take();
            }
        }
    }

    /// Try to trigger punch notification if both peer endpoints have reported in
    pub async fn try_notify_punch(rendezvous_arc: &Arc<Mutex<P2pRendezvousState>>) -> bool {
        let mut r = rendezvous_arc.lock().await;
        if r.punch_notified {
            return false;
        }

        if let (Some(v_pub), Some(p_pub)) = (r.visitor_public_addr, r.provider_public_addr) {
            r.punch_notified = true;
            info!(
                "P2P rendezvous for session #{}: Visitor={:?}, Provider={:?}. Sending punch instructions.",
                r.session_id, v_pub, p_pub
            );

            // Inform Visitor about Provider's endpoints
            let _ = r.visitor_session.send_control(ControlMessage::P2pPunchInfo {
                session_id: r.session_id,
                peer_public_addr: p_pub,
                peer_local_addrs: r.provider_local_addrs.clone(),
                role: P2pRole::Visitor,
            }).await;

            // Inform Provider about Visitor's endpoints
            let _ = r.provider_session.send_control(ControlMessage::P2pPunchInfo {
                session_id: r.session_id,
                peer_public_addr: v_pub,
                peer_local_addrs: r.visitor_local_addrs.clone(),
                role: P2pRole::Provider,
            }).await;

            return true;
        }

        false
    }
}
