use serde::{Deserialize, Serialize};
use std::fmt;
use std::net::SocketAddr;

/// Supported transport protocols for port mapping
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Protocol {
    Tcp,
    Udp,
    Both,
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Protocol::Tcp => write!(f, "TCP"),
            Protocol::Udp => write!(f, "UDP"),
            Protocol::Both => write!(f, "TCP+UDP"),
        }
    }
}

/// Role of a peer in a P2P connection session
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum P2pRole {
    Provider,
    Visitor,
}

impl fmt::Display for P2pRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            P2pRole::Provider => write!(f, "Provider"),
            P2pRole::Visitor => write!(f, "Visitor"),
        }
    }
}

/// Initial handshake message sent upon connecting to the server main port
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum HandshakeRequest {
    /// Client requests to establish the persistent control channel
    Control {
        token: String,
        version: String,
    },
    /// Client connects back to bridge an on-demand TCP data tunnel
    ConnectData {
        token: String,
        tunnel_id: u64,
    },
    /// Client connects to establish the persistent UDP tunnel
    ConnectUdpTunnel {
        token: String,
    },
    /// Client connects to bridge a P2P relay fallback connection (when direct punch fails)
    ConnectP2pRelay {
        token: String,
        session_id: u64,
        role: P2pRole,
    },
}

/// Handshake acknowledgment returned by the server
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct HandshakeResponse {
    pub success: bool,
    pub message: String,
}

/// Single port mapping configuration rule
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct PortMappingRule {
    pub protocol: Protocol,
    pub remote_port: u16,
    pub local_port: u16,
}

/// P2P service registration rule provided by a provider client
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct P2pServiceRule {
    pub name: String,
    pub password: String,
}

/// Result of registering a P2P service on the server
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct P2pServiceResult {
    pub name: String,
    pub success: bool,
    pub error: Option<String>,
}

/// Result of binding a remote port on the server
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct PortBindingResult {
    pub protocol: Protocol,
    pub remote_port: u16,
    pub local_port: u16,
    pub success: bool,
    pub error: Option<String>,
}

/// Messages exchanged across the persistent control channel
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum ControlMessage {
    /// Client registers port mappings
    RegisterPorts(Vec<PortMappingRule>),
    /// Server acknowledges port mappings
    RegisterPortsResponse(Vec<PortBindingResult>),
    /// Server notifies client to establish a TCP tunnel for an incoming connection
    StartTcpTunnel {
        tunnel_id: u64,
        remote_port: u16,
    },
    /// Heartbeat ping from client
    Ping {
        timestamp: u64,
    },
    /// Heartbeat pong from server
    Pong {
        timestamp: u64,
    },
    /// General notification or warning
    Notice {
        message: String,
    },

    // =========================================================================
    // P2P Signaling Messages
    // =========================================================================
    /// Provider registers one or more P2P services
    RegisterP2pServices(Vec<P2pServiceRule>),
    /// Server acknowledges P2P service registration
    RegisterP2pServicesResponse(Vec<P2pServiceResult>),

    /// Visitor client requests to connect to a named P2P service
    P2pConnectRequest {
        session_id: u64,
        service_name: String,
        password: String,
        local_addrs: Vec<SocketAddr>,
    },
    /// Server responds to Visitor client with connection status
    P2pConnectResponse {
        session_id: u64,
        success: bool,
        error: Option<String>,
    },

    /// Server instructs Provider client that an authorized visitor is connecting
    P2pIncomingRequest {
        session_id: u64,
        service_name: String,
        visitor_local_addrs: Vec<SocketAddr>,
    },

    /// Server delivers rendezvous punch coordinates to both Visitor and Provider
    P2pPunchInfo {
        session_id: u64,
        peer_public_addr: SocketAddr,
        peer_local_addrs: Vec<SocketAddr>,
        role: P2pRole,
    },

    /// Server informs peers to fallback to server relay when UDP punch fails
    P2pFallbackToRelay {
        session_id: u64,
    },
}

/// UDP datagram structure multiplexed across the UDP tunnel
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct UdpPacket {
    /// Server-side remote port where packet was received or should be sent from
    pub remote_port: u16,
    /// External client's socket address
    pub peer_addr: SocketAddr,
    /// Raw payload bytes
    pub data: Vec<u8>,
}

/// Magic header prefix for P2P UDP control datagrams: "RTP2"
pub const P2P_UDP_MAGIC: [u8; 4] = [0x52, 0x54, 0x50, 0x32];

/// UDP datagram messages used for STUN discovery and direct P2P hole punching
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum P2pUdpMessage {
    /// Sent to server UDP port to discover mapped public address (STUN probe)
    StunProbe {
        session_id: u64,
        role: P2pRole,
        local_addrs: Vec<SocketAddr>,
    },
    /// Server replies to client with client's mapped public address
    StunResponse {
        session_id: u64,
        mapped_addr: SocketAddr,
    },
    /// Direct UDP punch packet sent between Provider and Visitor
    Punch {
        session_id: u64,
        role: P2pRole,
        nonce: u64,
    },
    /// Direct UDP punch ACK confirming hole punch succeeded
    PunchAck {
        session_id: u64,
        role: P2pRole,
        nonce: u64,
    },
}

impl P2pUdpMessage {
    /// Serialize message with P2P_UDP_MAGIC prefix
    pub fn to_bytes(&self) -> Result<Vec<u8>, bincode::Error> {
        let payload = bincode::serialize(self)?;
        let mut buf = Vec::with_capacity(4 + payload.len());
        buf.extend_from_slice(&P2P_UDP_MAGIC);
        buf.extend_from_slice(&payload);
        Ok(buf)
    }

    /// Try parsing a datagram starting with P2P_UDP_MAGIC
    pub fn from_bytes(data: &[u8]) -> Option<Self> {
        if data.len() < 4 || data[0..4] != P2P_UDP_MAGIC {
            return None;
        }
        bincode::deserialize(&data[4..]).ok()
    }
}
