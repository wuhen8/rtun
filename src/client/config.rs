use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;
use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};

use crate::common::protocol::PortMappingRule;
use crate::common::utils::{parse_port_ranges, parse_protocol};

/// Proxy mapping block configured in YAML
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxyConfig {
    #[serde(default)]
    pub name: Option<String>,

    #[serde(default = "default_protocol")]
    pub protocol: String,

    #[serde(deserialize_with = "deserialize_string_or_number")]
    pub remote_ports: String,

    #[serde(deserialize_with = "deserialize_string_or_number")]
    pub local_ports: String,

    #[serde(default)]
    pub local_host: Option<String>,
}

fn default_protocol() -> String {
    "both".to_string()
}

/// Helper to deserialize either a string (e.g. "8000-8010" or "80") or a raw number (e.g. 8080)
fn deserialize_string_or_number<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrNumber {
        String(String),
        Number(u64),
    }

    match StringOrNumber::deserialize(deserializer)? {
        StringOrNumber::String(s) => Ok(s),
        StringOrNumber::Number(n) => Ok(n.to_string()),
    }
}

/// P2P service provider configuration in YAML
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct P2pServiceConfigFile {
    pub name: String,
    pub local_port: u16,
    #[serde(default)]
    pub local_host: Option<String>,
    pub password: String,
    #[serde(default = "default_true")]
    pub fallback_to_relay: bool,
}

/// P2P visitor configuration in YAML
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct P2pVisitorConfigFile {
    pub name: String,
    pub bind_port: u16,
    #[serde(default = "default_local_host")]
    pub bind_host: String,
    pub password: String,
    #[serde(default = "default_true")]
    pub fallback_to_relay: bool,
}

fn default_true() -> bool {
    true
}

/// Optional nested `client:` section in client.yaml
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ClientSection {
    pub server_addr: Option<String>,
    pub http_proxy: Option<String>,
    pub token: Option<String>,
    pub local_host: Option<String>,
    pub heartbeat_secs: Option<u64>,
    pub log_level: Option<String>,
}

/// Client configuration structure represented in YAML
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientFileConfig {
    #[serde(default)]
    pub client: Option<ClientSection>,

    #[serde(default = "default_server_addr")]
    pub server_addr: String,

    #[serde(default)]
    pub http_proxy: Option<String>,

    #[serde(default = "default_token")]
    pub token: String,

    #[serde(default = "default_local_host")]
    pub local_host: String,

    #[serde(default = "default_heartbeat_secs")]
    pub heartbeat_secs: u64,

    #[serde(default = "default_log_level")]
    pub log_level: String,

    #[serde(default)]
    pub proxies: Vec<ProxyConfig>,

    #[serde(default)]
    pub p2p_services: Vec<P2pServiceConfigFile>,

    #[serde(default)]
    pub p2p_visitors: Vec<P2pVisitorConfigFile>,
}

fn default_server_addr() -> String {
    "127.0.0.1:7000".to_string()
}

fn default_token() -> String {
    "rtun-secret-token".to_string()
}

fn default_local_host() -> String {
    "127.0.0.1".to_string()
}

fn default_heartbeat_secs() -> u64 {
    15
}

fn default_log_level() -> String {
    "info".to_string()
}

impl Default for ClientFileConfig {
    fn default() -> Self {
        Self {
            client: None,
            server_addr: default_server_addr(),
            http_proxy: None,
            token: default_token(),
            local_host: default_local_host(),
            heartbeat_secs: default_heartbeat_secs(),
            log_level: default_log_level(),
            proxies: Vec::new(),
            p2p_services: Vec::new(),
            p2p_visitors: Vec::new(),
        }
    }
}

/// Resolved runtime P2P service provider config
#[derive(Debug, Clone)]
pub struct P2pServiceRuntime {
    pub name: String,
    pub local_target: SocketAddr,
    pub password: String,
    pub fallback_to_relay: bool,
}

/// Resolved runtime P2P visitor config
#[derive(Debug, Clone)]
pub struct P2pVisitorRuntime {
    pub name: String,
    pub bind_host: String,
    pub bind_port: u16,
    pub password: String,
    pub fallback_to_relay: bool,
}

/// Runtime client configuration
#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub server_addr: String,
    pub http_proxy: Option<String>,
    pub token: String,
    pub local_host: String,
    pub mappings: Vec<PortMappingRule>,
    pub p2p_services: Vec<P2pServiceRuntime>,
    pub p2p_visitors: Vec<P2pVisitorRuntime>,
    pub heartbeat_interval: Duration,
    pub log_level: String,
}

impl ClientFileConfig {
    /// Load client configuration from a YAML file
    pub fn load_from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let content = std::fs::read_to_string(&path)
            .with_context(|| format!("Failed to read client config file '{}'", path.as_ref().display()))?;
        let mut config: ClientFileConfig = serde_yaml::from_str(&content)
            .with_context(|| format!("Failed to parse YAML configuration in '{}'", path.as_ref().display()))?;

        // Merge nested `client:` section if specified
        if let Some(c) = config.client.take() {
            if let Some(s) = c.server_addr {
                config.server_addr = s;
            }
            if let Some(p) = c.http_proxy {
                config.http_proxy = Some(p);
            }
            if let Some(t) = c.token {
                config.token = t;
            }
            if let Some(h) = c.local_host {
                config.local_host = h;
            }
            if let Some(hb) = c.heartbeat_secs {
                config.heartbeat_secs = hb;
            }
            if let Some(l) = c.log_level {
                config.log_level = l;
            }
        }

        Ok(config)
    }

    /// Resolve proxy blocks into runtime port mapping rules
    pub fn resolve_mappings(&self) -> Result<Vec<PortMappingRule>> {
        let mut rules = Vec::new();

        for (idx, proxy) in self.proxies.iter().enumerate() {
            let default_label = format!("proxy-{}", idx + 1);
            let label = proxy.name.as_deref().unwrap_or(&default_label);
            let proto = parse_protocol(&proxy.protocol)
                .with_context(|| format!("In proxy '{}': invalid protocol '{}'", label, proxy.protocol))?;

            let remote_ports = parse_port_ranges(&proxy.remote_ports)
                .with_context(|| format!("In proxy '{}': invalid remote_ports '{}'", label, proxy.remote_ports))?;
            let local_ports = parse_port_ranges(&proxy.local_ports)
                .with_context(|| format!("In proxy '{}': invalid local_ports '{}'", label, proxy.local_ports))?;

            if remote_ports.len() != local_ports.len() {
                return Err(anyhow!(
                    "In proxy '{}': count of remote ports ({}) does not match count of local ports ({})",
                    label,
                    remote_ports.len(),
                    local_ports.len()
                ));
            }

            for (r, l) in remote_ports.into_iter().zip(local_ports.into_iter()) {
                rules.push(PortMappingRule {
                    protocol: proto,
                    remote_port: r,
                    local_port: l,
                });
            }
        }

        Ok(rules)
    }

    /// Convert into runtime ClientConfig
    pub async fn into_runtime_config(self) -> Result<ClientConfig> {
        let mappings = self.resolve_mappings()?;
        // Resolve HTTP proxy: explicitly set in config, or fall back to standard environment variables
        let http_proxy = self.http_proxy.or_else(|| {
            std::env::var("HTTP_PROXY")
                .or_else(|_| std::env::var("http_proxy"))
                .or_else(|_| std::env::var("ALL_PROXY"))
                .or_else(|_| std::env::var("all_proxy"))
                .ok()
        });

        // Resolve P2P services
        let mut p2p_services = Vec::new();
        for s in self.p2p_services {
            let host_str = s.local_host.as_deref().unwrap_or(&self.local_host);
            let ip = crate::common::utils::resolve_local_host(host_str).await?;
            let local_target = SocketAddr::new(ip, s.local_port);
            p2p_services.push(P2pServiceRuntime {
                name: s.name,
                local_target,
                password: s.password,
                fallback_to_relay: s.fallback_to_relay,
            });
        }

        // Resolve P2P visitors
        let mut p2p_visitors = Vec::new();
        for v in self.p2p_visitors {
            p2p_visitors.push(P2pVisitorRuntime {
                name: v.name,
                bind_host: v.bind_host,
                bind_port: v.bind_port,
                password: v.password,
                fallback_to_relay: v.fallback_to_relay,
            });
        }

        Ok(ClientConfig {
            server_addr: self.server_addr,
            http_proxy,
            token: self.token,
            local_host: self.local_host,
            mappings,
            p2p_services,
            p2p_visitors,
            heartbeat_interval: Duration::from_secs(self.heartbeat_secs),
            log_level: self.log_level,
        })
    }
}
