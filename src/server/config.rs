use std::net::SocketAddr;
use std::path::Path;
use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ServerSection {
    pub bind_addr: Option<String>,
    pub token: Option<String>,
    pub log_level: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default)]
    pub server: Option<ServerSection>,

    #[serde(default = "default_bind_addr", deserialize_with = "deserialize_bind_addr")]
    pub bind_addr: SocketAddr,

    #[serde(default = "default_token")]
    pub token: String,

    #[serde(default = "default_log_level")]
    pub log_level: String,
}

fn default_bind_addr() -> SocketAddr {
    "0.0.0.0:7000".parse().unwrap()
}

fn default_token() -> String {
    "rtun-secret-token".to_string()
}

fn default_log_level() -> String {
    "info".to_string()
}

fn deserialize_bind_addr<'de, D>(deserializer: D) -> Result<SocketAddr, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum BindAddrHelper {
        Str(String),
        Num(u16),
    }

    match BindAddrHelper::deserialize(deserializer)? {
        BindAddrHelper::Str(s) => parse_bind_addr(&s).map_err(serde::de::Error::custom),
        BindAddrHelper::Num(port) => Ok(SocketAddr::new(
            std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
            port,
        )),
    }
}

/// Parse flexible bind address string (e.g. "0.0.0.0:7000", ":7000", "7000")
pub fn parse_bind_addr(addr: &str) -> Result<SocketAddr> {
    if let Ok(sa) = addr.parse::<SocketAddr>() {
        return Ok(sa);
    }
    if addr.starts_with(':') {
        return format!("0.0.0.0{}", addr)
            .parse()
            .map_err(|e| anyhow!("Invalid bind address '{}': {}", addr, e));
    }
    if let Ok(port) = addr.parse::<u16>() {
        return Ok(SocketAddr::new(
            std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
            port,
        ));
    }
    anyhow::bail!(
        "Invalid bind address '{}', expected e.g. '0.0.0.0:7000' or ':7000'",
        addr
    )
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            server: None,
            bind_addr: default_bind_addr(),
            token: default_token(),
            log_level: default_log_level(),
        }
    }
}

impl ServerConfig {
    /// Load server configuration from a YAML file
    pub fn load_from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let content = std::fs::read_to_string(&path)
            .with_context(|| format!("Failed to read server config file '{}'", path.as_ref().display()))?;
        let mut config: ServerConfig = serde_yaml::from_str(&content)
            .with_context(|| format!("Failed to parse YAML configuration in '{}'", path.as_ref().display()))?;

        if let Some(s) = config.server.take() {
            if let Some(b) = s.bind_addr {
                config.bind_addr = parse_bind_addr(&b)?;
            }
            if let Some(t) = s.token {
                config.token = t;
            }
            if let Some(l) = s.log_level {
                config.log_level = l;
            }
        }

        Ok(config)
    }
}
