use anyhow::{anyhow, Result};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::common::protocol::Protocol;

/// Parse comma-separated list of ports and port ranges (e.g., "8000-8005,8080,9000-9002")
pub fn parse_port_ranges(input: &str) -> Result<Vec<u16>> {
    let mut ports = Vec::new();
    for part in input.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }

        if let Some((start_s, end_s)) = part.split_once('-') {
            let start: u16 = start_s
                .trim()
                .parse()
                .map_err(|_| anyhow!("Invalid port number: '{}'", start_s))?;
            let end: u16 = end_s
                .trim()
                .parse()
                .map_err(|_| anyhow!("Invalid port number: '{}'", end_s))?;

            if start > end {
                return Err(anyhow!("Invalid port range: {} > {}", start, end));
            }

            for p in start..=end {
                ports.push(p);
            }
        } else {
            let port: u16 = part
                .parse()
                .map_err(|_| anyhow!("Invalid port number: '{}'", part))?;
            ports.push(port);
        }
    }

    if ports.is_empty() {
        return Err(anyhow!("No valid ports found in input: '{}'", input));
    }

    Ok(ports)
}

/// Parse protocol string (case-insensitive: tcp, udp, both, all)
pub fn parse_protocol(s: &str) -> Result<Protocol> {
    match s.trim().to_lowercase().as_str() {
        "tcp" => Ok(Protocol::Tcp),
        "udp" => Ok(Protocol::Udp),
        "both" | "all" | "tcp,udp" | "tcp+udp" => Ok(Protocol::Both),
        other => Err(anyhow!(
            "Unsupported protocol '{}', expected 'tcp', 'udp', or 'both'",
            other
        )),
    }
}

/// Get current epoch time in seconds
pub fn current_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Get current epoch time in milliseconds
pub fn current_epoch_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Resolve host:port string (domain name or IP:port) to a SocketAddr
pub async fn resolve_server_addr(addr: &str) -> Result<std::net::SocketAddr> {
    if let Ok(sa) = addr.parse::<std::net::SocketAddr>() {
        return Ok(sa);
    }

    let mut addrs = tokio::net::lookup_host(addr)
        .await
        .map_err(|e| anyhow!("Failed to resolve server address '{}': {}", addr, e))?;

    addrs
        .next()
        .ok_or_else(|| anyhow!("No IP addresses found for server address '{}'", addr))
}

/// Resolve local host string (IP or hostname like 'localhost') to an IpAddr
pub async fn resolve_local_host(host: &str) -> Result<std::net::IpAddr> {
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return Ok(ip);
    }

    let mut addrs = tokio::net::lookup_host((host, 0))
        .await
        .map_err(|e| anyhow!("Failed to resolve local host '{}': {}", host, e))?;

    if let Some(addr) = addrs.next() {
        return Ok(addr.ip());
    }

    Err(anyhow!("Could not resolve local host '{}'", host))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_port_ranges() {
        assert_eq!(parse_port_ranges("80").unwrap(), vec![80]);
        assert_eq!(
            parse_port_ranges("8000-8003").unwrap(),
            vec![8000, 8001, 8002, 8003]
        );
        assert_eq!(
            parse_port_ranges("80,8080-8082,9000").unwrap(),
            vec![80, 8080, 8081, 8082, 9000]
        );
        assert!(parse_port_ranges("8005-8002").is_err());
        assert!(parse_port_ranges("abc").is_err());
    }

    #[test]
    fn test_parse_protocol() {
        assert_eq!(parse_protocol("tcp").unwrap(), Protocol::Tcp);
        assert_eq!(parse_protocol("TCP").unwrap(), Protocol::Tcp);
        assert_eq!(parse_protocol("udp").unwrap(), Protocol::Udp);
        assert_eq!(parse_protocol("both").unwrap(), Protocol::Both);
        assert!(parse_protocol("http").is_err());
    }
}
