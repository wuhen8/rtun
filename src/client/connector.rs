use std::time::Duration;
use anyhow::{anyhow, Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::{debug, info};

const PROXY_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_HEADER_SIZE: usize = 16 * 1024; // 16 KB

/// Parsed HTTP proxy configuration
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpProxyConfig {
    pub host: String,
    pub port: u16,
    pub auth: Option<(String, String)>, // (username, password)
}

impl HttpProxyConfig {
    /// Parse proxy string in formats:
    /// - "http://proxy.corp.com:8080"
    /// - "http://user:password@proxy.corp.com:8080"
    /// - "proxy.corp.com:8080"
    /// - "http://[::1]:8080"
    pub fn parse(input: &str) -> Result<Self> {
        let mut s = input.trim();
        s = s.trim_end_matches('/');

        if let Some(rest) = s.strip_prefix("http://") {
            s = rest;
        } else if let Some(rest) = s.strip_prefix("https://") {
            s = rest;
        }

        // Extract optional auth (user:pass@)
        let (auth, host_port) = if let Some((userinfo, hp)) = s.split_once('@') {
            let auth_pair = if let Some((user, pass)) = userinfo.split_once(':') {
                (user.to_string(), pass.to_string())
            } else {
                (userinfo.to_string(), String::new())
            };
            (Some(auth_pair), hp)
        } else {
            (None, s)
        };

        // Parse host and port (support IPv6 [::1]:port)
        let (host, port) = if host_port.starts_with('[') {
            if let Some((bracket_host, rest)) = host_port.split_once(']') {
                let host = bracket_host.trim_start_matches('[').to_string();
                let port = if let Some((_, p_str)) = rest.split_once(':') {
                    p_str
                        .parse::<u16>()
                        .map_err(|_| anyhow!("Invalid proxy port in '{}'", input))?
                } else {
                    8080
                };
                (host, port)
            } else {
                return Err(anyhow!("Invalid IPv6 format in proxy URL '{}'", input));
            }
        } else if let Some((h, p)) = host_port.rsplit_once(':') {
            let port = p
                .parse::<u16>()
                .map_err(|_| anyhow!("Invalid proxy port '{}' in proxy URL '{}'", p, input))?;
            (h.to_string(), port)
        } else {
            (host_port.to_string(), 8080)
        };

        if host.is_empty() {
            return Err(anyhow!("Proxy host is empty in '{}'", input));
        }

        Ok(Self { host, port, auth })
    }

    /// Return safe display string masking password
    pub fn to_display_string(&self) -> String {
        if let Some((user, _)) = &self.auth {
            format!("http://{}:***@{}:{}", user, self.host, self.port)
        } else {
            format!("http://{}:{}", self.host, self.port)
        }
    }
}

/// Standard Base64 encoder for HTTP Basic Authentication
pub fn base64_encode(input: &[u8]) -> String {
    const STANDARD_ALPHABET: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity((input.len() + 2) / 3 * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = if chunk.len() > 1 { chunk[1] } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] } else { 0 };

        let n = ((b0 as u32) << 16) | ((b1 as u32) << 8) | (b2 as u32);
        out.push(STANDARD_ALPHABET[((n >> 18) & 63) as usize] as char);
        out.push(STANDARD_ALPHABET[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(STANDARD_ALPHABET[((n >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(STANDARD_ALPHABET[(n & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// Parse HTTP status code from HTTP response status line (e.g. "HTTP/1.1 200 Connection Established")
fn parse_http_status(status_line: &str) -> Result<(u16, &str)> {
    let mut parts = status_line.split_whitespace();
    let _version = parts
        .next()
        .ok_or_else(|| anyhow!("Malformed HTTP response: missing HTTP version"))?;
    let code_str = parts
        .next()
        .ok_or_else(|| anyhow!("Malformed HTTP response: missing status code"))?;
    let code: u16 = code_str
        .parse()
        .map_err(|_| anyhow!("Invalid HTTP status code '{}'", code_str))?;
    let reason = status_line
        .find(code_str)
        .map(|idx| status_line[idx + code_str.len()..].trim())
        .unwrap_or("");
    Ok((code, reason))
}

/// Connect to target host:port, optionally tunneling through an HTTP CONNECT proxy
pub async fn connect_target(
    target_addr: &str,
    http_proxy: Option<&str>,
) -> Result<TcpStream> {
    if let Some(proxy_str) = http_proxy {
        let proxy_config = HttpProxyConfig::parse(proxy_str)?;
        connect_via_http_proxy(&proxy_config, target_addr).await
    } else {
        // Direct TCP connection
        let socket_addr = crate::common::utils::resolve_server_addr(target_addr).await?;
        let stream = TcpStream::connect(socket_addr)
            .await
            .with_context(|| format!("Failed to connect directly to server '{}'", target_addr))?;
        Ok(stream)
    }
}

/// Establish an HTTP CONNECT tunnel through the specified HTTP proxy
pub async fn connect_via_http_proxy(
    proxy: &HttpProxyConfig,
    target_addr: &str,
) -> Result<TcpStream> {
    let proxy_target = format!("{}:{}", proxy.host, proxy.port);
    let proxy_socket_addr = crate::common::utils::resolve_server_addr(&proxy_target)
        .await
        .with_context(|| format!("Failed to resolve HTTP proxy address '{}'", proxy_target))?;

    debug!(
        "Connecting to HTTP proxy at {} ({}) to tunnel to target {}...",
        proxy_socket_addr,
        proxy.to_display_string(),
        target_addr
    );

    let connect_future = async {
        let mut stream = TcpStream::connect(proxy_socket_addr)
            .await
            .with_context(|| format!("Failed to connect to HTTP proxy at '{}'", proxy_target))?;

        // Construct HTTP CONNECT request
        let mut req = format!(
            "CONNECT {} HTTP/1.1\r\n\
             Host: {}\r\n\
             User-Agent: rtun-client/0.1.0\r\n\
             Proxy-Connection: Keep-Alive\r\n",
            target_addr, target_addr
        );

        if let Some((user, pass)) = &proxy.auth {
            let auth_str = format!("{}:{}", user, pass);
            let b64 = base64_encode(auth_str.as_bytes());
            req.push_str(&format!("Proxy-Authorization: Basic {}\r\n", b64));
        }
        req.push_str("\r\n");

        stream
            .write_all(req.as_bytes())
            .await
            .with_context(|| format!("Failed to send CONNECT request to HTTP proxy '{}'", proxy_target))?;

        // Read response headers until \r\n\r\n
        let mut header_buf = Vec::new();
        let mut chunk = [0u8; 1024];

        loop {
            let n = stream.read(&mut chunk).await.with_context(|| {
                format!(
                    "Failed to read HTTP CONNECT response from proxy '{}'",
                    proxy_target
                )
            })?;
            if n == 0 {
                return Err(anyhow!(
                    "HTTP proxy '{}' closed connection unexpectedly during CONNECT handshake",
                    proxy_target
                ));
            }
            header_buf.extend_from_slice(&chunk[..n]);

            // Check for end of HTTP headers (\r\n\r\n or \n\n)
            let header_end = header_buf
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .map(|p| p + 4)
                .or_else(|| {
                    header_buf
                        .windows(2)
                        .position(|w| w == b"\n\n")
                        .map(|p| p + 2)
                });

            if let Some(end_idx) = header_end {
                let header_str = String::from_utf8_lossy(&header_buf[..end_idx]);
                let first_line = header_str.lines().next().unwrap_or("").trim();

                let (status_code, reason) = parse_http_status(first_line)?;
                if !(200..=299).contains(&status_code) {
                    if status_code == 407 {
                        return Err(anyhow!(
                            "HTTP proxy authentication required (407 Proxy Authentication Required). Please check username/password in http_proxy configuration."
                        ));
                    }
                    if status_code == 403 {
                        return Err(anyhow!(
                            "HTTP proxy forbidden (403 Forbidden). Note: The corporate proxy may only allow CONNECT to port 443 (HTTPS). Consider running rtun-server on port 443."
                        ));
                    }
                    return Err(anyhow!(
                        "HTTP proxy rejected CONNECT request: status {} ({})",
                        status_code,
                        reason
                    ));
                }

                info!(
                    "HTTP CONNECT tunnel established through proxy {} to target {}",
                    proxy.to_display_string(),
                    target_addr
                );

                return Ok(stream);
            }

            if header_buf.len() > MAX_HEADER_SIZE {
                return Err(anyhow!("HTTP proxy response exceeded 16KB header limit"));
            }
        }
    };

    tokio::time::timeout(PROXY_CONNECT_TIMEOUT, connect_future)
        .await
        .map_err(|_| {
            anyhow!(
                "Timeout connecting to target '{}' via HTTP proxy '{}'",
                target_addr,
                proxy_target
            )
        })?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_proxy_urls() {
        let p1 = HttpProxyConfig::parse("http://127.0.0.1:8080").unwrap();
        assert_eq!(p1.host, "127.0.0.1");
        assert_eq!(p1.port, 8080);
        assert_eq!(p1.auth, None);
        assert_eq!(p1.to_display_string(), "http://127.0.0.1:8080");

        let p2 = HttpProxyConfig::parse("http://alice:secret123@proxy.example.com:3128/").unwrap();
        assert_eq!(p2.host, "proxy.example.com");
        assert_eq!(p2.port, 3128);
        assert_eq!(
            p2.auth,
            Some(("alice".to_string(), "secret123".to_string()))
        );
        assert_eq!(
            p2.to_display_string(),
            "http://alice:***@proxy.example.com:3128"
        );

        let p3 = HttpProxyConfig::parse("proxy.internal:8888").unwrap();
        assert_eq!(p3.host, "proxy.internal");
        assert_eq!(p3.port, 8888);
        assert_eq!(p3.auth, None);

        let p4 = HttpProxyConfig::parse("http://[::1]:9090").unwrap();
        assert_eq!(p4.host, "::1");
        assert_eq!(p4.port, 9090);
    }

    #[test]
    fn test_base64_encode() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"foob"), "Zm9vYg==");
        assert_eq!(base64_encode(b"fooba"), "Zm9vYmE=");
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(base64_encode(b"admin:123456"), "YWRtaW46MTIzNDU2");
    }

    #[test]
    fn test_parse_http_status() {
        let (code, reason) = parse_http_status("HTTP/1.1 200 Connection Established").unwrap();
        assert_eq!(code, 200);
        assert_eq!(reason, "Connection Established");

        let (code, reason) = parse_http_status("HTTP/1.0 200 OK").unwrap();
        assert_eq!(code, 200);
        assert_eq!(reason, "OK");

        let (code, reason) = parse_http_status("HTTP/1.1 403 Forbidden").unwrap();
        assert_eq!(code, 403);
        assert_eq!(reason, "Forbidden");

        let (code, reason) = parse_http_status("HTTP/1.1 407 Proxy Authentication Required").unwrap();
        assert_eq!(code, 407);
        assert_eq!(reason, "Proxy Authentication Required");
    }
}
