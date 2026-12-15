use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio_util::sync::CancellationToken;

use rtun::client::{run_control_session, ClientConfig};
use rtun::common::protocol::{HandshakeRequest, HandshakeResponse, PortMappingRule, Protocol};
use rtun::common::codec::FramedStream;
use rtun::server::{run_server, ServerConfig};

/// Test TCP echo service on local mock port
async fn start_mock_tcp_echo(bind_addr: SocketAddr, cancel: CancellationToken) {
    let listener = TcpListener::bind(bind_addr).await.unwrap();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                res = listener.accept() => {
                    if let Ok((mut stream, peer)) = res {
                        tracing::info!("Mock TCP accepted connection from {}", peer);
                        tokio::spawn(async move {
                            let mut buf = [0u8; 1024];
                            loop {
                                match stream.read(&mut buf).await {
                                    Ok(0) => {
                                        tracing::info!("Mock TCP client closed stream");
                                        break;
                                    }
                                    Ok(n) => {
                                        tracing::info!("Mock TCP received {} bytes: {:?}", n, &buf[..n]);
                                        if stream.write_all(&buf[..n]).await.is_err() {
                                            break;
                                        }
                                        let _ = stream.flush().await;
                                    }
                                    Err(e) => {
                                        tracing::error!("Mock TCP read error: {}", e);
                                        break;
                                    }
                                }
                            }
                        });
                    }
                }
            }
        }
    });
}

/// Test UDP echo service on local mock port
async fn start_mock_udp_echo(bind_addr: SocketAddr, cancel: CancellationToken) {
    let socket = UdpSocket::bind(bind_addr).await.unwrap();
    tokio::spawn(async move {
        let mut buf = [0u8; 1024];
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                res = socket.recv_from(&mut buf) => {
                    if let Ok((n, peer)) = res {
                        let _ = socket.send_to(&buf[..n], peer).await;
                    }
                }
            }
        }
    });
}

#[tokio::test]
async fn test_full_tcp_and_udp_tunnel() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();

    let server_addr: SocketAddr = "127.0.0.1:17000".parse().unwrap();
    let local_tcp_addr: SocketAddr = "127.0.0.1:19000".parse().unwrap();
    let local_udp_addr: SocketAddr = "127.0.0.1:19001".parse().unwrap();
    let remote_tcp_port = 18000;
    let remote_udp_port = 18001;
    let token = "integration-test-token".to_string();

    let cancel = CancellationToken::new();

    // 1. Start Server
    let server_cancel = cancel.child_token();
    let s_token = token.clone();
    tokio::spawn(async move {
        let config = ServerConfig {
            server: None,
            bind_addr: server_addr,
            token: s_token,
            log_level: "debug".to_string(),
        };
        let _ = run_server(config, server_cancel).await;
    });

    // 2. Start Mock local TCP and UDP echo services
    start_mock_tcp_echo(local_tcp_addr, cancel.child_token()).await;
    start_mock_udp_echo(local_udp_addr, cancel.child_token()).await;

    // Give server a moment to bind
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 3. Start Client
    let client_cancel = cancel.child_token();
    let c_token = token.clone();
    let client_config = ClientConfig {
        server_addr: server_addr.to_string(),
        http_proxy: None,
        token: c_token,
        local_host: "127.0.0.1".to_string(),
        mappings: vec![
            PortMappingRule {
                protocol: Protocol::Tcp,
                remote_port: remote_tcp_port,
                local_port: 19000,
            },
            PortMappingRule {
                protocol: Protocol::Udp,
                remote_port: remote_udp_port,
                local_port: 19001,
            },
        ],
        heartbeat_interval: Duration::from_secs(5),
        p2p_services: Vec::new(),
        p2p_visitors: Vec::new(),
        log_level: "debug".to_string(),
    };

    let client_cancel_clone = client_cancel.clone();
    tokio::spawn(async move {
        let _ = run_control_session(&client_config, client_cancel_clone).await;
    });

    // Give client a moment to connect and register ports
    tokio::time::sleep(Duration::from_millis(300)).await;

    // 4. Test TCP Tunneling
    let mut visitor_tcp = TcpStream::connect(format!("127.0.0.1:{}", remote_tcp_port))
        .await
        .expect("Failed to connect to server remote TCP port");

    let test_msg = b"Hello TCP Penetration Tunnel!";
    visitor_tcp.write_all(test_msg).await.unwrap();

    let mut tcp_buf = vec![0u8; test_msg.len()];
    visitor_tcp.read_exact(&mut tcp_buf).await.unwrap();
    assert_eq!(&tcp_buf, test_msg);

    // 5. Test UDP Tunneling
    let visitor_udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let udp_target = format!("127.0.0.1:{}", remote_udp_port);

    let udp_test_msg = b"Hello UDP Penetration Tunnel!";
    visitor_udp
        .send_to(udp_test_msg, &udp_target)
        .await
        .unwrap();

    let mut udp_buf = [0u8; 1024];
    let (n, from_addr) = tokio::time::timeout(
        Duration::from_secs(3),
        visitor_udp.recv_from(&mut udp_buf),
    )
    .await
    .expect("UDP response timed out")
    .unwrap();

    assert_eq!(&udp_buf[..n], udp_test_msg);
    assert_eq!(from_addr.port(), remote_udp_port);

    // 6. Test Invalid Auth Token
    let bad_client_stream = TcpStream::connect(server_addr).await.unwrap();
    let mut bad_framed = FramedStream::new(bad_client_stream);
    bad_framed
        .send(&HandshakeRequest::Control {
            token: "invalid-token".to_string(),
            version: "0.1.0".to_string(),
        })
        .await
        .unwrap();

    let auth_resp: Option<HandshakeResponse> = bad_framed.recv().await.unwrap();
    assert!(auth_resp.is_some());
    assert!(!auth_resp.unwrap().success);

    // Cleanup
    cancel.cancel();
}

/// Helper mock HTTP CONNECT proxy server for testing
async fn start_mock_http_proxy(
    bind_addr: SocketAddr,
    expected_auth: Option<String>,
    cancel: CancellationToken,
) {
    let listener = TcpListener::bind(bind_addr).await.unwrap();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                res = listener.accept() => {
                    let (mut client_stream, _) = match res {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    let auth_expected = expected_auth.clone();
                    tokio::spawn(async move {
                        let mut buf = Vec::new();
                        let mut temp = [0u8; 1024];
                        let target_host: String;
                        loop {
                            let n = match client_stream.read(&mut temp).await {
                                Ok(n) if n > 0 => n,
                                _ => return,
                            };
                            buf.extend_from_slice(&temp[..n]);
                            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                let req_str = String::from_utf8_lossy(&buf[..pos]);
                                let first_line = req_str.lines().next().unwrap_or("");
                                let parts: Vec<&str> = first_line.split_whitespace().collect();
                                if parts.len() < 2 || parts[0] != "CONNECT" {
                                    let _ = client_stream.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
                                    return;
                                }
                                target_host = parts[1].to_string();

                                if let Some(ref auth) = auth_expected {
                                    let expected_header = format!("proxy-authorization: basic {}", auth).to_lowercase();
                                    if !req_str.to_lowercase().contains(&expected_header) {
                                        let _ = client_stream.write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n").await;
                                        return;
                                    }
                                }
                                break;
                            }
                        }

                        let mut target_stream = match TcpStream::connect(&target_host).await {
                            Ok(s) => s,
                            Err(_) => {
                                let _ = client_stream.write_all(b"HTTP/1.1 502 Bad Gateway\r\n\r\n").await;
                                return;
                            }
                        };

                        if client_stream.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n").await.is_err() {
                            return;
                        }

                        let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut target_stream).await;
                    });
                }
            }
        }
    });
}

#[tokio::test]
async fn test_tunnel_via_http_proxy() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();

    let server_addr: SocketAddr = "127.0.0.1:27000".parse().unwrap();
    let proxy_addr: SocketAddr = "127.0.0.1:28080".parse().unwrap();
    let local_tcp_addr: SocketAddr = "127.0.0.1:29000".parse().unwrap();
    let local_udp_addr: SocketAddr = "127.0.0.1:29001".parse().unwrap();
    let remote_tcp_port = 28000;
    let remote_udp_port = 28001;
    let token = "proxy-test-token".to_string();

    let cancel = CancellationToken::new();

    // 1. Start Server
    let server_cancel = cancel.child_token();
    let s_token = token.clone();
    tokio::spawn(async move {
        let config = ServerConfig {
            server: None,
            bind_addr: server_addr,
            token: s_token,
            log_level: "debug".to_string(),
        };
        let _ = run_server(config, server_cancel).await;
    });

    // 2. Start Mock HTTP Proxy (no auth)
    start_mock_http_proxy(proxy_addr, None, cancel.child_token()).await;

    // 3. Start Mock local echo services
    start_mock_tcp_echo(local_tcp_addr, cancel.child_token()).await;
    start_mock_udp_echo(local_udp_addr, cancel.child_token()).await;

    tokio::time::sleep(Duration::from_millis(100)).await;

    // 4. Start Client configured with http_proxy
    let client_cancel = cancel.child_token();
    let c_token = token.clone();
    let client_config = ClientConfig {
        server_addr: server_addr.to_string(),
        http_proxy: Some(format!("http://{}", proxy_addr)),
        token: c_token,
        local_host: "127.0.0.1".to_string(),
        mappings: vec![
            PortMappingRule {
                protocol: Protocol::Tcp,
                remote_port: remote_tcp_port,
                local_port: 29000,
            },
            PortMappingRule {
                protocol: Protocol::Udp,
                remote_port: remote_udp_port,
                local_port: 29001,
            },
        ],
        heartbeat_interval: Duration::from_secs(5),
        p2p_services: Vec::new(),
        p2p_visitors: Vec::new(),
        log_level: "debug".to_string(),
    };

    tokio::spawn(async move {
        let _ = run_control_session(&client_config, client_cancel).await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // 5. Verify TCP Tunnel through HTTP Proxy
    let mut visitor_tcp = TcpStream::connect(format!("127.0.0.1:{}", remote_tcp_port))
        .await
        .expect("Failed to connect to server remote TCP port");

    let test_msg = b"Hello TCP via HTTP Proxy!";
    visitor_tcp.write_all(test_msg).await.unwrap();

    let mut tcp_buf = vec![0u8; test_msg.len()];
    visitor_tcp.read_exact(&mut tcp_buf).await.unwrap();
    assert_eq!(&tcp_buf, test_msg);

    // 6. Verify UDP Tunnel through HTTP Proxy
    let visitor_udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let udp_target = format!("127.0.0.1:{}", remote_udp_port);

    let udp_test_msg = b"Hello UDP via HTTP Proxy!";
    visitor_udp
        .send_to(udp_test_msg, &udp_target)
        .await
        .unwrap();

    let mut udp_buf = [0u8; 1024];
    let (n, from_addr) = tokio::time::timeout(
        Duration::from_secs(3),
        visitor_udp.recv_from(&mut udp_buf),
    )
    .await
    .expect("UDP response timed out")
    .unwrap();

    assert_eq!(&udp_buf[..n], udp_test_msg);
    assert_eq!(from_addr.port(), remote_udp_port);

    cancel.cancel();
}

#[tokio::test]
async fn test_tunnel_via_http_proxy_with_basic_auth() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();

    let server_addr: SocketAddr = "127.0.0.1:37000".parse().unwrap();
    let proxy_addr: SocketAddr = "127.0.0.1:38080".parse().unwrap();
    let local_tcp_addr: SocketAddr = "127.0.0.1:39000".parse().unwrap();
    let remote_tcp_port = 38000;
    let token = "proxy-auth-test-token".to_string();

    let cancel = CancellationToken::new();

    // 1. Start Server
    let server_cancel = cancel.child_token();
    let s_token = token.clone();
    tokio::spawn(async move {
        let config = ServerConfig {
            server: None,
            bind_addr: server_addr,
            token: s_token,
            log_level: "debug".to_string(),
        };
        let _ = run_server(config, server_cancel).await;
    });

    // 2. Start Mock HTTP Proxy with expected Basic auth "dXNlcjpwYXNz" (user:pass)
    // base64("user:pass") = "dXNlcjpwYXNz"
    start_mock_http_proxy(proxy_addr, Some("dXNlcjpwYXNz".to_string()), cancel.child_token()).await;

    // 3. Start Mock local echo service
    start_mock_tcp_echo(local_tcp_addr, cancel.child_token()).await;

    tokio::time::sleep(Duration::from_millis(100)).await;

    // 4. Start Client with authenticated HTTP proxy URL
    let client_cancel = cancel.child_token();
    let c_token = token.clone();
    let client_config = ClientConfig {
        server_addr: server_addr.to_string(),
        http_proxy: Some(format!("http://user:pass@{}", proxy_addr)),
        token: c_token,
        local_host: "127.0.0.1".to_string(),
        mappings: vec![
            PortMappingRule {
                protocol: Protocol::Tcp,
                remote_port: remote_tcp_port,
                local_port: 39000,
            },
        ],
        heartbeat_interval: Duration::from_secs(5),
        p2p_services: Vec::new(),
        p2p_visitors: Vec::new(),
        log_level: "debug".to_string(),
    };

    tokio::spawn(async move {
        let _ = run_control_session(&client_config, client_cancel).await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // 5. Test TCP Tunneling with Auth Proxy
    let mut visitor_tcp = TcpStream::connect(format!("127.0.0.1:{}", remote_tcp_port))
        .await
        .expect("Failed to connect to server remote TCP port");

    let test_msg = b"Hello TCP via Authenticated HTTP Proxy!";
    visitor_tcp.write_all(test_msg).await.unwrap();

    let mut tcp_buf = vec![0u8; test_msg.len()];
    visitor_tcp.read_exact(&mut tcp_buf).await.unwrap();
    assert_eq!(&tcp_buf, test_msg);

    cancel.cancel();
}
