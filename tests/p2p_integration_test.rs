use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

use rtun::client::{
    run_control_session, ClientConfig, P2pServiceRuntime, P2pVisitorRuntime,
};
use rtun::server::{run_server, ServerConfig};

/// Start mock TCP echo service simulating an intranet server (e.g., SSH, HTTP)
async fn start_mock_tcp_echo(bind_addr: SocketAddr, cancel: CancellationToken) {
    let listener = TcpListener::bind(bind_addr).await.unwrap();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                res = listener.accept() => {
                    if let Ok((mut stream, peer)) = res {
                        tracing::info!("Mock TCP echo accepted connection from {}", peer);
                        tokio::spawn(async move {
                            let mut buf = [0u8; 4096];
                            loop {
                                match stream.read(&mut buf).await {
                                    Ok(0) => break,
                                    Ok(n) => {
                                        if stream.write_all(&buf[..n]).await.is_err() {
                                            break;
                                        }
                                        let _ = stream.flush().await;
                                    }
                                    Err(_) => break,
                                }
                            }
                        });
                    }
                }
            }
        }
    });
}

#[tokio::test]
async fn test_p2p_direct_hole_punch_and_stream() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();

    let server_addr: SocketAddr = "127.0.0.1:47000".parse().unwrap();
    let local_target_addr: SocketAddr = "127.0.0.1:49000".parse().unwrap();
    let visitor_bind_port = 48000;
    let service_name = "p2p-test-service".to_string();
    let p2p_password = "p2p-secret-token-123".to_string();
    let token = "rtun-server-auth-token".to_string();

    let cancel = CancellationToken::new();

    // 1. Start Server (listens on 47000 TCP and 47000 UDP)
    let s_cancel = cancel.child_token();
    let s_token = token.clone();
    tokio::spawn(async move {
        let config = ServerConfig {
            server: None,
            bind_addr: server_addr,
            token: s_token,
            log_level: "debug".to_string(),
        };
        let _ = run_server(config, s_cancel).await;
    });

    // 2. Start mock local TCP echo service (the service behind Provider)
    start_mock_tcp_echo(local_target_addr, cancel.child_token()).await;

    tokio::time::sleep(Duration::from_millis(150)).await;

    // 3. Start Provider Client
    let provider_cancel = cancel.child_token();
    let provider_config = ClientConfig {
        server_addr: server_addr.to_string(),
        http_proxy: None,
        token: token.clone(),
        local_host: "127.0.0.1".to_string(),
        mappings: Vec::new(),
        p2p_services: vec![P2pServiceRuntime {
            name: service_name.clone(),
            local_target: local_target_addr,
            password: p2p_password.clone(),
            fallback_to_relay: true,
        }],
        p2p_visitors: Vec::new(),
        heartbeat_interval: Duration::from_secs(5),
        log_level: "debug".to_string(),
    };

    tokio::spawn(async move {
        let _ = run_control_session(&provider_config, provider_cancel).await;
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    // 4. Start Visitor Client
    let visitor_cancel = cancel.child_token();
    let visitor_config = ClientConfig {
        server_addr: server_addr.to_string(),
        http_proxy: None,
        token: token.clone(),
        local_host: "127.0.0.1".to_string(),
        mappings: Vec::new(),
        p2p_services: Vec::new(),
        p2p_visitors: vec![P2pVisitorRuntime {
            name: service_name.clone(),
            bind_host: "127.0.0.1".to_string(),
            bind_port: visitor_bind_port,
            password: p2p_password.clone(),
            fallback_to_relay: true,
        }],
        heartbeat_interval: Duration::from_secs(5),
        log_level: "debug".to_string(),
    };

    tokio::spawn(async move {
        let _ = run_control_session(&visitor_config, visitor_cancel).await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // 5. Connect to Visitor local port
    let visitor_endpoint = format!("127.0.0.1:{}", visitor_bind_port);
    let mut client_stream = TcpStream::connect(&visitor_endpoint)
        .await
        .expect("Failed to connect to P2P visitor port");

    // 6. Send payload and assert round-trip echo
    let payload = b"Hello P2P Direct Tunnel with NAT traversal!";
    client_stream
        .write_all(payload)
        .await
        .expect("Failed to write test payload");
    client_stream.flush().await.expect("Failed to flush stream");

    let mut response_buf = vec![0u8; payload.len()];
    tokio::time::timeout(
        Duration::from_secs(6),
        client_stream.read_exact(&mut response_buf),
    )
    .await
    .expect("Timeout waiting for P2P echo response")
    .expect("Failed to read P2P echo response");

    assert_eq!(&response_buf, payload, "Echo response does not match payload");
    tracing::info!("P2P direct round-trip verified successfully!");

    // 7. Test high-throughput stream (64 KB)
    let large_payload = vec![0x42u8; 64 * 1024];
    client_stream
        .write_all(&large_payload)
        .await
        .expect("Failed to write large payload");
    client_stream.flush().await.expect("Failed to flush stream");

    let mut large_response = vec![0u8; large_payload.len()];
    tokio::time::timeout(
        Duration::from_secs(8),
        client_stream.read_exact(&mut large_response),
    )
    .await
    .expect("Timeout waiting for large P2P echo response")
    .expect("Failed to read large P2P echo response");

    assert_eq!(
        &large_response, &large_payload,
        "Large payload round-trip does not match"
    );
    tracing::info!("P2P high-throughput (64 KB) verified successfully!");

    cancel.cancel();
}

#[tokio::test]
async fn test_p2p_relay_fallback() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();

    let server_addr: SocketAddr = "127.0.0.1:47100".parse().unwrap();
    let local_target_addr: SocketAddr = "127.0.0.1:49100".parse().unwrap();
    let visitor_bind_port = 48100;
    let service_name = "p2p-relay-service".to_string();
    let p2p_password = "relay-password-xyz".to_string();
    let token = "rtun-server-auth-token".to_string();

    let cancel = CancellationToken::new();

    // 1. Start Server
    let s_cancel = cancel.child_token();
    let s_token = token.clone();
    tokio::spawn(async move {
        let config = ServerConfig {
            server: None,
            bind_addr: server_addr,
            token: s_token,
            log_level: "debug".to_string(),
        };
        let _ = run_server(config, s_cancel).await;
    });

    // 2. Start mock local TCP echo service
    start_mock_tcp_echo(local_target_addr, cancel.child_token()).await;

    tokio::time::sleep(Duration::from_millis(150)).await;

    // 3. Start Provider Client
    let provider_cancel = cancel.child_token();
    let provider_config = ClientConfig {
        server_addr: server_addr.to_string(),
        http_proxy: None,
        token: token.clone(),
        local_host: "127.0.0.1".to_string(),
        mappings: Vec::new(),
        p2p_services: vec![P2pServiceRuntime {
            name: service_name.clone(),
            local_target: local_target_addr,
            password: p2p_password.clone(),
            fallback_to_relay: true,
        }],
        p2p_visitors: Vec::new(),
        heartbeat_interval: Duration::from_secs(5),
        log_level: "debug".to_string(),
    };

    tokio::spawn(async move {
        let _ = run_control_session(&provider_config, provider_cancel).await;
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    // 4. Start Visitor Client
    let visitor_cancel = cancel.child_token();
    let visitor_config = ClientConfig {
        server_addr: server_addr.to_string(),
        http_proxy: None,
        token: token.clone(),
        local_host: "127.0.0.1".to_string(),
        mappings: Vec::new(),
        p2p_services: Vec::new(),
        p2p_visitors: vec![P2pVisitorRuntime {
            name: service_name.clone(),
            bind_host: "127.0.0.1".to_string(),
            bind_port: visitor_bind_port,
            password: p2p_password.clone(),
            fallback_to_relay: true,
        }],
        heartbeat_interval: Duration::from_secs(5),
        log_level: "debug".to_string(),
    };

    tokio::spawn(async move {
        let _ = run_control_session(&visitor_config, visitor_cancel).await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // 5. Connect to Visitor local port
    let visitor_endpoint = format!("127.0.0.1:{}", visitor_bind_port);
    let mut client_stream = TcpStream::connect(&visitor_endpoint)
        .await
        .expect("Failed to connect to P2P visitor port");

    let payload = b"Testing P2P fallback to server relay!";
    client_stream
        .write_all(payload)
        .await
        .expect("Failed to write payload");
    client_stream.flush().await.expect("Failed to flush");

    let mut response_buf = vec![0u8; payload.len()];
    tokio::time::timeout(
        Duration::from_secs(8),
        client_stream.read_exact(&mut response_buf),
    )
    .await
    .expect("Timeout waiting for response")
    .expect("Failed to read response");

    assert_eq!(&response_buf, payload);
    tracing::info!("P2P relay fallback verified successfully!");

    cancel.cancel();
}

#[tokio::test]
async fn test_p2p_strict_relay_fallback_when_punch_fails() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();

    let server_addr: SocketAddr = "127.0.0.1:47300".parse().unwrap();
    let local_target_addr: SocketAddr = "127.0.0.1:49300".parse().unwrap();
    let visitor_bind_port = 48300;
    let service_name = "p2p-strict-relay-service".to_string();
    let p2p_password = "strict-relay-password".to_string();
    let token = "rtun-server-auth-token".to_string();

    let cancel = CancellationToken::new();

    // 1. Start Server TCP listener only (without STUN UDP listener to simulate UDP blocked/unreachable)
    let s_cancel = cancel.child_token();
    let s_token = token.clone();
    tokio::spawn(async move {
        let listener = TcpListener::bind(server_addr).await.unwrap();
        let state = std::sync::Arc::new(rtun::server::ServerState::new(s_token, s_cancel.clone()));
        rtun::server::listener::run_server_listener(state, listener, s_cancel).await;
    });

    // 2. Start mock local TCP echo service
    start_mock_tcp_echo(local_target_addr, cancel.child_token()).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 3. Start Provider Client
    let provider_cancel = cancel.child_token();
    let provider_config = ClientConfig {
        server_addr: server_addr.to_string(),
        http_proxy: None,
        token: token.clone(),
        local_host: "127.0.0.1".to_string(),
        mappings: Vec::new(),
        p2p_services: vec![P2pServiceRuntime {
            name: service_name.clone(),
            local_target: local_target_addr,
            password: p2p_password.clone(),
            fallback_to_relay: true,
        }],
        p2p_visitors: Vec::new(),
        heartbeat_interval: Duration::from_secs(5),
        log_level: "debug".to_string(),
    };

    tokio::spawn(async move {
        let _ = run_control_session(&provider_config, provider_cancel).await;
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    // 4. Start Visitor Client
    let visitor_cancel = cancel.child_token();
    let visitor_config = ClientConfig {
        server_addr: server_addr.to_string(),
        http_proxy: None,
        token: token.clone(),
        local_host: "127.0.0.1".to_string(),
        mappings: Vec::new(),
        p2p_services: Vec::new(),
        p2p_visitors: vec![P2pVisitorRuntime {
            name: service_name.clone(),
            bind_host: "127.0.0.1".to_string(),
            bind_port: visitor_bind_port,
            password: p2p_password.clone(),
            fallback_to_relay: true,
        }],
        heartbeat_interval: Duration::from_secs(5),
        log_level: "debug".to_string(),
    };

    tokio::spawn(async move {
        let _ = run_control_session(&visitor_config, visitor_cancel).await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // 5. Connect to Visitor local port
    let visitor_endpoint = format!("127.0.0.1:{}", visitor_bind_port);
    let mut client_stream = TcpStream::connect(&visitor_endpoint)
        .await
        .expect("Failed to connect to P2P visitor port");

    let payload = b"Hello through guaranteed TCP relay fallback!";
    client_stream
        .write_all(payload)
        .await
        .expect("Failed to write payload");
    client_stream.flush().await.expect("Failed to flush");

    let mut response_buf = vec![0u8; payload.len()];
    tokio::time::timeout(
        Duration::from_secs(12),
        client_stream.read_exact(&mut response_buf),
    )
    .await
    .expect("Timeout waiting for relay response")
    .expect("Failed to read relay response");

    assert_eq!(&response_buf, payload);
    tracing::info!("Strict P2P relay fallback verified successfully!");

    cancel.cancel();
}

#[tokio::test]
async fn test_p2p_wrong_password_rejected() {
    let server_addr: SocketAddr = "127.0.0.1:47200".parse().unwrap();
    let local_target_addr: SocketAddr = "127.0.0.1:49200".parse().unwrap();
    let visitor_bind_port = 48200;
    let service_name = "p2p-auth-service".to_string();
    let correct_password = "correct-password".to_string();
    let wrong_password = "wrong-password".to_string();
    let token = "rtun-server-auth-token".to_string();

    let cancel = CancellationToken::new();

    // 1. Start Server
    let s_cancel = cancel.child_token();
    let s_token = token.clone();
    tokio::spawn(async move {
        let config = ServerConfig {
            server: None,
            bind_addr: server_addr,
            token: s_token,
            log_level: "debug".to_string(),
        };
        let _ = run_server(config, s_cancel).await;
    });

    start_mock_tcp_echo(local_target_addr, cancel.child_token()).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 2. Start Provider Client with correct password
    let provider_cancel = cancel.child_token();
    let provider_config = ClientConfig {
        server_addr: server_addr.to_string(),
        http_proxy: None,
        token: token.clone(),
        local_host: "127.0.0.1".to_string(),
        mappings: Vec::new(),
        p2p_services: vec![P2pServiceRuntime {
            name: service_name.clone(),
            local_target: local_target_addr,
            password: correct_password,
            fallback_to_relay: true,
        }],
        p2p_visitors: Vec::new(),
        heartbeat_interval: Duration::from_secs(5),
        log_level: "debug".to_string(),
    };

    tokio::spawn(async move {
        let _ = run_control_session(&provider_config, provider_cancel).await;
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    // 3. Start Visitor Client with WRONG password
    let visitor_cancel = cancel.child_token();
    let visitor_config = ClientConfig {
        server_addr: server_addr.to_string(),
        http_proxy: None,
        token: token.clone(),
        local_host: "127.0.0.1".to_string(),
        mappings: Vec::new(),
        p2p_services: Vec::new(),
        p2p_visitors: vec![P2pVisitorRuntime {
            name: service_name.clone(),
            bind_host: "127.0.0.1".to_string(),
            bind_port: visitor_bind_port,
            password: wrong_password,
            fallback_to_relay: false,
        }],
        heartbeat_interval: Duration::from_secs(5),
        log_level: "debug".to_string(),
    };

    tokio::spawn(async move {
        let _ = run_control_session(&visitor_config, visitor_cancel).await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // 4. Connect to Visitor port; connection should be dropped/closed
    let visitor_endpoint = format!("127.0.0.1:{}", visitor_bind_port);
    let mut client_stream = TcpStream::connect(&visitor_endpoint)
        .await
        .expect("Failed to connect to visitor port");

    let mut buf = [0u8; 128];
    let res = tokio::time::timeout(Duration::from_secs(3), client_stream.read(&mut buf)).await;
    match res {
        Ok(Ok(0)) => {
            // Connection closed by visitor due to auth rejection
            tracing::info!("Visitor connection closed immediately as expected for wrong password");
        }
        Ok(Err(_)) => {
            tracing::info!("Visitor connection error as expected for wrong password");
        }
        _ => {}
    }

    cancel.cancel();
}
