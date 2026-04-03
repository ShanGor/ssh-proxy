use crate::proxy::routing::{RouteDecision, RoutingState};
use crate::ssh::{BoxedIo, SshManager};
use crate::utils::relay::{relay_bidirectional, TunnelPolicy};
use crate::utils::tcp::tune_tcp_stream;
use anyhow::{bail, Context, Result};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tracing::{debug, error, info};

const SOCKS5_VERSION: u8 = 5;
const NO_AUTH: u8 = 0;
const CONNECT_COMMAND: u8 = 1;
const ATYP_IPV4: u8 = 1;
const ATYP_DOMAIN: u8 = 3;
const ATYP_IPV6: u8 = 4;

pub async fn run(
    listener: TcpListener,
    manager: Arc<SshManager>,
    routing_state: Arc<RoutingState>,
    mut shutdown_rx: broadcast::Receiver<()>,
    tunnel_policy: TunnelPolicy,
) -> Result<()> {
    let local_addr = listener
        .local_addr()
        .context("Failed to inspect SOCKS5 listener address")?;
    info!("SOCKS5 proxy listening on {}", local_addr);

    loop {
        tokio::select! {
            accept_result = listener.accept() => {
                match accept_result {
                    Ok((socket, addr)) => {
                        let manager = manager.clone();
                        let routing_state = routing_state.clone();
                        let tunnel_policy = tunnel_policy;
                        tokio::spawn(async move {
                            if let Err(err) = handle_client(socket, addr, manager, routing_state, tunnel_policy).await {
                                debug!("SOCKS5 connection {} failed: {:#}", addr, err);
                            }
                        });
                    }
                    Err(err) => error!("Failed to accept SOCKS5 connection: {}", err),
                }
            }
            _ = shutdown_rx.recv() => {
                info!("SOCKS5 proxy shutting down");
                break;
            }
        }
    }

    Ok(())
}

async fn handle_client(
    client: TcpStream,
    peer_addr: SocketAddr,
    manager: Arc<SshManager>,
    routing_state: Arc<RoutingState>,
    tunnel_policy: TunnelPolicy,
) -> Result<()> {
    let mut client = client;
    tune_tcp_stream(&client);

    negotiate(&mut client).await?;
    let (host, port) = read_connect_request(&mut client).await?;
    debug!("SOCKS5 CONNECT {}:{} from {}", host, port, peer_addr);

    let target = connect_target(&manager, &routing_state, &host, port).await?;
    client
        .write_all(&[SOCKS5_VERSION, 0x00, 0x00, ATYP_IPV4, 0, 0, 0, 0, 0, 0])
        .await
        .context("Failed to write SOCKS5 success response")?;

    let _ = relay_bidirectional(client, target, tunnel_policy).await?;
    Ok(())
}

async fn negotiate(client: &mut TcpStream) -> Result<()> {
    let version = client
        .read_u8()
        .await
        .context("Failed to read SOCKS version")?;
    if version != SOCKS5_VERSION {
        bail!("Unsupported SOCKS version: {}", version);
    }

    let methods_len = client
        .read_u8()
        .await
        .context("Failed to read method count")? as usize;
    let mut methods = vec![0u8; methods_len];
    client
        .read_exact(&mut methods)
        .await
        .context("Failed to read auth methods")?;

    if !methods.contains(&NO_AUTH) {
        client.write_all(&[SOCKS5_VERSION, 0xFF]).await.ok();
        bail!("Client does not support no-auth SOCKS5");
    }

    client
        .write_all(&[SOCKS5_VERSION, NO_AUTH])
        .await
        .context("Failed to write auth selection")?;
    Ok(())
}

async fn read_connect_request(client: &mut TcpStream) -> Result<(String, u16)> {
    let version = client
        .read_u8()
        .await
        .context("Failed to read request version")?;
    let command = client.read_u8().await.context("Failed to read command")?;
    let _reserved = client
        .read_u8()
        .await
        .context("Failed to read reserved byte")?;
    let atyp = client
        .read_u8()
        .await
        .context("Failed to read address type")?;

    if version != SOCKS5_VERSION {
        bail!("Invalid SOCKS5 request version: {}", version);
    }

    if command != CONNECT_COMMAND {
        client
            .write_all(&[SOCKS5_VERSION, 0x07, 0x00, ATYP_IPV4, 0, 0, 0, 0, 0, 0])
            .await
            .ok();
        bail!("Unsupported SOCKS5 command: {}", command);
    }

    let host = match atyp {
        ATYP_IPV4 => {
            let mut octets = [0u8; 4];
            client
                .read_exact(&mut octets)
                .await
                .context("Failed to read IPv4 address")?;
            Ipv4Addr::from(octets).to_string()
        }
        ATYP_DOMAIN => {
            let len = client
                .read_u8()
                .await
                .context("Failed to read domain length")? as usize;
            let mut bytes = vec![0u8; len];
            client
                .read_exact(&mut bytes)
                .await
                .context("Failed to read domain name")?;
            String::from_utf8(bytes).context("SOCKS5 domain is not valid UTF-8")?
        }
        ATYP_IPV6 => {
            let mut octets = [0u8; 16];
            client
                .read_exact(&mut octets)
                .await
                .context("Failed to read IPv6 address")?;
            Ipv6Addr::from(octets).to_string()
        }
        _ => bail!("Unsupported SOCKS5 address type: {}", atyp),
    };

    let port = client
        .read_u16()
        .await
        .context("Failed to read destination port")?;
    Ok((host, port))
}

async fn connect_target(
    manager: &Arc<SshManager>,
    routing_state: &RoutingState,
    host: &str,
    port: u16,
) -> Result<BoxedIo> {
    match routing_state.decide(host) {
        RouteDecision::Direct => {
            debug!("SOCKS5 connecting directly to {}:{} (mode={})", host, port, routing_state.mode().as_str());
            let stream = TcpStream::connect((host, port))
                .await
                .with_context(|| format!("Failed to connect directly to {}:{}", host, port))?;
            tune_tcp_stream(&stream);
            Ok(BoxedIo::new(stream))
        }
        RouteDecision::Tunnel => {
            debug!("SOCKS5 connecting via SSH tunnel to {}:{} (mode={})", host, port, routing_state.mode().as_str());
            manager
                .create_direct_stream(host, port, None)
                .await
                .with_context(|| format!("Failed to open SSH tunnel to {}:{}", host, port))
        }
    }
}
