use crate::proxy::routing::{RouteDecision, RoutingState};
use crate::ssh::{BoxedIo, SshManager};
use crate::utils::relay::{relay_bidirectional, PolicyStream, TunnelPolicy};
use crate::utils::tcp::{tune_tcp_stream, tune_tcp_stream_with_buffers};
use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use http::uri::Scheme;
use http::{Method, Request, Response, StatusCode, Uri};
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::upgrade;
use hyper_util::client::legacy::connect::{Connected, Connection};
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, Semaphore};
use tracing::{debug, error, info, warn};

type ProxyBody = http_body_util::combinators::BoxBody<Bytes, hyper::Error>;

#[allow(clippy::too_many_arguments)]
pub async fn run(
    listener: TcpListener,
    manager: Arc<SshManager>,
    routing_state: Arc<RoutingState>,
    mut shutdown_rx: broadcast::Receiver<()>,
    tunnel_policy: TunnelPolicy,
    connect_timeout: Duration,
    tcp_buf_size: usize,
    max_connections: usize,
) -> Result<()> {
    let local_addr = listener
        .local_addr()
        .context("Failed to inspect HTTP listener address")?;
    info!("HTTP proxy listening on {}", local_addr);

    // Fix #5: Semaphore limits concurrent connections to prevent resource exhaustion.
    let semaphore = Arc::new(Semaphore::new(max_connections));

    loop {
        tokio::select! {
            accept_result = listener.accept() => {
                match accept_result {
                    Ok((stream, addr)) => {
                        // Fix #5: Try to acquire a permit; drop connection if at limit.
                        let permit = match semaphore.clone().try_acquire_owned() {
                            Ok(permit) => permit,
                            Err(_) => {
                                warn!("HTTP max_connections ({}) reached, dropping {}", max_connections, addr);
                                continue;
                            }
                        };
                        let manager = manager.clone();
                        let routing_state = routing_state.clone();
                        tokio::spawn(async move {
                            // Permit is held for the lifetime of the connection.
                            let _permit = permit;
                            if let Err(err) = serve_connection(stream, addr, manager, routing_state, tunnel_policy, connect_timeout, tcp_buf_size).await {
                                debug!("HTTP connection {} failed: {:#}", addr, err);
                            }
                        });
                    }
                    Err(err) => error!("Failed to accept HTTP connection: {}", err),
                }
            }
            _ = shutdown_rx.recv() => {
                info!("HTTP proxy shutting down");
                break;
            }
        }
    }

    Ok(())
}

async fn serve_connection(
    stream: TcpStream,
    remote_addr: SocketAddr,
    manager: Arc<SshManager>,
    routing_state: Arc<RoutingState>,
    tunnel_policy: TunnelPolicy,
    connect_timeout: Duration,
    tcp_buf_size: usize,
) -> Result<()> {
    tune_tcp_stream(&stream);

    let service = service_fn(move |req| {
        let manager = manager.clone();
        let routing_state = routing_state.clone();
        async move {
            handle_request(
                req,
                remote_addr,
                manager,
                routing_state,
                tunnel_policy,
                connect_timeout,
                tcp_buf_size,
            )
            .await
        }
    });

    hyper::server::conn::http1::Builder::new()
        .preserve_header_case(true)
        .title_case_headers(true)
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await
        .context("HTTP proxy connection error")
}

async fn handle_request(
    req: Request<Incoming>,
    remote_addr: SocketAddr,
    manager: Arc<SshManager>,
    routing_state: Arc<RoutingState>,
    tunnel_policy: TunnelPolicy,
    connect_timeout: Duration,
    tcp_buf_size: usize,
) -> Result<Response<ProxyBody>, Infallible> {
    let response = match process_request(
        req,
        remote_addr,
        manager,
        routing_state,
        tunnel_policy,
        connect_timeout,
        tcp_buf_size,
    )
    .await
    {
        Ok(response) => response,
        Err(err) => {
            debug!("HTTP request failed: {:#}", err);
            simple_response(StatusCode::BAD_GATEWAY, "Bad Gateway")
        }
    };

    Ok(response)
}

async fn process_request(
    req: Request<Incoming>,
    remote_addr: SocketAddr,
    manager: Arc<SshManager>,
    routing_state: Arc<RoutingState>,
    tunnel_policy: TunnelPolicy,
    connect_timeout: Duration,
    tcp_buf_size: usize,
) -> Result<Response<ProxyBody>> {
    debug!(
        "HTTP request from {}: {} {}",
        remote_addr,
        req.method(),
        req.uri()
    );
    if req.method() == Method::CONNECT {
        return handle_connect(
            req,
            remote_addr,
            manager,
            routing_state,
            tunnel_policy,
            connect_timeout,
            tcp_buf_size,
        )
        .await;
    }

    let target_uri = absolute_uri(req.uri())?;
    let host = target_uri.host().context("Request URI is missing host")?;
    let port = target_uri.port_u16().unwrap_or(default_port(&target_uri)?);

    debug!("HTTP {} {}:{}", req.method(), host, port);

    let connector = ProxyConnector::new(
        manager,
        routing_state,
        Some(remote_addr),
        tunnel_policy,
        connect_timeout,
        tcp_buf_size,
    );
    let client: Client<ProxyConnector, ProxyBody> =
        Client::builder(TokioExecutor::new()).build(connector);

    let (mut parts, body) = req.into_parts();
    parts.headers.remove("proxy-connection");
    parts.headers.remove("proxy-authorization");

    let req = Request::from_parts(parts, body.map_err(|err| err).boxed());
    let response = client
        .request(req)
        .await
        .context("Failed to forward HTTP request")?;

    Ok(response.map(|body| body.boxed()))
}

async fn handle_connect(
    req: Request<Incoming>,
    remote_addr: SocketAddr,
    manager: Arc<SshManager>,
    routing_state: Arc<RoutingState>,
    tunnel_policy: TunnelPolicy,
    connect_timeout: Duration,
    tcp_buf_size: usize,
) -> Result<Response<ProxyBody>> {
    let authority = req
        .uri()
        .authority()
        .context("CONNECT target is missing authority")?
        .as_str()
        .to_string();

    let (host, port) = parse_authority(&authority)?;
    debug!("HTTP CONNECT {}:{}", host, port);

    let target_stream = connect_target(
        &manager,
        &routing_state,
        &host,
        port,
        Some(remote_addr),
        connect_timeout,
        tcp_buf_size,
    )
    .await
    .with_context(|| format!("Failed to establish CONNECT target {}:{}", host, port))?;
    let on_upgrade = upgrade::on(req);
    tokio::spawn(async move {
        match on_upgrade.await {
            Ok(upgraded) => {
                let client_stream = TokioIo::new(upgraded);
                let target_stream = target_stream;
                if let Err(err) =
                    relay_bidirectional(client_stream, target_stream, tunnel_policy).await
                {
                    debug!("CONNECT tunnel {}:{} failed: {}", host, port, err);
                }
            }
            Err(err) => debug!("HTTP upgrade failed: {}", err),
        }
    });

    Ok(Response::builder()
        .status(StatusCode::OK)
        .body(empty_body())
        .expect("valid CONNECT response"))
}

fn absolute_uri(uri: &Uri) -> Result<Uri> {
    if uri.scheme().is_some() && uri.authority().is_some() {
        return Ok(uri.clone());
    }

    Err(anyhow!("HTTP proxy expects absolute-form request targets"))
}

fn default_port(uri: &Uri) -> Result<u16> {
    match uri.scheme_str() {
        Some("http") => Ok(80),
        Some("https") => Ok(443),
        Some(other) => Err(anyhow!("Unsupported URI scheme: {}", other)),
        None => Err(anyhow!("Missing URI scheme")),
    }
}

fn parse_authority(authority: &str) -> Result<(String, u16)> {
    if let Some(rest) = authority.strip_prefix('[') {
        let end = rest.find(']').context("Invalid IPv6 authority")?;
        let host = rest[..end].to_string();
        let port = rest[end + 1..]
            .strip_prefix(':')
            .context("Missing port in CONNECT authority")?
            .parse()
            .context("Invalid port in CONNECT authority")?;
        return Ok((host, port));
    }

    let (host, port) = authority
        .rsplit_once(':')
        .context("CONNECT authority must include host:port")?;
    Ok((
        host.to_string(),
        port.parse().context("Invalid CONNECT port")?,
    ))
}

async fn connect_target(
    manager: &Arc<SshManager>,
    routing_state: &RoutingState,
    host: &str,
    port: u16,
    origin_addr: Option<SocketAddr>,
    connect_timeout: Duration,
    tcp_buf_size: usize,
) -> Result<BoxedIo> {
    match routing_state.decide(host) {
        RouteDecision::Direct => {
            debug!(
                "Connecting directly to {}:{} (mode={})",
                host,
                port,
                routing_state.mode().as_str()
            );
            // Fix #2: Wrap direct TCP connect with a configurable timeout.
            let stream = tokio::time::timeout(connect_timeout, TcpStream::connect((host, port)))
                .await
                .with_context(|| format!("Timed out connecting directly to {}:{}", host, port))?
                .with_context(|| format!("Failed to connect directly to {}:{}", host, port))?;
            // Fix #11: Apply socket buffer tuning for relay streams.
            tune_tcp_stream_with_buffers(&stream, tcp_buf_size);
            Ok(BoxedIo::new(stream))
        }
        RouteDecision::Tunnel => {
            debug!(
                "Connecting via SSH tunnel to {}:{} (mode={})",
                host,
                port,
                routing_state.mode().as_str()
            );
            manager.create_direct_stream(host, port, origin_addr).await
        }
    }
}

fn simple_response(status: StatusCode, body: &str) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .body(full_body(body))
        .expect("valid error response")
}

fn full_body(body: &str) -> ProxyBody {
    Full::new(Bytes::copy_from_slice(body.as_bytes()))
        .map_err(|never| match never {})
        .boxed()
}

fn empty_body() -> ProxyBody {
    Empty::<Bytes>::new()
        .map_err(|never| match never {})
        .boxed()
}

#[derive(Clone)]
struct ProxyConnector {
    manager: Arc<SshManager>,
    routing_state: Arc<RoutingState>,
    origin_addr: Option<SocketAddr>,
    tunnel_policy: TunnelPolicy,
    connect_timeout: Duration,
    tcp_buf_size: usize,
}

impl ProxyConnector {
    fn new(
        manager: Arc<SshManager>,
        routing_state: Arc<RoutingState>,
        origin_addr: Option<SocketAddr>,
        tunnel_policy: TunnelPolicy,
        connect_timeout: Duration,
        tcp_buf_size: usize,
    ) -> Self {
        Self {
            manager,
            routing_state,
            origin_addr,
            tunnel_policy,
            connect_timeout,
            tcp_buf_size,
        }
    }
}

impl tower_service::Service<Uri> for ProxyConnector {
    type Response = TokioIo<BoxedIo>;
    type Error = anyhow::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, _cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, dst: Uri) -> Self::Future {
        let manager = self.manager.clone();
        let routing_state = self.routing_state.clone();
        let origin_addr = self.origin_addr;
        let tunnel_policy = self.tunnel_policy;
        let connect_timeout = self.connect_timeout;
        let tcp_buf_size = self.tcp_buf_size;

        Box::pin(async move {
            let host = dst
                .host()
                .context("Request URI is missing host")?
                .to_string();
            let port = dst.port_u16().unwrap_or(default_port(&dst)?);
            let stream = connect_target(
                &manager,
                &routing_state,
                &host,
                port,
                origin_addr,
                connect_timeout,
                tcp_buf_size,
            )
            .await?;
            Ok(TokioIo::new(BoxedIo::new(PolicyStream::new(
                stream,
                tunnel_policy,
            ))))
        })
    }
}

impl Connection for BoxedIo {
    fn connected(&self) -> Connected {
        Connected::new()
    }
}

#[allow(dead_code)]
fn _scheme(uri: &Uri) -> Option<&Scheme> {
    uri.scheme()
}
