use crate::config::ProxyMode;
use crate::proxy::routing::RoutingState;
use anyhow::{Context, Result};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tracing::{debug, error, info};

type ControlBody = http_body_util::combinators::BoxBody<Bytes, hyper::Error>;

pub async fn run(
    listener: TcpListener,
    routing_state: Arc<RoutingState>,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> Result<()> {
    let local_addr = listener
        .local_addr()
        .context("Failed to inspect control listener address")?;
    info!("Control API listening on {}", local_addr);

    loop {
        tokio::select! {
            accept_result = listener.accept() => {
                match accept_result {
                    Ok((stream, addr)) => {
                        let routing_state = routing_state.clone();
                        tokio::spawn(async move {
                            if let Err(err) = serve_connection(stream, addr, routing_state).await {
                                debug!("Control connection {} failed: {:#}", addr, err);
                            }
                        });
                    }
                    Err(err) => error!("Failed to accept control connection: {}", err),
                }
            }
            _ = shutdown_rx.recv() => {
                info!("Control API shutting down");
                break;
            }
        }
    }

    Ok(())
}

async fn serve_connection(
    stream: tokio::net::TcpStream,
    _remote_addr: std::net::SocketAddr,
    routing_state: Arc<RoutingState>,
) -> Result<()> {
    let service = service_fn(move |req| {
        let routing_state = routing_state.clone();
        async move { handle_request(req, routing_state).await }
    });

    hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await
        .context("Control API connection error")
}

async fn handle_request(
    req: Request<Incoming>,
    routing_state: Arc<RoutingState>,
) -> Result<Response<ControlBody>, Infallible> {
    let response = match route_request(req, &routing_state).await {
        Ok(response) => response,
        Err(err) => {
            debug!("Control API request failed: {:#}", err);
            simple_response(StatusCode::BAD_REQUEST, "bad request\n")
        }
    };

    Ok(response)
}

async fn route_request(
    req: Request<Incoming>,
    routing_state: &RoutingState,
) -> Result<Response<ControlBody>> {
    match (req.method(), req.uri().path()) {
        (&Method::GET, "/mode") => Ok(mode_response(routing_state.mode())),
        (&Method::POST, path) if path.starts_with("/mode/") => {
            let mode = parse_mode_path(path).context("Unsupported mode")?;
            routing_state.set_mode(mode);
            Ok(mode_response(mode))
        }
        _ => Ok(simple_response(StatusCode::NOT_FOUND, "not found\n")),
    }
}

fn parse_mode_path(path: &str) -> Option<ProxyMode> {
    match path.strip_prefix("/mode/")? {
        "global" => Some(ProxyMode::Global),
        "rules" => Some(ProxyMode::Rules),
        "direct" => Some(ProxyMode::Direct),
        _ => None,
    }
}

fn mode_response(mode: ProxyMode) -> Response<ControlBody> {
    let body = format!("{}\n", mode.as_str());
    Response::builder()
        .status(StatusCode::OK)
        .body(full_body(&body))
        .expect("valid mode response")
}

fn simple_response(status: StatusCode, body: &str) -> Response<ControlBody> {
    Response::builder()
        .status(status)
        .body(full_body(body))
        .expect("valid control response")
}

fn full_body(body: &str) -> ControlBody {
    Full::new(Bytes::copy_from_slice(body.as_bytes()))
        .map_err(|never| match never {})
        .boxed()
}

#[allow(dead_code)]
fn empty_body() -> ControlBody {
    Empty::<Bytes>::new()
        .map_err(|never| match never {})
        .boxed()
}
