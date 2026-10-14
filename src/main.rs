mod config;
mod control;
mod gfwlist;
mod proxy;
mod ssh;
mod utils;

use anyhow::{anyhow, Context, Result};
use clap::{Parser, Subcommand};
use proxy::routing::RoutingState;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,

    /// Config file path (used when running the proxy)
    #[arg(short = 'c', long, value_name = "FILE")]
    config: Option<String>,

    #[arg(long, value_name = "HOST")]
    ssh_host: Option<String>,

    #[arg(long, value_name = "PORT")]
    ssh_port: Option<u16>,

    #[arg(long, value_name = "USER")]
    ssh_user: Option<String>,

    #[arg(long, value_name = "PORT")]
    socks5_port: Option<u16>,

    #[arg(long, value_name = "PORT")]
    http_port: Option<u16>,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Import GFWList rules into tunnel_rules in a config file
    Import(ImportArgs),
}

#[derive(clap::Args, Debug)]
struct ImportArgs {
    /// Config file to update
    #[arg(short = 'c', long, value_name = "FILE", required = true)]
    config: String,

    /// GFWList file to import (UTF-16 LE .txt)
    #[arg(long, value_name = "FILE")]
    gfw: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive(tracing::Level::INFO.into()),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Some(Commands::Import(ref args)) => run_import(args),
        None => run_proxy(cli).await,
    }
}

// ---------------------------------------------------------------------------
// import subcommand
// ---------------------------------------------------------------------------

fn run_import(args: &ImportArgs) -> Result<()> {
    // 1. Parse the GFWList file into our rule format
    let new_rules = gfwlist::convert(&args.gfw)?;
    println!("Parsed {} rules from GFWList.", new_rules.len());

    // 2. Load the existing config file via toml_edit (preserves comments)
    let config_path = &args.config;
    let raw = std::fs::read_to_string(config_path)
        .with_context(|| format!("Failed to read config file: {config_path}"))?;
    let mut doc = raw
        .parse::<toml_edit::DocumentMut>()
        .with_context(|| format!("Failed to parse config file: {config_path}"))?;

    // 3. Collect existing tunnel_rules from the document
    let existing: Vec<String> = doc
        .get("proxy")
        .and_then(|p| p.get("tunnel_rules"))
        .and_then(|v| v.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();

    // 4. Merge: existing rules take priority; new rules are appended if absent
    use std::collections::BTreeSet;
    let mut seen: BTreeSet<String> = existing.iter().cloned().collect();
    let added = new_rules
        .iter()
        .filter(|r| seen.insert((*r).clone()))
        .count();
    let merged: Vec<String> = seen.into_iter().collect(); // BTreeSet → sorted

    // 5. Build a pretty multiline toml_edit array
    let arr = build_multiline_array(&merged);

    // 6. Ensure [proxy] table exists and write tunnel_rules
    if doc.get("proxy").is_none() {
        doc["proxy"] = toml_edit::Item::Table(toml_edit::Table::new());
    }
    doc["proxy"]["tunnel_rules"] = toml_edit::Item::Value(toml_edit::Value::Array(arr));

    // 7. Write back
    std::fs::write(config_path, doc.to_string())
        .with_context(|| format!("Failed to write config file: {config_path}"))?;

    println!(
        "Done. Added {} new rules ({} total). Config updated: {}",
        added,
        merged.len(),
        config_path
    );
    Ok(())
}

/// Build a toml_edit Array that renders one entry per line, e.g.:
///
/// ```toml
/// tunnel_rules = [
///     "*.example.com",
///     "example.com",
/// ]
/// ```
fn build_multiline_array(items: &[String]) -> toml_edit::Array {
    let mut arr = toml_edit::Array::new();
    for item in items {
        let mut val = toml_edit::Value::from(item.as_str());
        val.decor_mut().set_prefix("\n    ");
        arr.push_formatted(val);
    }
    arr.set_trailing_comma(true);
    arr.set_trailing("\n");
    arr
}

// ---------------------------------------------------------------------------
// proxy run mode (existing behaviour)
// ---------------------------------------------------------------------------

async fn run_proxy(cli: Cli) -> Result<()> {
    let config = config::Config::load(&cli)?;

    tracing::info!("Starting ssh-proxy");
    tracing::info!("SSH: {}:{}", config.ssh.host, config.ssh.port);
    tracing::info!(
        "SOCKS5 proxy: {}",
        format_bind_addr(&config.proxy.bind_host, config.proxy.socks5_port)
    );
    tracing::info!(
        "HTTP proxy: {}",
        format_bind_addr(&config.proxy.bind_host, config.proxy.http_port)
    );
    tracing::info!("Proxy mode: {}", config.proxy.mode.as_str());

    let (shutdown_tx, _) = broadcast::channel::<()>(1);
    let config = Arc::new(config);
    let tunnel_policy = utils::relay::TunnelPolicy::from_connection(&config.connection);
    let connect_timeout = std::time::Duration::from_secs(config.connection.connect_timeout);
    let handshake_timeout = connect_timeout; // reuse same value for SOCKS5 handshake
    let tcp_buf_size = config.connection.tcp_buffer_size;
    let max_connections = config.connection.max_connections;

    let routing_state = Arc::new(RoutingState::new(&config.proxy));
    let ssh_manager = Arc::new(ssh::SshManager::new(config.clone()));

    let socks5_listener =
        bind_listener(&config.proxy.bind_host, config.proxy.socks5_port, "SOCKS5").await?;
    let http_listener =
        bind_listener(&config.proxy.bind_host, config.proxy.http_port, "HTTP").await?;

    ssh_manager.connect().await?;

    // Fix #6: Background health-check task monitors the SSH session and
    // proactively reconnects when keepalive failures close it.
    let _health_task = {
        let manager = ssh_manager.clone();
        tokio::spawn(async move { manager.run_health_check().await })
    };

    let mut socks5_task = {
        let manager = ssh_manager.clone();
        let routing_state = routing_state.clone();
        let shutdown_rx = shutdown_tx.subscribe();
        tokio::spawn(async move {
            proxy::socks5::run(
                socks5_listener,
                manager,
                routing_state,
                shutdown_rx,
                tunnel_policy,
                connect_timeout,
                handshake_timeout,
                tcp_buf_size,
                max_connections,
            )
            .await
        })
    };

    let mut http_task = {
        let manager = ssh_manager.clone();
        let routing_state = routing_state.clone();
        let shutdown_rx = shutdown_tx.subscribe();
        tokio::spawn(async move {
            proxy::http::run(
                http_listener,
                manager,
                routing_state,
                shutdown_rx,
                tunnel_policy,
                connect_timeout,
                tcp_buf_size,
                max_connections,
            )
            .await
        })
    };

    let mut control_task: Option<JoinHandle<Result<()>>> = if config.control.enabled {
        let bind_addr = config.control.bind.clone();
        let routing_state = routing_state.clone();
        let shutdown_rx = shutdown_tx.subscribe();
        let listener = TcpListener::bind(&bind_addr)
            .await
            .with_context(|| format!("Failed to bind control API on {}", bind_addr))?;
        Some(tokio::spawn(async move {
            control::run(listener, routing_state, shutdown_rx).await
        }))
    } else {
        None
    };

    let mut signal_task = {
        let shutdown_tx = shutdown_tx.clone();
        tokio::spawn(async move { utils::signal::wait_for_shutdown(shutdown_tx).await })
    };

    enum Exit {
        Signal(Result<()>),
        Socks5(Result<()>),
        Http(Result<()>),
        Control(Result<()>),
    }

    let exit = if let Some(ref mut ct) = control_task {
        tokio::select! {
            result = &mut socks5_task => Exit::Socks5(
                result.context("SOCKS5 proxy task panicked")?
                    .context("SOCKS5 proxy task failed")
            ),
            result = &mut http_task => Exit::Http(
                result.context("HTTP proxy task panicked")?
                    .context("HTTP proxy task failed")
            ),
            result = ct => Exit::Control(
                result.context("Control API task panicked")?
                    .context("Control API task failed")
            ),
            result = &mut signal_task => Exit::Signal(
                result.context("Signal task panicked")?
                    .context("Signal task failed")
            ),
        }
    } else {
        tokio::select! {
            result = &mut socks5_task => Exit::Socks5(
                result.context("SOCKS5 proxy task panicked")?
                    .context("SOCKS5 proxy task failed")
            ),
            result = &mut http_task => Exit::Http(
                result.context("HTTP proxy task panicked")?
                    .context("HTTP proxy task failed")
            ),
            result = &mut signal_task => Exit::Signal(
                result.context("Signal task panicked")?
                    .context("Signal task failed")
            ),
        }
    };

    let signal_selected = matches!(&exit, Exit::Signal(_));
    let socks5_selected = matches!(&exit, Exit::Socks5(_));
    let http_selected = matches!(&exit, Exit::Http(_));
    let control_selected = matches!(&exit, Exit::Control(_));

    let mut shutdown_result = match exit {
        Exit::Signal(result) => result,
        Exit::Socks5(Ok(())) => Err(anyhow!("SOCKS5 proxy exited unexpectedly")),
        Exit::Socks5(Err(err)) => Err(err),
        Exit::Http(Ok(())) => Err(anyhow!("HTTP proxy exited unexpectedly")),
        Exit::Http(Err(err)) => Err(err),
        Exit::Control(Ok(())) => Err(anyhow!("Control API exited unexpectedly")),
        Exit::Control(Err(err)) => Err(err),
    };

    if let Err(err) = &shutdown_result {
        tracing::error!("{:#}", err);
    }

    tracing::info!("Shutting down...");
    let _ = shutdown_tx.send(());
    ssh_manager.shutdown().await;

    if !signal_selected {
        signal_task.abort();
        let _ = signal_task.await;
    }

    if !socks5_selected {
        merge_shutdown_result(
            &mut shutdown_result,
            join_task(socks5_task, "SOCKS5 proxy").await,
        );
    }

    if !http_selected {
        merge_shutdown_result(
            &mut shutdown_result,
            join_task(http_task, "HTTP proxy").await,
        );
    }

    if !control_selected {
        if let Some(ct) = control_task {
            merge_shutdown_result(&mut shutdown_result, join_task(ct, "Control API").await);
        }
    }

    shutdown_result
}

async fn join_task(task: JoinHandle<Result<()>>, name: &str) -> Result<()> {
    task.await
        .with_context(|| format!("{name} task panicked"))?
        .with_context(|| format!("{name} task failed"))
}

fn merge_shutdown_result(current: &mut Result<()>, next: Result<()>) {
    if let Err(err) = next {
        if current.is_ok() {
            *current = Err(err);
        } else {
            tracing::error!("{:#}", err);
        }
    }
}

async fn bind_listener(host: &str, port: u16, name: &str) -> Result<TcpListener> {
    let bind_addr = format_bind_addr(host, port);
    TcpListener::bind(bind_addr.as_str())
        .await
        .with_context(|| format!("Failed to bind {name} proxy on {bind_addr}"))
}

fn format_bind_addr(host: &str, port: u16) -> String {
    match host.parse::<IpAddr>() {
        Ok(ip) => SocketAddr::new(ip, port).to_string(),
        Err(_) => format!("{host}:{port}"),
    }
}
