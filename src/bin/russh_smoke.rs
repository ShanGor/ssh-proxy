use anyhow::{bail, Context, Result};
use clap::Parser;
use russh::client;
use russh::keys::{load_secret_key, PrivateKeyWithHashAlg};
use russh::Disconnect;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Parser, Debug)]
struct Args {
    #[arg(long)]
    ssh_host: String,
    #[arg(long, default_value_t = 22)]
    ssh_port: u16,
    #[arg(long)]
    ssh_user: String,
    #[arg(long)]
    private_key: String,
    #[arg(long)]
    target_host: String,
    #[arg(long)]
    target_port: u16,
}

#[derive(Clone, Default)]
struct ClientHandler;

impl client::Handler for ClientHandler {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        _server_public_key: &russh::keys::ssh_key::PublicKey,
    ) -> Result<bool, Self::Error> {
        Ok(true)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let config = client::Config {
        nodelay: true,
        keepalive_interval: Some(Duration::from_secs(30)),
        keepalive_max: 3,
        inactivity_timeout: None,
        ..Default::default()
    };

    eprintln!("connecting ssh...");
    let mut session = client::connect(
        Arc::new(config),
        (args.ssh_host.as_str(), args.ssh_port),
        ClientHandler,
    )
    .await
    .context("ssh connect failed")?;

    let key = load_secret_key(&args.private_key, None)
        .with_context(|| format!("failed to load key {}", args.private_key))?;
    let rsa_hash = session.best_supported_rsa_hash().await?;
    let auth = session
        .authenticate_publickey(
            args.ssh_user,
            PrivateKeyWithHashAlg::new(Arc::new(key), rsa_hash.flatten()),
        )
        .await
        .context("publickey auth failed")?;
    if !auth.success() {
        bail!("authentication failed");
    }
    eprintln!("authenticated");

    eprintln!("opening direct-tcpip...");
    let channel = tokio::time::timeout(
        Duration::from_secs(15),
        session.channel_open_direct_tcpip(
            args.target_host.clone(),
            u32::from(args.target_port),
            "127.0.0.1",
            0,
        ),
    )
    .await
    .context("channel_open_direct_tcpip timed out")?
    .context("channel_open_direct_tcpip failed")?;
    eprintln!("channel open ok");

    let mut stream = channel.into_stream();
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n")
        .await
        .context("write failed")?;
    stream.flush().await.context("flush failed")?;

    let mut buf = vec![0u8; 1024];
    let n = tokio::time::timeout(Duration::from_secs(15), stream.read(&mut buf))
        .await
        .context("read timed out")?
        .context("read failed")?;
    eprintln!("read {} bytes", n);
    if n > 0 {
        eprintln!("{}", String::from_utf8_lossy(&buf[..n]));
    }

    let _ = session
        .disconnect(Disconnect::ByApplication, "done", "en")
        .await;
    Ok(())
}
