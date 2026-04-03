use crate::config::Config;
use anyhow::{anyhow, bail, Context, Result};
use russh::client::{self, Handle};
use russh::keys::{load_secret_key, PrivateKeyWithHashAlg};
use russh::{ChannelStream, Disconnect};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

pub(crate) trait AsyncIo: AsyncRead + AsyncWrite + Send {}

impl<T> AsyncIo for T where T: AsyncRead + AsyncWrite + Send {}

pub struct BoxedIo {
    inner: Pin<Box<dyn AsyncIo>>,
}

impl BoxedIo {
    pub(crate) fn new<T>(io: T) -> Self
    where
        T: AsyncIo + 'static,
    {
        Self {
            inner: Box::pin(io),
        }
    }
}

impl Unpin for BoxedIo {}

impl AsyncRead for BoxedIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        self.inner.as_mut().poll_read(cx, buf)
    }
}

impl AsyncWrite for BoxedIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.inner.as_mut().poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        self.inner.as_mut().poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<std::io::Result<()>> {
        self.inner.as_mut().poll_shutdown(cx)
    }
}

pub struct SshManager {
    config: Arc<Config>,
    session: Mutex<Option<Handle<ClientHandler>>>,
    connect_lock: Mutex<()>,
    reconnect_attempt: AtomicU32,
    shutdown: AtomicBool,
}

impl SshManager {
    pub fn new(config: Arc<Config>) -> Self {
        Self {
            config,
            session: Mutex::new(None),
            connect_lock: Mutex::new(()),
            reconnect_attempt: AtomicU32::new(0),
            shutdown: AtomicBool::new(false),
        }
    }

    pub async fn connect(&self) -> Result<()> {
        self.ensure_connected().await
    }

    pub async fn create_direct_stream(
        &self,
        host: &str,
        port: u16,
        origin_addr: Option<std::net::SocketAddr>,
    ) -> Result<BoxedIo> {
        if self.shutdown.load(Ordering::SeqCst) {
            bail!("SSH manager is shutting down");
        }

        debug!(
            "Opening SSH direct-tcpip channel to {}:{} (origin={:?})",
            host, port, origin_addr
        );

        for attempt in 0..2 {
            self.ensure_connected().await?;

            let open_result = {
                let session_guard = self.session.lock().await;
                let handle = session_guard
                    .as_ref()
                    .ok_or_else(|| anyhow!("SSH session is not available"))?;
                let (origin_host, origin_port) = origin_addr
                    .map(|addr| (addr.ip().to_string(), u32::from(addr.port())))
                    .unwrap_or_else(|| ("127.0.0.1".to_string(), 0));

                tokio::time::timeout(
                    Duration::from_secs(20),
                    handle.channel_open_direct_tcpip(
                        host,
                        u32::from(port),
                        origin_host,
                        origin_port,
                    ),
                )
                .await
            };

            match open_result {
                Ok(Ok(channel)) => {
                    debug!("SSH direct-tcpip channel opened for {}:{}", host, port);
                    self.reconnect_attempt.store(0, Ordering::SeqCst);
                    return Ok(BoxedIo::new(TunnelStream::new(channel.into_stream())));
                }
                Err(_) if attempt == 0 => {
                    warn!(
                        "Timed out opening SSH channel to {}:{} on first attempt. Reconnecting...",
                        host, port
                    );
                    self.invalidate_session().await;
                }
                Err(_) => {
                    bail!(
                        "Timed out opening SSH direct-tcpip channel to {}:{}",
                        host,
                        port
                    );
                }
                Ok(Err(err)) if attempt == 0 => {
                    warn!(
                        "Failed to open SSH channel to {}:{}: {}. Reconnecting...",
                        host, port, err
                    );
                    self.invalidate_session().await;
                }
                Ok(Err(err)) => {
                    return Err(err).with_context(|| {
                        format!(
                            "Failed to open SSH direct-tcpip channel to {}:{}",
                            host, port
                        )
                    });
                }
            }
        }

        bail!("Failed to establish SSH tunnel to {}:{}", host, port)
    }

    async fn ensure_connected(&self) -> Result<()> {
        if self.shutdown.load(Ordering::SeqCst) {
            bail!("SSH manager is shutting down");
        }

        {
            let session_guard = self.session.lock().await;
            if let Some(session) = session_guard.as_ref() {
                if !session.is_closed() {
                    return Ok(());
                }
            }
        }

        let _connect_guard = self.connect_lock.lock().await;

        loop {
            {
                let session_guard = self.session.lock().await;
                if let Some(session) = session_guard.as_ref() {
                    if !session.is_closed() {
                        return Ok(());
                    }
                }
            }

            if self.shutdown.load(Ordering::SeqCst) {
                bail!("SSH manager is shutting down");
            }

            let attempt = self.reconnect_attempt.fetch_add(1, Ordering::SeqCst);
            let delay = if attempt == 0 {
                0
            } else {
                self.calculate_reconnect_delay(attempt - 1)
            };

            if delay > 0 {
                info!(
                    "Reconnecting SSH session (attempt {}), waiting {}s...",
                    attempt + 1,
                    delay
                );
                tokio::time::sleep(Duration::from_secs(delay)).await;
            }

            debug!(
                "Connecting SSH session to {}:{}",
                self.config.ssh.host, self.config.ssh.port
            );
            match self.connect_once().await {
                Ok(session) => {
                    let mut session_guard = self.session.lock().await;
                    *session_guard = Some(session);
                    self.reconnect_attempt.store(0, Ordering::SeqCst);
                    return Ok(());
                }
                Err(err) => {
                    warn!("SSH connect attempt {} failed: {:#}", attempt + 1, err);
                }
            }
        }
    }

    async fn connect_once(&self) -> Result<Handle<ClientHandler>> {
        let mut client_config = client::Config {
            nodelay: true,
            keepalive_interval: Some(Duration::from_secs(
                self.config.connection.keepalive_interval,
            )),
            keepalive_max: 3,
            inactivity_timeout: None,
            ..Default::default()
        };
        client_config.preferred = Default::default();

        let mut session = client::connect(
            Arc::new(client_config),
            (self.config.ssh.host.as_str(), self.config.ssh.port),
            ClientHandler,
        )
        .await
        .with_context(|| {
            format!(
                "Failed to connect to SSH server {}:{}",
                self.config.ssh.host, self.config.ssh.port
            )
        })?;

        if let Some(password) = &self.config.ssh.password {
            let auth = session
                .authenticate_password(self.config.ssh.username.clone(), password.clone())
                .await
                .context("Password authentication failed")?;

            if !auth.success() {
                bail!("Password authentication failed");
            }
        } else if let Some(key_path) = &self.config.ssh.private_key {
            let key_path = shellexpand::tilde(&key_path.to_string_lossy()).to_string();
            let key_pair = load_secret_key(&key_path, None)
                .with_context(|| format!("Failed to load key: {}", key_path))?;
            let rsa_hash = session.best_supported_rsa_hash().await?;
            let auth = session
                .authenticate_publickey(
                    self.config.ssh.username.clone(),
                    PrivateKeyWithHashAlg::new(Arc::new(key_pair), rsa_hash.flatten()),
                )
                .await
                .with_context(|| {
                    format!("Public key authentication failed with key: {}", key_path)
                })?;

            if !auth.success() {
                bail!("Public key authentication failed");
            }
        } else {
            bail!("No authentication method configured");
        }

        debug!("SSH authentication successful");
        info!(
            "SSH connection established to {}:{}",
            self.config.ssh.host, self.config.ssh.port
        );
        Ok(session)
    }

    fn calculate_reconnect_delay(&self, attempt: u32) -> u64 {
        let base = self.config.connection.reconnect_base_delay;
        let max = self.config.connection.reconnect_max_delay;
        let delay = base * 2u64.pow(attempt.min(6));
        delay.min(max)
    }

    async fn invalidate_session(&self) {
        let mut session_guard = self.session.lock().await;
        *session_guard = None;
    }

    pub async fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let mut session_guard = self.session.lock().await;
        if let Some(session) = session_guard.take() {
            let _ = session
                .disconnect(Disconnect::ByApplication, "Shutting down", "en")
                .await;
        }
    }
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

struct TunnelStream {
    inner: ChannelStream<russh::client::Msg>,
}

impl TunnelStream {
    fn new(inner: ChannelStream<russh::client::Msg>) -> Self {
        Self { inner }
    }
}

impl AsyncRead for TunnelStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for TunnelStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
