use crate::config::ConnectionConfig;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};
use tokio::io::{split, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex;
use tokio::time::{interval, sleep_until, MissedTickBehavior, Sleep};
use tokio_util::sync::CancellationToken;

/// Fallback relay buffer size used when no config override is present.
const DEFAULT_RELAY_BUFFER_SIZE: usize = 65536;

#[derive(Clone, Copy, Debug)]
pub struct TunnelPolicy {
    pub idle_timeout: Option<Duration>,
    pub max_duration: Option<Duration>,
    /// Fix #7: Relay copy buffer size in bytes (default 64 KB).
    pub buffer_size: usize,
    /// Fix #8: Per read/write operation timeout. If a single read or write
    /// stalls for longer than this, the relay is torn down. `None` disables it.
    pub rw_timeout: Option<Duration>,
}

impl Default for TunnelPolicy {
    fn default() -> Self {
        Self {
            idle_timeout: None,
            max_duration: None,
            buffer_size: DEFAULT_RELAY_BUFFER_SIZE,
            rw_timeout: None,
        }
    }
}

impl TunnelPolicy {
    pub fn from_connection(config: &ConnectionConfig) -> Self {
        Self {
            idle_timeout: (config.idle_timeout > 0)
                .then(|| Duration::from_secs(config.idle_timeout)),
            max_duration: (config.max_connection_duration > 0)
                .then(|| Duration::from_secs(config.max_connection_duration)),
            buffer_size: config.relay_buffer_size,
            rw_timeout: (config.read_write_timeout > 0)
                .then(|| Duration::from_secs(config.read_write_timeout)),
        }
    }
}

pub struct PolicyStream<T> {
    inner: T,
    idle_timeout: Option<Duration>,
    idle_sleep: Option<Pin<Box<Sleep>>>,
    max_sleep: Option<Pin<Box<Sleep>>>,
}

impl<T> PolicyStream<T> {
    pub fn new(inner: T, policy: TunnelPolicy) -> Self {
        let now = Instant::now();
        let idle_sleep = policy
            .idle_timeout
            .map(|idle| Box::pin(sleep_until((now + idle).into())));
        let max_sleep = policy
            .max_duration
            .map(|duration| Box::pin(sleep_until((now + duration).into())));

        Self {
            inner,
            idle_timeout: policy.idle_timeout,
            idle_sleep,
            max_sleep,
        }
    }

    fn record_activity(&mut self) {
        if let (Some(idle_timeout), Some(idle_sleep)) =
            (self.idle_timeout, self.idle_sleep.as_mut())
        {
            idle_sleep
                .as_mut()
                .reset((Instant::now() + idle_timeout).into());
        }
    }

    fn check_timeouts(&mut self, cx: &mut TaskContext<'_>) -> io::Result<()> {
        if let Some(max_sleep) = self.max_sleep.as_mut() {
            if max_sleep.as_mut().poll(cx).is_ready() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "maximum connection duration reached",
                ));
            }
        }

        if let Some(idle_sleep) = self.idle_sleep.as_mut() {
            if idle_sleep.as_mut().poll(cx).is_ready() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "connection idle timeout",
                ));
            }
        }

        Ok(())
    }
}

impl<T> AsyncRead for PolicyStream<T>
where
    T: AsyncRead + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if let Err(err) = self.check_timeouts(cx) {
            return Poll::Ready(Err(err));
        }

        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                if buf.filled().len() > before {
                    self.record_activity();
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

impl<T> AsyncWrite for PolicyStream<T>
where
    T: AsyncWrite + Unpin,
{
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if let Err(err) = self.check_timeouts(cx) {
            return Poll::Ready(Err(err));
        }

        match Pin::new(&mut self.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(written)) => {
                if written > 0 {
                    self.record_activity();
                }
                Poll::Ready(Ok(written))
            }
            other => other,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        if let Err(err) = self.check_timeouts(cx) {
            return Poll::Ready(Err(err));
        }
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        if let Err(err) = self.check_timeouts(cx) {
            return Poll::Ready(Err(err));
        }
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

pub async fn relay_bidirectional<A, B>(a: A, b: B, policy: TunnelPolicy) -> io::Result<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    B: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let last_activity = Arc::new(Mutex::new(Instant::now()));
    let cancel = CancellationToken::new();

    let (a_read, a_write) = split(a);
    let (b_read, b_write) = split(b);

    // Fix #7: pass configurable buffer_size.
    // Fix #8: pass configurable rw_timeout.
    let mut a_to_b = tokio::spawn(copy_one_way(
        a_read,
        b_write,
        cancel.clone(),
        last_activity.clone(),
        policy.buffer_size,
        policy.rw_timeout,
    ));
    let mut b_to_a = tokio::spawn(copy_one_way(
        b_read,
        a_write,
        cancel.clone(),
        last_activity.clone(),
        policy.buffer_size,
        policy.rw_timeout,
    ));

    let mut a_to_b_done = None;
    let mut b_to_a_done = None;
    let mut timeout_error = None;

    let max_deadline = policy
        .max_duration
        .map(|duration| Instant::now() + duration);
    let mut idle_tick = policy.idle_timeout.map(|idle| {
        let mut tick = interval(idle.min(Duration::from_secs(1)));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        tick
    });

    loop {
        if a_to_b_done.is_some() && b_to_a_done.is_some() {
            break;
        }

        tokio::select! {
            result = &mut a_to_b, if a_to_b_done.is_none() => {
                a_to_b_done = Some(flatten_join(result));
            }
            result = &mut b_to_a, if b_to_a_done.is_none() => {
                b_to_a_done = Some(flatten_join(result));
            }
            _ = async {
                let tick = idle_tick.as_mut().expect("idle tick exists when branch is enabled");
                tick.tick().await;
            }, if idle_tick.is_some() => {
                if let Some(idle_timeout) = policy.idle_timeout {
                    let last = *last_activity.lock().await;
                    if last.elapsed() >= idle_timeout {
                        timeout_error = Some(io::Error::new(io::ErrorKind::TimedOut, "connection idle timeout"));
                        cancel.cancel();
                        break;
                    }
                }
            }
            _ = async {
                if let Some(deadline) = max_deadline {
                    tokio::time::sleep_until(deadline.into()).await;
                }
            }, if max_deadline.is_some() => {
                timeout_error = Some(io::Error::new(io::ErrorKind::TimedOut, "maximum connection duration reached"));
                cancel.cancel();
                break;
            }
        }

        if matches!(a_to_b_done, Some(Err(_))) || matches!(b_to_a_done, Some(Err(_))) {
            cancel.cancel();
            break;
        }
    }

    if a_to_b_done.is_none() {
        a_to_b_done = Some(flatten_join(a_to_b.await));
    }
    if b_to_a_done.is_none() {
        b_to_a_done = Some(flatten_join(b_to_a.await));
    }

    if let Some(err) = timeout_error {
        return Err(err);
    }

    let a_to_b_bytes = a_to_b_done.expect("join result set")?;
    let b_to_a_bytes = b_to_a_done.expect("join result set")?;
    Ok((a_to_b_bytes, b_to_a_bytes))
}

async fn copy_one_way<R, W>(
    mut reader: R,
    mut writer: W,
    cancel: CancellationToken,
    last_activity: Arc<Mutex<Instant>>,
    buffer_size: usize,
    rw_timeout: Option<Duration>,
) -> io::Result<u64>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    // Fix #7: Use a heap-allocated buffer sized from config (default 64 KB).
    let mut buf = vec![0u8; buffer_size];
    let mut transferred = 0u64;

    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                return Ok(transferred);
            }
            read_result = maybe_timeout(rw_timeout, reader.read(&mut buf)) => {
                // Fix #8: Unwrap the optional timeout layer.
                let read = read_result
                    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "read timed out"))??;
                if read == 0 {
                    // Fix #8: Also apply timeout to the shutdown write.
                    maybe_timeout(rw_timeout, writer.shutdown())
                        .await
                        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "shutdown timed out"))??;
                    return Ok(transferred);
                }

                // Fix #8: Apply timeout to the write as well.
                maybe_timeout(rw_timeout, writer.write_all(&buf[..read]))
                    .await
                    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "write timed out"))??;
                transferred += read as u64;
                *last_activity.lock().await = Instant::now();
            }
        }
    }
}

/// Run `fut`, wrapping it in `tokio::time::timeout` only when a duration is given.
async fn maybe_timeout<F, T>(
    duration: Option<Duration>,
    fut: F,
) -> Result<T, tokio::time::error::Elapsed>
where
    F: Future<Output = T>,
{
    match duration {
        Some(d) => tokio::time::timeout(d, fut).await,
        None => Ok(fut.await),
    }
}

fn flatten_join(result: Result<io::Result<u64>, tokio::task::JoinError>) -> io::Result<u64> {
    match result {
        Ok(inner) => inner,
        Err(err) => Err(io::Error::other(format!("relay task join error: {}", err))),
    }
}

#[cfg(test)]
mod tests {
    use super::{relay_bidirectional, PolicyStream, TunnelPolicy};
    use std::io;
    use std::time::Duration;
    use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn relay_transfers_data_without_timeouts() {
        let (left, mut left_peer) = duplex(1024);
        let (right, mut right_peer) = duplex(1024);

        let relay =
            tokio::spawn(
                async move { relay_bidirectional(left, right, TunnelPolicy::default()).await },
            );

        left_peer.write_all(b"ping").await.unwrap();
        let mut buf = [0u8; 4];
        right_peer.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");

        right_peer.write_all(b"pong").await.unwrap();
        let mut buf = [0u8; 4];
        left_peer.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"pong");

        drop(left_peer);
        drop(right_peer);

        let _ = relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn relay_enforces_idle_timeout() {
        let (left, _left_peer) = duplex(64);
        let (right, _right_peer) = duplex(64);

        let err = relay_bidirectional(
            left,
            right,
            TunnelPolicy {
                idle_timeout: Some(Duration::from_millis(100)),
                max_duration: None,
                ..TunnelPolicy::default()
            },
        )
        .await
        .unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn relay_enforces_max_duration() {
        let (left, mut left_peer) = duplex(64);
        let (right, mut right_peer) = duplex(64);

        let relay = tokio::spawn(async move {
            relay_bidirectional(
                left,
                right,
                TunnelPolicy {
                    idle_timeout: None,
                    max_duration: Some(Duration::from_millis(120)),
                    ..TunnelPolicy::default()
                },
            )
            .await
        });

        let traffic = tokio::spawn(async move {
            loop {
                left_peer.write_all(b"x").await?;
                let mut buf = [0u8; 1];
                right_peer.read_exact(&mut buf).await?;
                tokio::task::yield_now().await;
            }
            #[allow(unreachable_code)]
            Ok::<(), io::Error>(())
        });

        let err = relay.await.unwrap().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        traffic.abort();
    }

    #[tokio::test]
    async fn policy_stream_enforces_idle_timeout() {
        let (stream, _peer) = duplex(64);
        let mut stream = PolicyStream::new(
            stream,
            TunnelPolicy {
                idle_timeout: Some(Duration::from_millis(100)),
                max_duration: None,
                ..TunnelPolicy::default()
            },
        );

        let mut buf = [0u8; 1];
        let err = stream.read(&mut buf).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn policy_stream_enforces_max_duration() {
        let (stream, _peer) = duplex(64);
        let mut stream = PolicyStream::new(
            stream,
            TunnelPolicy {
                idle_timeout: None,
                max_duration: Some(Duration::from_millis(100)),
                ..TunnelPolicy::default()
            },
        );

        let mut buf = [0u8; 1];
        let err = stream.read(&mut buf).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }
}
