use socket2::{SockRef, TcpKeepalive};
use std::time::Duration;
use tokio::net::TcpStream;
use tracing::warn;

const TCP_KEEPALIVE_TIME: Duration = Duration::from_secs(60);

/// Tune a TCP stream for proxy use:
/// - `TCP_NODELAY`: reduces latency for interactive/pipelined traffic.
/// - TCP keepalive: detects dead peers on established connections.
pub fn tune_tcp_stream(stream: &TcpStream) {
    if let Err(err) = stream.set_nodelay(true) {
        warn!("Failed to enable TCP_NODELAY: {}", err);
    }

    let keepalive = tcp_keepalive();
    if let Err(err) = SockRef::from(stream).set_tcp_keepalive(&keepalive) {
        warn!("Failed to enable TCP keepalive: {}", err);
    }
}

/// Fix #11: Variant that additionally sets `SO_RCVBUF` and `SO_SNDBUF` for
/// relay streams where larger socket buffers improve throughput on
/// high-bandwidth or high-latency links.  Pass `buf_size = 0` to skip.
pub fn tune_tcp_stream_with_buffers(stream: &TcpStream, buf_size: usize) {
    tune_tcp_stream(stream);

    if buf_size == 0 {
        return;
    }

    let sock = SockRef::from(stream);
    if let Err(err) = sock.set_recv_buffer_size(buf_size) {
        warn!("Failed to set SO_RCVBUF to {}: {}", buf_size, err);
    }
    if let Err(err) = sock.set_send_buffer_size(buf_size) {
        warn!("Failed to set SO_SNDBUF to {}: {}", buf_size, err);
    }
}

fn tcp_keepalive() -> TcpKeepalive {
    let keepalive = TcpKeepalive::new().with_time(TCP_KEEPALIVE_TIME);
    let keepalive = with_interval(keepalive);
    with_retries(keepalive)
}

#[cfg(any(
    target_os = "android",
    target_os = "dragonfly",
    target_os = "freebsd",
    target_os = "fuchsia",
    target_os = "illumos",
    target_os = "ios",
    target_os = "visionos",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
    target_os = "tvos",
    target_os = "watchos",
    target_os = "windows",
    target_os = "cygwin",
))]
fn with_interval(keepalive: TcpKeepalive) -> TcpKeepalive {
    keepalive.with_interval(Duration::from_secs(60))
}

#[cfg(not(any(
    target_os = "android",
    target_os = "dragonfly",
    target_os = "freebsd",
    target_os = "fuchsia",
    target_os = "illumos",
    target_os = "ios",
    target_os = "visionos",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
    target_os = "tvos",
    target_os = "watchos",
    target_os = "windows",
    target_os = "cygwin",
)))]
fn with_interval(keepalive: TcpKeepalive) -> TcpKeepalive {
    keepalive
}

#[cfg(any(
    target_os = "android",
    target_os = "dragonfly",
    target_os = "freebsd",
    target_os = "fuchsia",
    target_os = "illumos",
    target_os = "ios",
    target_os = "visionos",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
    target_os = "tvos",
    target_os = "watchos",
    target_os = "cygwin",
    target_os = "windows",
))]
fn with_retries(keepalive: TcpKeepalive) -> TcpKeepalive {
    keepalive.with_retries(9)
}

#[cfg(not(any(
    target_os = "android",
    target_os = "dragonfly",
    target_os = "freebsd",
    target_os = "fuchsia",
    target_os = "illumos",
    target_os = "ios",
    target_os = "visionos",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
    target_os = "tvos",
    target_os = "watchos",
    target_os = "cygwin",
    target_os = "windows",
)))]
fn with_retries(keepalive: TcpKeepalive) -> TcpKeepalive {
    keepalive
}
