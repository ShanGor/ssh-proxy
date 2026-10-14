# ssh-proxy

`ssh-proxy` is a small Rust tool that connects to a remote SSH server and exposes local SOCKS5 and HTTP proxy endpoints backed by SSH direct TCP forwarding.

It is designed for personal laptop usage, with stability and simple operation as the main goals.

## Features

- Local SOCKS5 proxy
- Local HTTP proxy
- HTTPS support through HTTP `CONNECT`
- SSH keepalive support
- Reconnect support when a new channel is needed after connection loss
- Three routing modes: `global`, `rules`, and `direct`
- `no_proxy` rules for direct local bypass
- Runtime mode switching via a lightweight local control API (no restart needed)
- GFWList import command to populate `tunnel_rules` from AutoProxy-format lists
- Configurable idle timeout and max connection duration

## How It Works

The process:

1. Loads config from `config.toml` and optional CLI overrides
2. Binds local SOCKS5, HTTP, and (optionally) control API listening ports
3. Connects to the remote SSH server
4. Accepts local proxy requests
5. Routes each connection through the SSH tunnel or directly, based on the active mode and rule lists

## Configuration

Example config is in [`config.example.toml`](/mnt/d/sources/rust/ssh-proxy/config.example.toml).

Typical config:

```toml
[ssh]
host = "example.com"
port = 22
username = "your_username"
private_key = "~/.ssh/id_rsa"
# password = "your_password"

[proxy]
bind_host = "127.0.0.1" # set to "0.0.0.0" to allow LAN clients
socks5_port = 1080
http_port = 8080
mode = "global"       # global | rules | direct
no_proxy = [
    "localhost",
    "127.0.0.1",
    "192.168.*",
    "10.*",
    "*.internal",
    "172.16.0.0/12",
]
# tunnel_rules is only consulted in "rules" mode
tunnel_rules = [
    "*.example.com",
]

[control]
enabled = true
bind = "127.0.0.1:9090"

[connection]
keepalive_interval = 30
reconnect_base_delay = 1
reconnect_max_delay = 60
idle_timeout = 0
max_connection_duration = 0
```

The SOCKS5 and HTTP listeners use the same `proxy.bind_host`. To let other
machines on your LAN connect, set it to `"0.0.0.0"`, restart `ssh-proxy`, and
point clients at this machine's LAN IP, for example `192.168.1.20:1080` for
SOCKS5 or `192.168.1.20:8080` for HTTP. The proxy has no client authentication,
so only expose it to networks you trust.

## Routing Modes

Three modes control how each outbound connection is routed:

| Mode | Default route | Description |
|------|--------------|-------------|
| `global` | Tunnel | All traffic goes through SSH unless the target matches `no_proxy`. This is the default mode and matches the original behavior. |
| `rules` | Direct | Only targets matching `tunnel_rules` go through SSH. `no_proxy` still overrides and forces direct. |
| `direct` | Direct | All traffic goes direct. SSH tunnel is not used regardless of any rules. |

Routing decision priority (evaluated in order):

1. If mode is `direct` → Direct
2. If target matches `no_proxy` → Direct
3. If mode is `global` → Tunnel
4. If mode is `rules` and target matches `tunnel_rules` → Tunnel
5. Otherwise → Direct

## `no_proxy` and `tunnel_rules` Pattern Syntax

Both lists use the same pattern grammar:

- Exact match: `localhost`, `127.0.0.1`
- Domain suffix: `*.aliyun.cn` (matches `foo.aliyun.cn`, `bar.aliyun.cn`)
- IP prefix: `192.168.*` (matches `192.168.1.1`, `192.168.100.50`)
- CIDR: `172.16.0.0/12` (matches the entire subnet)

Matching is host-only; port is not considered.

## Runtime Mode Switching (Control API)

When `[control]` is enabled, a minimal HTTP API runs on `127.0.0.1:9090` (configurable). It lets you switch the active routing mode at runtime without restarting the process. Existing established connections are not affected; only new connections pick up the new mode.

```bash
# Read current mode
curl http://127.0.0.1:9090/mode

# Switch to direct (bypass tunnel entirely)
curl -X POST http://127.0.0.1:9090/mode/direct

# Switch back to global (tunnel everything)
curl -X POST http://127.0.0.1:9090/mode/global

# Switch to rules-based routing
curl -X POST http://127.0.0.1:9090/mode/rules
```

Supported endpoints:

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/mode` | Returns the current mode as plain text |
| `POST` | `/mode/global` | Switch to global tunnel mode |
| `POST` | `/mode/rules` | Switch to rules-based tunnel mode |
| `POST` | `/mode/direct` | Switch to direct (no tunnel) mode |

## Build

```bash
cargo build --release
```

Binary output:

```bash
./target/release/ssh-proxy
```

## Run

Using config file:

```bash
./target/release/ssh-proxy -c config.toml
```

Or with the helper script:

```bash
./start-ssh-proxy.sh
```

You can also override some fields from CLI:

```bash
./target/release/ssh-proxy \
  --config config.toml \
  --ssh-host example.com \
  --ssh-port 22 \
  --ssh-user myuser \
  --socks5-port 1080 \
  --http-port 8080
```

## Usage

### SOCKS5

Use with `curl`:

```bash
curl --socks5 127.0.0.1:1080 http://example.com
curl --socks5 127.0.0.1:1080 https://example.com
curl --proxy socks5h://127.0.0.1:1080 http://example.com
```

Set shell environment:

```bash
export ALL_PROXY=socks5h://127.0.0.1:1080
```

### HTTP Proxy

Use with `curl`:

```bash
curl --proxy http://127.0.0.1:8080 http://example.com
curl --proxy http://127.0.0.1:8080 https://example.com
```

Set shell environment:

```bash
export HTTP_PROXY=http://127.0.0.1:8080
export HTTPS_PROXY=http://127.0.0.1:8080
```

If you want some destinations to bypass the proxy entirely, configure `no_proxy` in `config.toml`.

## Security Model

- Traffic between your device and the SSH server is encrypted by SSH. Local routers, switches, and ISPs on that path can usually see only the SSH server IP and port, connection timing, packet sizes, and total traffic volume.
- Those local-path observers cannot directly inspect proxied HTTP or HTTPS payloads carried inside the SSH tunnel.
- The SSH server can still see the target host and port for each proxied connection.
- For plain `http://` targets, traffic becomes plaintext after it exits the SSH server. The SSH server and the network between the SSH server and the destination can inspect that traffic.
- For `https://` targets, TLS remains end-to-end between the client and the destination website. The SSH server can still see the destination connection metadata, but not the HTTPS application plaintext.
- DNS can still leak locally if the client resolves names before opening the SOCKS connection. When your client supports it, prefer `socks5h://` so hostname resolution is sent through the tunnel instead of being performed locally.
- Current limitation: the client does not verify the SSH server host key. This blocks passive local-path inspection with SSH encryption, but it does not protect against an active man-in-the-middle that can impersonate the SSH server.

## Logs

The app logs startup, SSH connection state, listener startup, and shutdown events through `tracing`.

Typical startup log:

```text
INFO ssh_proxy: Starting ssh-proxy
INFO ssh_proxy: SSH: example.com:22
INFO ssh_proxy: SOCKS5 proxy: 127.0.0.1:1080
INFO ssh_proxy: HTTP proxy: 127.0.0.1:8080
INFO ssh_proxy::ssh::connection: SSH connection established to example.com:22
INFO ssh_proxy::proxy::socks5: SOCKS5 proxy listening on 127.0.0.1:1080
INFO ssh_proxy::proxy::http: HTTP proxy listening on 127.0.0.1:8080
```

## Operational Notes

- The app binds proxy ports before SSH connect. If a local port is already in use, startup fails immediately.
- `idle_timeout = 0` disables idle timeout. This is the recommended setting for long-lived traffic such as SSE.
- `max_connection_duration = 0` means unlimited duration.
- If no authentication method is specified, the app falls back to `~/.ssh/id_rsa`.

## Troubleshooting

Port already in use:

```bash
lsof -nP -iTCP:8080 -sTCP:LISTEN
lsof -nP -iTCP:1080 -sTCP:LISTEN
```

Test HTTP proxy:

```bash
curl -v --proxy http://127.0.0.1:8080 http://example.com
```

Test SOCKS5 proxy:

```bash
curl -v --socks5 127.0.0.1:1080 http://example.com
```

If SSH authentication fails, verify:

- SSH host and username
- private key path or password
- local filesystem permissions on the private key
- remote server reachability on port `22`
