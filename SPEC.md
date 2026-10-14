# SSH Proxy - 需求规格文档

## 1. 项目概述

一个基于 Rust 的 SSH 代理工具，通过 SSH 隧道在本地提供 SOCKS5 和 HTTP 代理服务。

### 1.1 核心目标

- **稳定性优先**：连接稳定不中断，自动重连
- **长连接支持**：正确处理 SSE (Server-Sent Events) 等长连接场景
- **简单易用**：面向个人 Laptop 使用场景

### 1.2 非目标

- 不需要连接池（连接数有限）
- 不需要高性能优化
- 不需要分布式部署

---

## 2. 功能需求

### 2.1 核心功能

| 功能 | 描述 | 优先级 |
|------|------|--------|
| SOCKS5 代理 | 在本地端口提供 SOCKS5 代理服务 | P0 |
| HTTP 代理 | 在本地端口提供 HTTP 代理服务 | P0 |
| 代理监听地址 | 可配置 SOCKS5 和 HTTP 代理绑定的主机地址，默认仅监听本机回环地址 | P1 |
| HTTPS 支持 | HTTP 代理通过 CONNECT 方法支持 HTTPS | P0 |
| SSH 连接管理 | 建立、维护、重连 SSH 连接 | P0 |
| 配置管理 | 支持配置文件和命令行参数 | P1 |
| no_proxy 支持 | 支持跳过代理的目标地址配置 | P1 |
| 路由模式 | 支持 global / rules / direct 三种路由模式 | P1 |
| 运行时控制 API | 通过本地 HTTP API 动态切换路由模式 | P1 |
| GFWList 导入 | 从 GFWList 文件导入规则到 tunnel_rules | P2 |

### 2.2 稳定性需求

| 需求 | 描述 | 优先级 |
|------|------|--------|
| 自动重连 | SSH 连接断开后自动重连 | P0 |
| 心跳保活 | 定期发送心跳包保持连接活跃 | P0 |
| 连接超时处理 | 合理的超时配置，避免假死 | P0 |
| 优雅关闭 | 收到终止信号时正确清理资源 | P1 |

### 2.3 长连接需求

| 需求 | 描述 | 优先级 |
|------|------|--------|
| SSE 支持 | 不因长时间无数据传输而断开连接 | P0 |
| 空闲超时 | 可配置的空闲超时，默认禁用或设置较长 | P0 |
| 数据流保持 | 有数据流动时保持连接，不强制中断 | P0 |

---

## 3. 架构设计

### 3.1 系统架构

```
┌─────────────────────────────────────────────────────────┐
│                      ssh-proxy                          │
├─────────────────────────────────────────────────────────┤
│  ┌─────────────┐    ┌─────────────┐  ┌───────────────┐  │
│  │ SOCKS5      │    │ HTTP        │  │ Control API   │  │
│  │ Listener    │    │ Listener    │  │ (Port 9090)   │  │
│  │ (Port 1080) │    │ (Port 8080) │  └──────┬────────┘  │
│  └──────┬──────┘    └──────┬──────┘         │           │
│         │                  │                │           │
│         ▼                  ▼                ▼           │
│  ┌─────────────────────────────────────────────────┐   │
│  │              Routing Engine                     │   │
│  │  - ProxyMode: global / rules / direct           │   │
│  │  - no_proxy rules (always direct)               │   │
│  │  - tunnel_rules (used in rules mode)            │   │
│  │  - Runtime mode switching via Control API       │   │
│  └────────────────────┬──────────────────┬─────────┘   │
│                       │ Tunnel           │ Direct       │
│                       ▼                  ▼             │
│  ┌──────────────────────────┐  ┌──────────────────────┐ │
│  │   SSH Connection         │  │  Direct TCP Connect  │ │
│  │  - 连接管理               │  │  (no SSH tunnel)     │ │
│  │  - 自动重连               │  └──────────────────────┘ │
│  │  - 心跳保活               │                          │
│  │  - Channel 创建           │                          │
│  └──────────────┬───────────┘                          │
└─────────────────┼───────────────────────────────────────┘
                  │
                  ▼
          ┌──────────────┐
          │  SSH Server  │
          │  (Remote)    │
          └──────────────┘
```

### 3.2 模块划分

```
ssh-proxy/
├── src/
│   ├── main.rs           # 入口，配置解析，启动 Control API，import 子命令
│   ├── config.rs         # 配置结构定义，ProxyMode，ControlConfig，规则解析
│   ├── control.rs        # 轻量级 HTTP 控制 API（GET/POST /mode）
│   ├── gfwlist.rs        # GFWList 解析器，转换为 tunnel_rules 格式
│   ├── ssh/
│   │   ├── mod.rs
│   │   └── connection.rs # SSH 连接管理，Channel 封装
│   ├── proxy/
│   │   ├── mod.rs
│   │   ├── routing.rs    # RoutingState，RouteDecision，路由决策逻辑
│   │   ├── socks5.rs     # SOCKS5 代理实现
│   │   └── http.rs       # HTTP 代理实现
│   └── utils/
│       ├── mod.rs
│       └── signal.rs     # 信号处理
├── Cargo.toml
├── config.example.toml
└── SPEC.md
```

### 3.3 数据流

#### SOCKS5 代理流程

```
Client                    ssh-proxy                    SSH Server
   │                          │                            │
   │── SOCKS5 Handshake ─────▶│                            │
   │◀── SOCKS5 Response ──────│                            │
   │── CONNECT Request ──────▶│                            │
   │                          │── SSH Channel Open ───────▶│
   │                          │◀── Channel Opened ─────────│
   │◀── CONNECT Success ──────│                            │
   │◀─────────── Data ────────│◀─────── Data ──────────────│
   │─────────── Data ────────▶│─────── Data ──────────────▶│
```

#### HTTP CONNECT 代理流程

```
Client                    ssh-proxy                    SSH Server
   │                          │                            │
   │── CONNECT host:443 ─────▶│                            │
   │                          │── SSH Channel Open ───────▶│
   │                          │◀── Channel Opened ─────────│
   │◀── 200 Connection ───────│                            │
   │◀─────────── Data ────────│◀─────── Data ──────────────│
   │─────────── Data ────────▶│─────── Data ──────────────▶│
```

---

## 4. 详细设计

### 4.1 SSH 连接管理

#### 4.1.1 连接状态

```rust
enum ConnectionState {
    Disconnected,
    Connecting,
    Connected,
    Reconnecting { attempt: u32 },
}
```

#### 4.1.2 重连策略

- 指数退避：1s, 2s, 4s, 8s, ... 最大 60s
- 最大重试次数：无限（用户需手动终止）
- 重连时拒绝新连接，已有连接优雅关闭

#### 4.1.3 心跳机制

- **SSH Keepalive**：使用 SSH 协议内置 keepalive
- 间隔：30 秒（可配置）
- 连续失败 3 次判定连接断开

#### 4.1.4 连接创建策略

```
每个客户端连接:
  1. 获取或创建 SSH Session
  2. 在 Session 上创建新的 Channel
  3. 通过 Channel 转发数据
```

### 4.2 代理实现

#### 4.2.1 SOCKS5 代理

- 实现完整的 SOCKS5 协议 (RFC 1928)
- 支持无认证模式
- 支持 CONNECT 命令
- 支持 IPv4/IPv6/域名地址类型

#### 4.2.2 HTTP 代理

- 支持 HTTP/1.1
- 支持 CONNECT 方法（用于 HTTPS）
- **支持普通 HTTP 请求转发**
- 正确处理 HTTP 头部解析

#### 4.2.3 代理监听地址

- `[proxy].bind_host` 配置 SOCKS5 和 HTTP 代理共同绑定的主机地址
- 默认值为 `127.0.0.1`，保持代理仅供本机使用
- 配置为 `0.0.0.0` 时，代理监听所有 IPv4 网络接口，可供局域网内其他主机连接
- 控制 API 仍由 `[control].bind` 单独配置

### 4.3 长连接处理

#### 4.3.1 问题分析

SSE 等长连接的特点：
- 连接持续时间长（可能数小时）
- 数据可能是单向流动
- 可能有长时间空闲期

#### 4.3.2 解决方案

1. **可配置空闲超时**
   - 默认禁用（idle_timeout = 0）
   - 用户可设置空闲超时时间（秒）
   - 超时后主动断开连接

2. **最大连接时长**
   - 默认无限制（max_connection_duration = 0）
   - 用户可设置最大连接时长（秒）
   - 达到时长后主动断开连接

3. **TCP Keepalive**
   - 启用 TCP keepalive
   - 间隔：60 秒
   - 探测次数：9 次

4. **数据流检测**
   - 只要有数据流动，空闲计时器重置
   - 连接时长计时器独立于数据流

5. **缓冲区管理**
   - 使用合理的缓冲区大小（8KB）
   - 避免阻塞

### 4.4 配置设计

#### 4.4.1 配置文件 (config.toml)

```toml
[ssh]
host = "example.com"
port = 22
username = "user"
# 私钥路径，二选一
private_key = "~/.ssh/id_rsa"
# 或密码
# password = "password"

[proxy]
bind_host = "127.0.0.1"
socks5_port = 1080
http_port = 8080

# 路由模式：global（默认）| rules | direct
mode = "global"

# no_proxy 列表，匹配的目标地址将直连，不走代理
# 支持以下格式：
# - 精确匹配: localhost, 127.0.0.1
# - 后缀通配: *.aliyun.cn (匹配 foo.aliyun.cn, bar.aliyun.cn)
# - 前缀通配: 192.168.* (匹配 192.168.1.1, 192.168.100.50)
# - CIDR: 172.16.0.0/12 (匹配整个网段)
no_proxy = [
    "localhost",
    "127.0.0.1",
    "192.168.*",
    "10.*",
    "*.aliyun.cn",
    "*.internal",
    "172.16.0.0/12",
]

# tunnel_rules: 仅在 mode = "rules" 时生效
# 匹配的目标地址走 SSH 隧道，其余直连
# 格式与 no_proxy 相同
tunnel_rules = [
    "*.example.com",
    "api.internal",
]

[connection]
keepalive_interval = 30      # 秒
reconnect_base_delay = 1     # 秒
reconnect_max_delay = 60     # 秒
idle_timeout = 0             # 空闲超时，0 表示禁用（秒）
max_connection_duration = 0  # 最大连接时长，0 表示无限制（秒）

[control]
enabled = true
bind = "127.0.0.1:9090"
```

#### 4.4.2 命令行参数

```
ssh-proxy [OPTIONS]
ssh-proxy import -c <FILE> --gfw <FILE>

Commands:
  import    从 GFWList 文件导入规则到配置文件的 tunnel_rules

Options:
  -c, --config <FILE>  配置文件路径
  --ssh-host <HOST>    SSH 服务器地址
  --ssh-port <PORT>    SSH 服务器端口 [default: 22]
  --ssh-user <USER>    SSH 用户名
  --socks5-port <PORT> SOCKS5 代理端口 [default: 1080]
  --http-port <PORT>   HTTP 代理端口 [default: 8080]
  -h, --help           显示帮助信息

Import Options:
  -c, --config <FILE>  要更新的配置文件路径（必需）
  --gfw <FILE>         GFWList 文件路径（UTF-16 LE 编码的 .txt 文件）
```

### 4.5 路由模式

#### 4.5.1 模式定义

| 模式 | 说明 |
|------|------|
| `global` | 所有流量走 SSH 隧道，`no_proxy` 中的主机直连（默认） |
| `rules` | 仅 `tunnel_rules` 中匹配的主机走 SSH 隧道，其余直连 |
| `direct` | 所有流量直连，不使用 SSH 隧道 |

#### 4.5.2 路由决策优先级

每次新连接到来时，按以下顺序决定路由：

| 优先级 | 条件 | 结果 |
|--------|------|------|
| 1 | 模式为 `direct` | 直连 |
| 2 | 目标主机匹配 `no_proxy` | 直连 |
| 3 | 模式为 `global` | SSH 隧道 |
| 4 | 模式为 `rules` 且目标匹配 `tunnel_rules` | SSH 隧道 |
| 5 | 其他情况 | 直连 |

#### 4.5.3 模式切换

- 模式切换**仅影响新连接**，已建立的连接不受影响，直到自然关闭
- 可通过配置文件设置初始模式（`mode` 字段），也可在运行时通过 Control API 切换
- SSH 连接在启动时始终建立（即使当前为 `direct` 模式），以便随时切换回隧道模式

### 4.6 Control API

#### 4.6.1 概述

轻量级 HTTP API，绑定在本地回环地址，用于运行时查询和切换路由模式，无需重启进程。

- 默认监听：`127.0.0.1:9090`
- 可通过 `[control]` 配置节启用/禁用，或修改绑定地址
- 仅使用已有依赖（`hyper` + `tokio`），无额外依赖

#### 4.6.2 API 端点

| 方法 | 路径 | 说明 | 返回 |
|------|------|------|------|
| `GET` | `/mode` | 查询当前路由模式 | `200 OK`，body: `global` / `rules` / `direct`（纯文本） |
| `POST` | `/mode/global` | 切换到 global 模式 | `200 OK`，body: `ok` |
| `POST` | `/mode/rules` | 切换到 rules 模式 | `200 OK`，body: `ok` |
| `POST` | `/mode/direct` | 切换到 direct 模式 | `200 OK`，body: `ok` |

#### 4.6.3 使用示例

```bash
# 查询当前模式
curl http://127.0.0.1:9090/mode

# 切换到 direct 模式（暂停隧道代理）
curl -X POST http://127.0.0.1:9090/mode/direct

# 切换回 global 模式
curl -X POST http://127.0.0.1:9090/mode/global
```

### 4.7 no_proxy 匹配规则

#### 4.7.1 匹配优先级

匹配按以下顺序进行，首次匹配成功即停止：

1. **精确匹配** - 完全相同的域名或 IP
2. **CIDR 匹配** - IP 地址在指定网段内
3. **通配符匹配** - 支持 `*` 通配符

#### 4.7.2 匹配规则详解

| 格式 | 示例 | 说明 |
|------|------|------|
| 精确匹配 | `localhost` | 完全匹配该字符串 |
| 精确匹配 | `127.0.0.1` | 完全匹配该 IP |
| 后缀通配 | `*.aliyun.cn` | 匹配所有以 `.aliyun.cn` 结尾的域名 |
| 前缀通配 | `192.168.*` | 匹配所有以 `192.168.` 开头的 IP |
| 前缀通配 | `10.*` | 匹配所有以 `10.` 开头的 IP |
| CIDR | `172.16.0.0/12` | 匹配该网段内的所有 IP |

#### 4.7.3 匹配示例

```
配置: no_proxy = ["localhost", "*.internal", "192.168.*", "10.0.0.0/8"]

请求目标              匹配结果
─────────────────────────────────
localhost            ✅ 精确匹配
api.internal         ✅ 后缀通配
foo.bar.internal     ✅ 后缀通配
192.168.1.1          ✅ 前缀通配
192.168.100.50       ✅ 前缀通配
10.0.0.1             ✅ CIDR 匹配
10.255.255.255       ✅ CIDR 匹配
example.com          ❌ 不匹配，走代理
172.16.0.1           ❌ 不匹配，走代理
```

#### 4.7.4 实现要点

1. **域名匹配**：仅支持后缀通配 (`*.domain`)，不支持中间通配
2. **IP 匹配**：支持前缀通配 (`192.168.*`) 和 CIDR (`192.168.0.0/16`)
3. **大小写**：域名匹配不区分大小写
4. **端口**：no_proxy 规则不区分端口，仅匹配主机部分
5. **IPv6**：支持 IPv6 地址的精确匹配和 CIDR 匹配

### 4.8 GFWList 导入

#### 4.8.1 概述

GFWList 是一个广泛使用的被墙域名列表，采用 AutoProxy 规则格式。`ssh-proxy import` 命令可将 GFWList 文件转换为 `tunnel_rules` 格式并合并到配置文件中。

#### 4.8.2 使用方法

```bash
# 从 GFWList 导入规则到配置文件
ssh-proxy import -c config.toml --gfw gfwlist.txt
```

执行后：
1. 解析 GFWList 文件（UTF-16 LE 编码）
2. 转换规则格式（见下文）
3. 与配置文件中已有的 `tunnel_rules` 合并（去重、排序）
4. 更新配置文件，保留其他配置节和注释

#### 4.8.3 规则转换逻辑

| GFWList 规则 | 转换结果 | 说明 |
|-------------|---------|------|
| `\|\|example.com` | `*.example.com` | 域名及其所有子域名 |
| `\|\|sub.example.com` | `*.sub.example.com` | 子域名及其下级 |
| `\|\|cdn*.i-scmp.com` | `*.i-scmp.com` | 中间通配符折叠为父域名后缀 |
| `\|http://host/path` | `host` | URL 规则提取主机名（精确匹配） |
| `\|http://*.pimg.tw/` | `*.pimg.tw` | URL 中的通配符保留 |
| `@@\|\|...` | 跳过 | 白名单规则不导入 |
| `! 注释` | 跳过 | 注释行忽略 |
| `/regex/` | 手动处理 | 正则规则特殊处理（仅 blogspot 一条） |

#### 4.8.4 设计要点

- **幂等性**：多次执行不会产生重复规则
- **保留注释**：使用 `toml_edit` 库更新配置，保留其他节的注释
- **合并策略**：已有规则优先，新规则追加后整体排序
- **编码支持**：自动处理 UTF-16 LE 编码（GFWList 标准格式）

---

## 5. 错误处理

### 5.1 错误类型

| 错误 | 处理方式 |
|------|----------|
| SSH 连接失败 | 自动重连 |
| SSH 认证失败 | 退出程序，提示用户 |
| Channel 创建失败 | 返回错误给客户端 |
| 数据传输错误 | 关闭当前连接，不影响其他连接 |
| 配置错误 | 退出程序，提示用户 |

### 5.2 日志

- 使用 `tracing` crate
- 日志级别：ERROR, WARN, INFO, DEBUG, TRACE
- 默认级别：INFO
- 支持输出到文件或标准输出

### 5.3 HTTP 明文代理实现

HTTP 明文代理处理流程：

```
Client                    ssh-proxy                    Target Server
   │                          │                            │
   │── GET http://example ───▶│                            │
   │                          │── SSH Channel Open ───────▶│
   │                          │── HTTP Request ───────────▶│
   │                          │◀── HTTP Response ──────────│
   │◀── HTTP Response ────────│                            │
   │                          │── Close Channel ──────────▶│
```

实现要点：
- 解析 HTTP 请求行获取目标地址
- 解析 Host 头确定目标主机
- 移除 Proxy 相关头部
- 转发请求并流式返回响应
- 支持 HTTP/1.1 持久连接（可选）

---

## 6. 依赖选择

| 依赖 | 版本 | 用途 |
|------|------|------|
| tokio | 1.x | 异步运行时 |
| russh | 0.59 | SSH 连接（纯 Rust，异步原生，性能优于 ssh2） |
| tracing | 0.1 | 日志 |
| tracing-subscriber | 0.3 | 日志订阅 |
| clap | 4.x | 命令行参数 |
| serde | 1.x | 配置序列化 |
| toml | 0.8 | 配置文件解析 |
| toml_edit | 0.22 | 配置文件更新（保留注释） |
| anyhow | 1.x | 错误处理 |
| thiserror | 1.x | 自定义错误 |
| url | 2.x | URL 解析 |
| shellexpand | 3.x | 路径展开 |
| ipnet | 2.x | CIDR 网段匹配 |

---

## 7. 测试计划

### 7.1 单元测试

- SOCKS5 协议解析
- HTTP CONNECT 解析
- 配置解析

### 7.2 集成测试

- SOCKS5 代理功能
- HTTP 代理功能
- HTTPS 支持
- 长连接稳定性
- 自动重连

### 7.3 手动测试场景

- [ ] curl 通过 SOCKS5 代理访问 HTTP 网站
- [ ] curl 通过 SOCKS5 代理访问 HTTPS 网站
- [ ] curl 通过 HTTP 代理访问 HTTPS 网站
- [ ] 浏览器配置代理访问各种网站
- [ ] SSE 长连接测试（保持 1 小时以上）
- [ ] 断开网络后恢复，验证自动重连
- [ ] SSH 服务器重启，验证自动重连

---

## 8. 开发计划

### Phase 1: 基础框架
- [ ] 项目初始化
- [ ] 配置管理
- [ ] SSH 连接基础功能

### Phase 2: 代理实现
- [ ] SOCKS5 代理
- [ ] HTTP CONNECT 代理

### Phase 3: 稳定性
- [ ] 自动重连
- [ ] 心跳保活
- [ ] 长连接支持

### Phase 4: 完善
- [ ] 日志系统
- [ ] 错误处理
- [ ] 文档

---

## 9. 已确认决策

| 问题 | 决策 |
|------|------|
| 是否支持 HTTP 明文代理？ | **是**，支持普通 HTTP 请求转发 |
| 是否支持 SOCKS5 认证？ | **否**，仅支持无认证模式 |
| 是否支持多个 SSH 服务器？ | **否**，仅支持单个 SSH 服务器 |
| 空闲超时策略？ | **可配置**，默认禁用（0） |
| 最大连接时长？ | **可配置**，默认无限制（0） |
| no_proxy 配置格式？ | **简单列表格式**，自动识别精确/通配/CIDR |
| no_proxy 通配符支持？ | 域名后缀通配 (`*.domain`)，IP 前缀通配 (`192.168.*`)，CIDR |
| 路由模式？ | **三种模式**：`global`（默认）、`rules`、`direct`，可运行时切换 |
| tunnel_rules 格式？ | 与 no_proxy 相同格式，仅在 `rules` 模式下生效 |
| direct 模式下是否保持 SSH 连接？ | **是**，SSH 始终在启动时建立，以便随时切换回隧道模式 |
| 控制 API 是否默认启用？ | **是**，默认绑定 `127.0.0.1:9090`，可在配置中禁用 |
| 模式切换影响范围？ | **仅影响新连接**，已有连接不受影响直至自然关闭 |
| GFWList 导入方式？ | **独立子命令** `ssh-proxy import`，不修改运行时代理逻辑 |
| GFWList 规则转换？ | `\|\|domain` → `*.domain`，URL 规则提取主机，白名单跳过 |
| 配置文件更新方式？ | 使用 `toml_edit` 保留注释，合并后去重排序 |
