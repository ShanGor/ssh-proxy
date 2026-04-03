use anyhow::{Context, Result};
use serde::Deserialize;
use std::net::IpAddr;
use std::path::PathBuf;

#[derive(Debug, Clone, Deserialize, Default)]
pub struct Config {
    #[serde(default)]
    pub ssh: SshConfig,
    #[serde(default)]
    pub proxy: ProxyConfig,
    #[serde(default)]
    pub control: ControlConfig,
    #[serde(default)]
    pub connection: ConnectionConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SshConfig {
    #[serde(default)]
    pub host: String,
    #[serde(default = "default_ssh_port")]
    pub port: u16,
    #[serde(default)]
    pub username: String,
    pub private_key: Option<PathBuf>,
    pub password: Option<String>,
}

fn default_ssh_port() -> u16 {
    22
}

impl Default for SshConfig {
    fn default() -> Self {
        Self {
            host: String::new(),
            port: 22,
            username: String::new(),
            private_key: None,
            password: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ProxyConfig {
    #[serde(default = "default_socks5_port")]
    pub socks5_port: u16,
    #[serde(default = "default_http_port")]
    pub http_port: u16,
    #[serde(default)]
    pub mode: ProxyMode,
    #[serde(default)]
    pub no_proxy: Vec<String>,
    #[serde(default)]
    pub tunnel_rules: Vec<String>,
}

fn default_socks5_port() -> u16 {
    1080
}

fn default_http_port() -> u16 {
    8080
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            socks5_port: 1080,
            http_port: 8080,
            mode: ProxyMode::default(),
            no_proxy: Vec::new(),
            tunnel_rules: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Default, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum ProxyMode {
    #[default]
    Global,
    Rules,
    Direct,
}

impl ProxyMode {
    pub fn as_str(self) -> &'static str {
        match self {
            ProxyMode::Global => "global",
            ProxyMode::Rules => "rules",
            ProxyMode::Direct => "direct",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ControlConfig {
    #[serde(default = "default_control_enabled")]
    pub enabled: bool,
    #[serde(default = "default_control_bind")]
    pub bind: String,
}

fn default_control_enabled() -> bool {
    true
}

fn default_control_bind() -> String {
    "127.0.0.1:9090".to_string()
}

impl Default for ControlConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            bind: default_control_bind(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ConnectionConfig {
    #[serde(default = "default_keepalive_interval")]
    pub keepalive_interval: u64,
    #[serde(default = "default_reconnect_base_delay")]
    pub reconnect_base_delay: u64,
    #[serde(default = "default_reconnect_max_delay")]
    pub reconnect_max_delay: u64,
    #[serde(default)]
    pub idle_timeout: u64,
    #[serde(default)]
    pub max_connection_duration: u64,
}

fn default_keepalive_interval() -> u64 {
    30
}

fn default_reconnect_base_delay() -> u64 {
    1
}

fn default_reconnect_max_delay() -> u64 {
    60
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            keepalive_interval: 30,
            reconnect_base_delay: 1,
            reconnect_max_delay: 60,
            idle_timeout: 0,
            max_connection_duration: 0,
        }
    }
}

impl Config {
    pub fn load(args: &crate::Cli) -> Result<Self> {
        let mut config = if let Some(config_path) = &args.config {
            let content = std::fs::read_to_string(config_path)
                .with_context(|| format!("Failed to read config file: {}", config_path))?;
            toml::from_str::<Config>(&content)
                .with_context(|| format!("Failed to parse config file: {}", config_path))?
        } else {
            Config::default()
        };

        if let Some(host) = &args.ssh_host {
            config.ssh.host = host.clone();
        }
        if let Some(port) = args.ssh_port {
            config.ssh.port = port;
        }
        if let Some(user) = &args.ssh_user {
            config.ssh.username = user.clone();
        }
        if let Some(port) = args.socks5_port {
            config.proxy.socks5_port = port;
        }
        if let Some(port) = args.http_port {
            config.proxy.http_port = port;
        }

        if config.ssh.host.is_empty() {
            anyhow::bail!("SSH host is required");
        }
        if config.ssh.username.is_empty() {
            anyhow::bail!("SSH username is required");
        }
        if config.ssh.private_key.is_none() && config.ssh.password.is_none() {
            config.ssh.private_key = Some(PathBuf::from(
                shellexpand::tilde("~/.ssh/id_rsa").to_string(),
            ));
        }

        Ok(config)
    }
}

#[derive(Debug, Clone)]
pub enum HostRule {
    Exact(String),
    DomainSuffix(String),
    IpPrefix(String),
    Cidr(ipnet::IpNet),
}

impl HostRule {
    pub fn parse(pattern: &str) -> Option<Self> {
        if pattern.is_empty() {
            return None;
        }

        if pattern.starts_with("*.") {
            let suffix = pattern[2..].to_lowercase();
            Some(HostRule::DomainSuffix(suffix))
        } else if pattern.ends_with(".*") {
            let prefix = pattern[..pattern.len() - 1].to_string();
            Some(HostRule::IpPrefix(prefix))
        } else if pattern.contains('/') {
            pattern.parse::<ipnet::IpNet>().ok().map(HostRule::Cidr)
        } else {
            Some(HostRule::Exact(pattern.to_lowercase()))
        }
    }

    pub fn matches(&self, host: &str) -> bool {
        match self {
            HostRule::Exact(pattern) => host.to_lowercase() == *pattern,
            HostRule::DomainSuffix(suffix) => {
                let host_lower = host.to_lowercase();
                host_lower == *suffix || host_lower.ends_with(&format!(".{}", suffix))
            }
            HostRule::IpPrefix(prefix) => host.starts_with(prefix),
            HostRule::Cidr(network) => {
                if let Ok(ip) = host.parse::<IpAddr>() {
                    network.contains(&ip)
                } else {
                    false
                }
            }
        }
    }
}

pub fn parse_host_rules(patterns: &[String]) -> Vec<HostRule> {
    patterns.iter().filter_map(|p| HostRule::parse(p)).collect()
}
