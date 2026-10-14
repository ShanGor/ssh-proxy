use crate::config::{parse_host_rules, HostRule, ProxyConfig, ProxyMode};
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum RouteDecision {
    Direct,
    Tunnel,
}

pub struct RoutingState {
    mode: AtomicU8,
    no_proxy_rules: Vec<HostRule>,
    tunnel_rules: Vec<HostRule>,
}

impl RoutingState {
    pub fn new(config: &ProxyConfig) -> Self {
        Self {
            mode: AtomicU8::new(mode_to_u8(config.mode)),
            no_proxy_rules: parse_host_rules(&config.no_proxy),
            tunnel_rules: parse_host_rules(&config.tunnel_rules),
        }
    }

    pub fn mode(&self) -> ProxyMode {
        mode_from_u8(self.mode.load(Ordering::SeqCst))
    }

    pub fn set_mode(&self, mode: ProxyMode) {
        self.mode.store(mode_to_u8(mode), Ordering::SeqCst);
    }

    pub fn decide(&self, host: &str) -> RouteDecision {
        let mode = self.mode();
        if mode == ProxyMode::Direct {
            return RouteDecision::Direct;
        }

        // Fix #12: Lowercase exactly once here, then use matches_lowercase for
        // every rule check so we avoid O(n) repeated to_lowercase() allocations.
        let host_lower = host.to_lowercase();

        if self
            .no_proxy_rules
            .iter()
            .any(|rule| rule.matches_lowercase(&host_lower))
        {
            return RouteDecision::Direct;
        }

        match mode {
            ProxyMode::Global => RouteDecision::Tunnel,
            ProxyMode::Rules => {
                if self
                    .tunnel_rules
                    .iter()
                    .any(|rule| rule.matches_lowercase(&host_lower))
                {
                    RouteDecision::Tunnel
                } else {
                    RouteDecision::Direct
                }
            }
            ProxyMode::Direct => RouteDecision::Direct,
        }
    }
}

fn mode_to_u8(mode: ProxyMode) -> u8 {
    match mode {
        ProxyMode::Global => 0,
        ProxyMode::Rules => 1,
        ProxyMode::Direct => 2,
    }
}

fn mode_from_u8(value: u8) -> ProxyMode {
    match value {
        0 => ProxyMode::Global,
        1 => ProxyMode::Rules,
        2 => ProxyMode::Direct,
        _ => ProxyMode::Global,
    }
}

#[cfg(test)]
mod tests {
    use super::{RouteDecision, RoutingState};
    use crate::config::{ProxyConfig, ProxyMode};

    fn routing_state(mode: ProxyMode, no_proxy: &[&str], tunnel_rules: &[&str]) -> RoutingState {
        RoutingState::new(&ProxyConfig {
            bind_host: "127.0.0.1".to_string(),
            socks5_port: 1080,
            http_port: 8080,
            mode,
            no_proxy: no_proxy.iter().map(|value| value.to_string()).collect(),
            tunnel_rules: tunnel_rules.iter().map(|value| value.to_string()).collect(),
        })
    }

    #[test]
    fn global_mode_tunnels_by_default() {
        let state = routing_state(ProxyMode::Global, &["localhost"], &[]);
        assert_eq!(state.decide("example.com"), RouteDecision::Tunnel);
        assert_eq!(state.decide("localhost"), RouteDecision::Direct);
    }

    #[test]
    fn rules_mode_requires_match() {
        let state = routing_state(ProxyMode::Rules, &["localhost"], &["*.example.com"]);
        assert_eq!(state.decide("api.example.com"), RouteDecision::Tunnel);
        assert_eq!(state.decide("www.rust-lang.org"), RouteDecision::Direct);
        assert_eq!(state.decide("localhost"), RouteDecision::Direct);
    }

    #[test]
    fn direct_mode_forces_direct() {
        let state = routing_state(ProxyMode::Direct, &[], &["*.example.com"]);
        assert_eq!(state.decide("api.example.com"), RouteDecision::Direct);
    }
}
