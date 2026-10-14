//! GFWList parser → tunnel_rules converter.
//!
//! GFWList uses the AutoProxy rule format:
//!   `||example.com`  – match domain and all subdomains
//!   `|http://h/path` – match a specific URL prefix (we extract the host)
//!   `@@...`          – whitelist (exception); we skip these
//!   `! ...`          – comment; skip
//!   `/regex/`        – regex rule; handled case-by-case
//!
//! Our `HostRule::DomainSuffix` (stored as `*.example.com`) already matches
//! both the apex (`example.com`) and every subdomain (`foo.example.com`).
//! So each `||example.com` entry produces exactly one output rule: `*.example.com`.

use anyhow::{Context, Result};
use std::collections::BTreeSet;

/// Read a GFWList file (UTF-16 LE) and return a sorted, deduplicated list of
/// patterns ready to drop into `tunnel_rules` in the config file.
pub fn convert(path: &str) -> Result<Vec<String>> {
    let bytes =
        std::fs::read(path).with_context(|| format!("Failed to read GFWList file: {path}"))?;

    let content =
        decode_utf16le(&bytes).with_context(|| format!("Failed to decode GFWList file: {path}"))?;

    let mut rules: BTreeSet<String> = BTreeSet::new();

    for line in content.lines() {
        let line = line.trim();

        // Skip empty lines, comments, and the AutoProxy header
        if line.is_empty() || line.starts_with('!') || line.starts_with('[') {
            continue;
        }

        // Whitelist entries (@@): these mark hosts that bypass the GFW and are
        // accessible directly from China — we do NOT want to tunnel them.
        if line.starts_with("@@") {
            continue;
        }

        // Regex rules (there is only one in the stock list, for blogspot.*)
        if line.starts_with('/') && line.ends_with('/') {
            if line.contains("blogspot") {
                rules.insert("*.blogspot.com".to_owned());
            }
            continue;
        }

        if let Some(rest) = line.strip_prefix("||") {
            // Domain anchor: matches the domain and all subdomains.
            // ||example.com  →  *.example.com
            // ||sub.host.com →  *.sub.host.com
            if let Some(rule) = domain_to_suffix_rule(rest) {
                rules.insert(rule);
            }
        } else if let Some(rest) = line.strip_prefix('|') {
            // URL anchor: |http://host/path  →  extract host (exact match).
            if let Some(host) = extract_url_host(rest) {
                rules.insert(host);
            }
        } else {
            // Plain text: treat as exact host match.
            let host = line.to_lowercase();
            if !host.is_empty() && !host.contains('/') {
                rules.insert(host);
            }
        }
    }

    Ok(rules.into_iter().collect())
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Convert a raw domain string from a `||` rule into a `*.domain` pattern.
///
/// Handles:
/// - Normal:    `example.com`        → `*.example.com`
/// - Sub:       `sub.example.com`    → `*.sub.example.com`
/// - Mid-glob:  `cdn*.i-scmp.com`    → `*.i-scmp.com`
/// - Path:      `host.com/some/path` → `*.host.com` (path stripped)
fn domain_to_suffix_rule(raw: &str) -> Option<String> {
    // Strip any path component (e.g. `addons.mozilla.org/...`)
    let domain = raw.split('/').next()?.trim();

    if domain.is_empty() {
        return None;
    }

    if domain.contains('*') {
        // Mid-string wildcard like `cdn*.i-scmp.com` or `s3-ap-*.amazonaws.com`.
        // Strategy: find the `*`, then take everything from the next `.` onward.
        let star_pos = domain.find('*')?;
        let after_star = &domain[star_pos + 1..];
        let dot_pos = after_star.find('.')?;
        let suffix = &after_star[dot_pos + 1..]; // e.g. "i-scmp.com"

        // Require at least one more dot (to avoid over-broad rules like `*.com`)
        if suffix.is_empty() || !suffix.contains('.') {
            return None;
        }
        return Some(format!("*.{}", suffix.to_lowercase()));
    }

    Some(format!("*.{}", domain.to_lowercase()))
}

/// Extract the hostname from a URL string like `http://host/path` or `https://host`.
///
/// If the host already contains a wildcard (e.g. `*.pimg.tw`) it is returned
/// as-is.  Mid-string wildcards (e.g. `cdn*.search.xxx`) are collapsed to the
/// parent suffix via [`domain_to_suffix_rule`].
fn extract_url_host(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))?;

    // Take the host part (before the first `/`)
    let host_and_port = rest.split('/').next()?;
    // Strip port if present
    let host = host_and_port.split(':').next()?.trim();

    if host.is_empty() {
        return None;
    }

    if host.starts_with("*.") {
        // Already a clean suffix wildcard
        return Some(host.to_lowercase());
    }

    if host.contains('*') {
        // Mid-string wildcard in host (rare)
        return domain_to_suffix_rule(host);
    }

    Some(host.to_lowercase())
}

/// Decode a byte slice as UTF-16 Little-Endian, stripping the BOM if present.
fn decode_utf16le(bytes: &[u8]) -> Result<String> {
    let bytes = bytes.strip_prefix(&[0xFF, 0xFE]).unwrap_or(bytes);

    anyhow::ensure!(
        bytes.len().is_multiple_of(2),
        "UTF-16 data has an odd byte count ({})",
        bytes.len()
    );

    let u16s: Vec<u16> = bytes
        .chunks_exact(2)
        .map(|c| u16::from_le_bytes([c[0], c[1]]))
        .collect();

    String::from_utf16(&u16s).map_err(|e| anyhow::anyhow!("UTF-16 decode error: {e}"))
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_domain_to_suffix_rule_simple() {
        assert_eq!(
            domain_to_suffix_rule("google.com"),
            Some("*.google.com".to_owned())
        );
    }

    #[test]
    fn test_domain_to_suffix_rule_subdomain() {
        assert_eq!(
            domain_to_suffix_rule("sub.example.com"),
            Some("*.sub.example.com".to_owned())
        );
    }

    #[test]
    fn test_domain_to_suffix_rule_path_stripped() {
        assert_eq!(
            domain_to_suffix_rule("addons.mozilla.org/some/path"),
            Some("*.addons.mozilla.org".to_owned())
        );
    }

    #[test]
    fn test_domain_to_suffix_rule_mid_wildcard() {
        // cdn*.i-scmp.com  →  *.i-scmp.com
        assert_eq!(
            domain_to_suffix_rule("cdn*.i-scmp.com"),
            Some("*.i-scmp.com".to_owned())
        );
        // s3-ap-*.amazonaws.com  →  *.amazonaws.com
        assert_eq!(
            domain_to_suffix_rule("s3-ap-*.amazonaws.com"),
            Some("*.amazonaws.com".to_owned())
        );
    }

    #[test]
    fn test_domain_to_suffix_rule_too_broad() {
        // If collapsing would produce *.com (only one dot), we discard it
        assert_eq!(domain_to_suffix_rule("cdn*.com"), None);
    }

    #[test]
    fn test_extract_url_host_simple() {
        assert_eq!(
            extract_url_host("http://example.com/path"),
            Some("example.com".to_owned())
        );
    }

    #[test]
    fn test_extract_url_host_wildcard() {
        assert_eq!(
            extract_url_host("http://*.pimg.tw/"),
            Some("*.pimg.tw".to_owned())
        );
    }

    #[test]
    fn test_extract_url_host_with_port() {
        assert_eq!(
            extract_url_host("http://example.com:8080/path"),
            Some("example.com".to_owned())
        );
    }

    #[test]
    fn test_decode_utf16le_with_bom() {
        // "hi" in UTF-16 LE with BOM
        let bytes: &[u8] = &[0xFF, 0xFE, b'h', 0, b'i', 0];
        assert_eq!(decode_utf16le(bytes).unwrap(), "hi");
    }

    #[test]
    fn test_decode_utf16le_without_bom() {
        let bytes: &[u8] = &[b'h', 0, b'i', 0];
        assert_eq!(decode_utf16le(bytes).unwrap(), "hi");
    }
}
