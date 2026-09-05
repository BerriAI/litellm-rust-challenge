//! Deployment configuration and precomputed routing tables.
//!
//! The config file is a JSON array of deployments. At startup we turn it into
//! request-path-ready [`Deployment`] records plus a set of [`Route`]s: one per
//! distinct `model`/alias string, and one "all deployments" route for requests
//! that omit `model`. Each route caches the candidate list and a weight-expanded
//! cursor table so the hot path performs no per-request allocation for routing.
//!
//! This mirrors the reqwest-core router's routing semantics exactly; the only
//! difference is that a [`Deployment`] is reduced to what a hand-rolled HTTP/1
//! client needs: a resolved socket address, a `Host` header value, and the
//! request path, instead of a `reqwest`-formatted URL.
//!
//! `base_url` may be `http://` or `https://`. For https the hostname is kept
//! alongside the resolved address: a `SocketAddr` alone cannot satisfy SNI or
//! certificate hostname verification.

use std::collections::HashMap;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{anyhow, bail, Context, Result};
use rustls::pki_types::ServerName;
use serde::Deserialize;

/// A deployment exactly as it appears in the config file.
#[derive(Deserialize)]
pub struct RawDeployment {
    /// Human-readable deployment name, used only in error messages.
    pub name: String,
    /// Upstream base URL (`http://` or `https://`) the address/Host/path derive from.
    pub base_url: String,
    /// Primary model string this deployment serves.
    pub model: String,
    /// Relative weight for the deterministic weighted primary choice.
    pub weight: u32,
    /// Requests permitted per 60-second window.
    pub rpm: u32,
    /// Optional `x-api-key` value to present to the upstream.
    #[serde(default)]
    pub api_key: Option<String>,
    /// Additional model strings that also route to this deployment.
    #[serde(default)]
    pub aliases: Vec<String>,
}

/// A deployment reduced to what the custom HTTP/1 request path actually needs.
pub struct Deployment {
    /// Resolved upstream socket address to connect to.
    pub addr: SocketAddr,
    /// Value for the outbound `Host:` header (`host:port` from `base_url`).
    pub host: String,
    /// Request-line path, e.g. `/v1/messages` (honours any `base_url` prefix).
    pub path: String,
    /// Raw `x-api-key` header value bytes, if the deployment configured one.
    pub api_key: Option<Vec<u8>>,
    /// Requests permitted per 60-second window.
    pub rpm: u32,
    /// `Some(name)` for an `https://` upstream: the DNS name (or IP literal) from
    /// `base_url`, kept verbatim so TLS can present it as SNI *and* verify the
    /// server certificate against it. `None` means plaintext `http://`, which is
    /// the only thing the scored benchmark path ever uses.
    pub tls_name: Option<ServerName<'static>>,
}

/// A routing table for one model key (or the "all deployments" case).
pub struct Route {
    /// Distinct deployment indices that serve this model, in config order.
    candidates: Box<[usize]>,
    /// Positions into `candidates`, repeated by weight. Indexing this by a
    /// monotonic cursor yields a deterministic weighted primary choice.
    weighted: Box<[usize]>,
    cursor: AtomicU64,
}

impl Route {
    fn new(candidates: &[usize], weights: &[u32]) -> Self {
        let mut weighted = Vec::new();
        for (pos, &idx) in candidates.iter().enumerate() {
            // A weight of 0 is treated as 1: a configured deployment is never
            // silently excluded from routing. `max(1)` also guarantees at least
            // one entry per candidate, so `weighted` is never empty, which keeps
            // `next_start`'s `% self.weighted.len()` from dividing by zero.
            for _ in 0..weights[idx].max(1) {
                weighted.push(pos);
            }
        }
        Self {
            candidates: candidates.into(),
            weighted: weighted.into(),
            cursor: AtomicU64::new(0),
        }
    }

    /// Deployment indices eligible for this model, in config order.
    #[must_use]
    pub fn candidates(&self) -> &[usize] {
        &self.candidates
    }

    /// Deterministic weighted primary choice: returns a position into
    /// [`Route::candidates`]. Failover walks the candidate list starting here.
    #[must_use]
    pub fn next_start(&self) -> usize {
        let n = self.cursor.fetch_add(1, Ordering::Relaxed) as usize;
        self.weighted[n % self.weighted.len()]
    }
}

/// All deployments plus the routing tables derived from them.
pub struct Config {
    pub deployments: Box<[Deployment]>,
    routes: HashMap<String, Route>,
    all: Route,
}

impl Config {
    pub fn from_raw(raw: Vec<RawDeployment>) -> Result<Self> {
        if raw.is_empty() {
            bail!("configuration must contain at least one deployment");
        }

        let weights: Vec<u32> = raw.iter().map(|d| d.weight).collect();

        let mut deployments = Vec::with_capacity(raw.len());
        let mut key_to_indices: HashMap<String, Vec<usize>> = HashMap::new();
        for (index, d) in raw.iter().enumerate() {
            let target = parse_base_url(&d.base_url)
                .with_context(|| format!("deployment '{}' has an invalid base_url", d.name))?;
            let api_key = d.api_key.as_ref().map(|k| k.as_bytes().to_vec());
            deployments.push(Deployment {
                addr: target.addr,
                host: target.host,
                path: target.path,
                api_key,
                rpm: d.rpm,
                tls_name: target.tls_name,
            });

            // register_key only dedups against the last-inserted index for a
            // key, so all keys for one deployment must be registered here
            // contiguously, before moving on to the next deployment.
            register_key(&mut key_to_indices, &d.model, index);
            for alias in &d.aliases {
                register_key(&mut key_to_indices, alias, index);
            }
        }

        let routes = key_to_indices
            .into_iter()
            .map(|(key, indices)| (key, Route::new(&indices, &weights)))
            .collect();
        let all_indices: Vec<usize> = (0..deployments.len()).collect();
        let all = Route::new(&all_indices, &weights);

        Ok(Self {
            deployments: deployments.into(),
            routes,
            all,
        })
    }

    /// Whether any deployment is an `https://` upstream. The TLS client config
    /// (and its ~150-anchor root store) is only built when this is true, so a
    /// plaintext-only deployment set, every challenge profile, pays nothing.
    pub fn needs_tls(&self) -> bool {
        self.deployments.iter().any(|d| d.tls_name.is_some())
    }

    /// Resolve the route for a client `model`. `None` means the request omitted
    /// `model`, so every deployment is a candidate. A named model that matches
    /// no deployment returns `None` (the caller maps that to `400`).
    #[must_use]
    pub fn route(&self, model: Option<&str>) -> Option<&Route> {
        match model {
            Some(m) => self.routes.get(m),
            None => Some(&self.all),
        }
    }
}

/// Everything `parse_base_url` extracts from one `base_url`.
struct Target {
    addr: SocketAddr,
    host: String,
    path: String,
    tls_name: Option<ServerName<'static>>,
}

/// Split a `base_url` into a resolved socket address, a `Host` header value, the
/// request path for `/v1/messages`, and, for `https://`, the server name TLS
/// must use for SNI and certificate verification.
///
/// `http://host:port[/prefix]` behaviour is unchanged from the plaintext-only
/// version: the same address is resolved once at startup, the same `host:port`
/// string becomes the `Host` header, and the same path is built. `https://`
/// additionally defaults the port to 443 and keeps the hostname, because a
/// resolved `SocketAddr` alone cannot satisfy SNI or hostname verification.
fn parse_base_url(base_url: &str) -> Result<Target> {
    let (rest, tls, default_port) = match base_url.split_once("://") {
        Some(("http", rest)) => (rest, false, 80u16),
        Some(("https", rest)) => (rest, true, 443u16),
        _ => bail!("only http:// and https:// upstreams are supported: {base_url}"),
    };
    let (authority, prefix) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, ""),
    };
    if authority.is_empty() {
        bail!("base_url has no host: {base_url}");
    }
    // An authority may or may not carry an explicit port. `[::1]:443` has one;
    // `[::1]` does not, and a bare `::1` is an unbracketed IPv6 literal that
    // `to_socket_addrs` cannot parse either way.
    let hostname = match authority.rfind(']') {
        Some(bracket) => match authority[bracket + 1..].strip_prefix(':') {
            Some(_) => &authority[..=bracket],
            None => authority,
        },
        None => match authority.split_once(':') {
            Some((h, _)) => h,
            None => authority,
        },
    };
    let has_port = hostname.len() != authority.len();

    // Resolve once at startup (blocking is fine here; not the hot path). Prefer
    // a literal `ip:port`, but fall back to name resolution for e.g. localhost.
    let resolve_as: String = if has_port {
        authority.to_owned()
    } else {
        format!("{authority}:{default_port}")
    };
    let addr = resolve_as
        .as_str()
        .to_socket_addrs()
        .with_context(|| format!("resolve upstream {resolve_as}"))?
        .next()
        .ok_or_else(|| anyhow!("upstream {resolve_as} resolved to no address"))?;

    // The DNS name for SNI/verification is the authority minus any port and any
    // IPv6 brackets. Validated here so a bad hostname fails at startup, never
    // per request.
    let tls_name = if tls {
        let bare = hostname.trim_start_matches('[').trim_end_matches(']');
        Some(
            ServerName::try_from(bare)
                .map_err(|e| anyhow!("invalid TLS server name '{bare}' in {base_url}: {e}"))?
                .to_owned(),
        )
    } else {
        None
    };

    let path = format!("{}/v1/messages", prefix.trim_end_matches('/'));
    Ok(Target {
        addr,
        host: authority.to_owned(),
        path,
        tls_name,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_base_url_is_parsed_as_before() {
        let t = parse_base_url("http://127.0.0.1:9101").expect("plain base_url");
        assert_eq!(t.addr.to_string(), "127.0.0.1:9101");
        assert_eq!(t.host, "127.0.0.1:9101");
        assert_eq!(t.path, "/v1/messages");
        assert!(t.tls_name.is_none(), "http must never enable TLS");
    }

    #[test]
    fn http_base_url_prefix_is_preserved() {
        let t = parse_base_url("http://127.0.0.1:9101/proxy/").expect("prefixed base_url");
        assert_eq!(t.path, "/proxy/v1/messages");
        assert_eq!(t.host, "127.0.0.1:9101");
    }

    #[test]
    fn https_base_url_keeps_the_hostname_for_sni() {
        let t = parse_base_url("https://localhost:8443").expect("https base_url");
        assert_eq!(t.host, "localhost:8443");
        assert_eq!(t.path, "/v1/messages");
        // The DNS name survives resolution: it is what SNI presents and what the
        // certificate is checked against.
        match t.tls_name.as_ref() {
            Some(ServerName::DnsName(name)) => assert_eq!(name.as_ref(), "localhost"),
            other => panic!("expected a DNS server name, got {other:?}"),
        }
        assert_eq!(t.addr.port(), 8443);
    }

    #[test]
    fn https_defaults_to_port_443() {
        // Resolution of a real hostname is not attempted here (no network in
        // tests); an IP literal exercises the same default-port path.
        let t = parse_base_url("https://127.0.0.1").expect("portless https base_url");
        assert_eq!(t.addr.to_string(), "127.0.0.1:443");
        assert_eq!(t.host, "127.0.0.1", "Host must omit the default port");
        assert!(t.tls_name.is_some());
    }

    #[test]
    fn bracketed_ipv6_authority_is_split_correctly() {
        // With a port: the brackets belong to the host, the `:8443` does not.
        let t = parse_base_url("https://[::1]:8443").expect("bracketed ipv6 with port");
        assert_eq!(t.addr.to_string(), "[::1]:8443");
        assert_eq!(t.host, "[::1]:8443", "Host keeps the brackets (RFC 7230)");
        assert!(matches!(t.tls_name, Some(ServerName::IpAddress(_))));

        // Without a port: the colons inside the brackets must not be read as one.
        let t = parse_base_url("http://[::1]").expect("bracketed ipv6 without port");
        assert_eq!(t.addr.to_string(), "[::1]:80");
        assert_eq!(t.host, "[::1]");
        assert!(t.tls_name.is_none());
    }

    #[test]
    fn unsupported_scheme_is_rejected() {
        assert!(parse_base_url("ftp://127.0.0.1:21").is_err());
        assert!(parse_base_url("127.0.0.1:9101").is_err());
        assert!(parse_base_url("http://").is_err());
    }

    #[test]
    fn needs_tls_reflects_the_deployment_set() {
        let plain = Config::from_raw(vec![raw("http://127.0.0.1:9101")]).expect("plain config");
        assert!(!plain.needs_tls());
        let secure = Config::from_raw(vec![raw("https://127.0.0.1:9443")]).expect("tls config");
        assert!(secure.needs_tls());
    }

    fn raw(base_url: &str) -> RawDeployment {
        RawDeployment {
            name: "d".to_owned(),
            base_url: base_url.to_owned(),
            model: "m".to_owned(),
            weight: 1,
            rpm: 10,
            api_key: None,
            aliases: Vec::new(),
        }
    }
}

/// Record that deployment `index` serves `key`, keeping config order and
/// avoiding a duplicate when a deployment lists the same string as both its
/// model and an alias.
fn register_key(map: &mut HashMap<String, Vec<usize>>, key: &str, index: usize) {
    let entry = map.entry(key.to_owned()).or_default();
    if entry.last().copied() != Some(index) {
        entry.push(index);
    }
}
