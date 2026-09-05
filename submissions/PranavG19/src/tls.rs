//! TLS for `https://` upstreams.
//!
//! Two deliberate choices dominate this module.
//!
//! **The client config is built once, at startup, and shared behind an `Arc`.**
//! A `rustls::ClientConfig` owns the root store (~150 web PKI trust anchors) and
//! the session cache; building one per request would allocate hundreds of KiB and
//! throw away resumption. [`TlsConnector`] is a cheap `Arc` clone per connection.
//!
//! **It is built only when some deployment is actually `https://`.** The scored
//! benchmark path is plaintext by construction (the challenge mock upstreams are
//! `http://`), and rustls holds a per-connection record buffer, the very
//! per-connection floor this router's single 4 KiB relay buffer was designed to
//! avoid. Keeping TLS off the plaintext path is not an optimisation, it is the
//! whole memory thesis: see WRITEUP.md for the measured per-connection cost.
//!
//! Verification is the real thing: the ring provider, the Mozilla root program
//! via `webpki-roots`, and hostname verification against the `base_url` host.
//! There is no `danger_*` API anywhere in this crate, and no way to disable
//! verification through configuration: [`connector`] takes the root store as a
//! parameter purely so tests can supply their own throwaway CA.

use std::sync::Arc;

use anyhow::{Context, Result};
use rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

/// The Mozilla root program as compiled into `webpki-roots`.
pub fn web_pki_roots() -> RootCertStore {
    RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    }
}

/// Build the shared TLS client config.
///
/// The `ring` provider is named explicitly rather than left to rustls' default
/// so provider selection can never depend on which crypto features happen to be
/// enabled somewhere in the dependency graph.
pub fn connector(roots: RootCertStore) -> Result<TlsConnector> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("rustls does not support the requested protocol versions")?
        .with_root_certificates(roots)
        .with_no_client_auth();
    // We only ever speak HTTP/1.1 upstream. Advertising it explicitly stops a
    // dual-stack server from selecting h2, which this router cannot frame.
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsConnector::from(Arc::new(config)))
}
