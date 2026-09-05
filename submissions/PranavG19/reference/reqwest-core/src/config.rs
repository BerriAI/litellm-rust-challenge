//! Deployment configuration and precomputed routing tables.
//!
//! The config file is a JSON array of deployments. At startup we turn it into
//! request-path-ready [`Deployment`] records plus a set of [`Route`]s: one per
//! distinct `model`/alias string, and one "all deployments" route for requests
//! that omit `model`. Each route caches the candidate list and a weight-expanded
//! cursor table so the hot path performs no per-request allocation for routing.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{bail, Context, Result};
use reqwest::header::HeaderValue;
use serde::Deserialize;

/// A deployment exactly as it appears in the config file.
#[derive(Deserialize)]
pub struct RawDeployment {
    pub name: String,
    pub base_url: String,
    pub model: String,
    pub weight: u32,
    pub rpm: u32,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub aliases: Vec<String>,
}

/// A deployment reduced to what the request path actually needs.
pub struct Deployment {
    /// Fully-formed upstream URL: `{base_url}/v1/messages`.
    pub messages_url: String,
    /// Pre-parsed `x-api-key` header value, if the deployment configured one.
    pub api_key: Option<HeaderValue>,
    /// Requests permitted per 60-second window.
    pub rpm: u32,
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
    pub fn candidates(&self) -> &[usize] {
        &self.candidates
    }

    /// Deterministic weighted primary choice: returns a position into
    /// [`Route::candidates`]. Failover walks the candidate list starting here.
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
            let base = d.base_url.trim_end_matches('/');
            let api_key = match &d.api_key {
                Some(key) => Some(HeaderValue::from_str(key).with_context(|| {
                    format!(
                        "deployment '{}' has an api_key that is not a valid header",
                        d.name
                    )
                })?),
                None => None,
            };
            deployments.push(Deployment {
                messages_url: format!("{base}/v1/messages"),
                api_key,
                rpm: d.rpm,
            });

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

    /// Resolve the route for a client `model`. `None` means the request omitted
    /// `model`, so every deployment is a candidate. A named model that matches
    /// no deployment returns `None` (the caller maps that to `400`).
    pub fn route<'a>(&'a self, model: Option<&str>) -> Option<&'a Route> {
        match model {
            Some(m) => self.routes.get(m),
            None => Some(&self.all),
        }
    }
}

/// Record that deployment `index` serves `key`, keeping config order and
/// avoiding a duplicate when a deployment lists the same string as both its
/// model and an alias.
fn register_key(map: &mut HashMap<String, Vec<usize>>, key: &str, index: usize) {
    let entry = map.entry(key.to_owned()).or_default();
    if entry.last() != Some(&index) {
        entry.push(index);
    }
}
