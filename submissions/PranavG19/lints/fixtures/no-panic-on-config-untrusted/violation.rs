// VIOLATION: assumes the config has at least one deployment.
// raw.first().unwrap() panics at startup on an empty (but well-formed) JSON
// array `[]`. Untrusted config must be guarded with `if raw.is_empty() { bail! }`
// and return a Result instead of assuming a first element.

fn from_raw(raw: Vec<RawDeployment>) -> Result<Config> {
    // BUG: no emptiness guard; an empty array panics here.
    let (addr, host, path) = parse_base_url(&raw.first().unwrap().base_url)?;
    let mut deployments = Vec::with_capacity(raw.len());
    deployments.push(Deployment { addr, host, path, api_key: None, rpm: raw.first().unwrap().rpm });
    Ok(Config { deployments: deployments.into() })
}
