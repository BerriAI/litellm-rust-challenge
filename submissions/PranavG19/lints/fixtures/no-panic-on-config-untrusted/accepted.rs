// ACCEPTED: emptiness is guarded up front with bail!, then the config is
// consumed with iterators and indexed only by a bounded loop variable. No
// first()/last()/[0] assumption of non-emptiness.

fn from_raw(raw: Vec<RawDeployment>) -> Result<Config> {
    if raw.is_empty() {
        bail!("configuration must contain at least one deployment");
    }
    let weights: Vec<u32> = raw.iter().map(|d| d.weight).collect();
    let mut deployments = Vec::with_capacity(raw.len());
    for (index, d) in raw.iter().enumerate() {
        let (addr, host, path) = parse_base_url(&d.base_url)?;
        deployments.push(Deployment {
            addr,
            host,
            path,
            api_key: d.api_key.as_ref().map(|k| k.as_bytes().to_vec()),
            rpm: d.rpm,
        });
        let _ = index;
    }
    Ok(Config { deployments: deployments.into() })
}
