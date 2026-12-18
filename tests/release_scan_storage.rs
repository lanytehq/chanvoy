//! Release scans share the checkout with source SBOM and managed builds.

#[test]
fn cargo_deny_uses_its_external_advisory_cache() {
    let config: toml::Table = toml::from_str(include_str!("../deny.toml")).unwrap();
    assert!(
        config["advisories"].get("db-path").is_none(),
        "keep cargo-deny's default cache so scans cannot populate the source tree"
    );
}
