//! Guards that keep Cargo.toml version requirements honest relative to Cargo.lock.

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    fn crate_root() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
    }

    /// Direct dependency version strings from Cargo.toml (`dependencies` and
    /// `build-dependencies` only). Values are the declared requirement text.
    fn direct_dependency_reqs(toml: &str) -> BTreeMap<String, String> {
        let mut reqs = BTreeMap::new();
        let mut section: Option<&str> = None;
        for line in toml.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with('[') && trimmed.ends_with(']') {
                section = match trimmed {
                    "[dependencies]" | "[build-dependencies]" => Some(trimmed),
                    _ => None,
                };
                continue;
            }
            let Some(_) = section else {
                continue;
            };
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let Some((name, rest)) = trimmed.split_once('=') else {
                continue;
            };
            let name = name.trim().to_string();
            let rest = rest.trim();
            let version =
                if let Some(quoted) = rest.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
                    quoted.to_string()
                } else if let Some(start) = rest.find("version") {
                    let after = &rest[start + "version".len()..];
                    let after = after.trim_start_matches(|c: char| c.is_whitespace() || c == '=');
                    let Some(quoted) = after.strip_prefix('"') else {
                        continue;
                    };
                    let end = quoted.find('"').expect("version string should close");
                    quoted[..end].to_string()
                } else {
                    continue;
                };
            reqs.insert(name, version);
        }
        reqs
    }

    /// Locked package versions for packages that appear as direct dependencies
    /// of this crate in Cargo.lock.
    fn locked_direct_versions(lock: &str, package: &str) -> BTreeMap<String, String> {
        let mut packages: BTreeMap<String, String> = BTreeMap::new();
        let mut package_deps: Vec<String> = Vec::new();
        let mut in_package = false;
        let mut current_name: Option<String> = None;
        let mut current_version: Option<String> = None;
        let mut in_deps = false;
        let mut collecting_root_deps = false;

        for line in lock.lines() {
            if line == "[[package]]" {
                if let (Some(name), Some(version)) = (current_name.take(), current_version.take()) {
                    packages.insert(name, version);
                }
                in_package = true;
                in_deps = false;
                collecting_root_deps = false;
                continue;
            }
            if !in_package {
                continue;
            }
            if let Some(name) = line.strip_prefix("name = \"") {
                current_name = Some(name.trim_end_matches('"').to_string());
                collecting_root_deps = current_name.as_deref() == Some(package);
                continue;
            }
            if let Some(version) = line.strip_prefix("version = \"") {
                current_version = Some(version.trim_end_matches('"').to_string());
                continue;
            }
            if line.starts_with("dependencies = [") {
                in_deps = true;
                if line.contains(']') {
                    in_deps = false;
                }
                continue;
            }
            if in_deps {
                if line.contains(']') {
                    in_deps = false;
                }
                if collecting_root_deps && let Some(start) = line.find('"') {
                    let rest = &line[start + 1..];
                    let end = rest.find('"').expect("dep name should close");
                    let dep = &rest[..end];
                    // Lockfile may write "foo 1.2.3" for multiple versions.
                    let dep_name = dep.split_whitespace().next().unwrap_or(dep);
                    package_deps.push(dep_name.to_string());
                }
            }
        }
        if let (Some(name), Some(version)) = (current_name, current_version) {
            packages.insert(name, version);
        }

        package_deps
            .into_iter()
            .filter_map(|name| packages.get(&name).cloned().map(|v| (name, v)))
            .collect()
    }

    fn is_prerelease(version: &str) -> bool {
        version.contains('-')
    }

    #[test]
    fn direct_prerelease_reqs_must_not_resolve_to_stable_releases() {
        let root = crate_root();
        let toml = std::fs::read_to_string(root.join("Cargo.toml")).expect("Cargo.toml");
        let lock = std::fs::read_to_string(root.join("Cargo.lock")).expect("Cargo.lock");
        let reqs = direct_dependency_reqs(&toml);
        let locked = locked_direct_versions(&lock, "rdfs");

        let mut offenders = Vec::new();
        for (name, req) in &reqs {
            if !is_prerelease(req) {
                continue;
            }
            let Some(locked_version) = locked.get(name) else {
                continue;
            };
            if is_prerelease(locked_version) {
                continue;
            }
            offenders.push(format!(
                "{name}: Cargo.toml requires {req:?} (prerelease) but Cargo.lock has {locked_version:?}. \
Update the Cargo.toml requirement to \"{locked_version}\" so the manifest matches the release the \
code was adapted for (dependabot often bumps only the lockfile)."
            ));
        }

        assert!(
            offenders.is_empty(),
            "prerelease Cargo.toml pins resolved to stable releases:\n{}",
            offenders.join("\n")
        );
    }

    #[test]
    fn parses_inline_and_table_dependency_versions() {
        let toml = r#"
[dependencies]
anyhow = "1.0.100"
openraft = { version = "0.10.0-alpha.27", features = ["serde"] }

[build-dependencies]
tonic-prost-build = "0.14.2"

[dev-dependencies]
ignored = "9.9.9"
"#;
        let reqs = direct_dependency_reqs(toml);
        assert_eq!(reqs.get("anyhow").map(String::as_str), Some("1.0.100"));
        assert_eq!(
            reqs.get("openraft").map(String::as_str),
            Some("0.10.0-alpha.27")
        );
        assert_eq!(
            reqs.get("tonic-prost-build").map(String::as_str),
            Some("0.14.2")
        );
        assert!(!reqs.contains_key("ignored"));
    }
}
