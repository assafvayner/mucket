use std::fs;
use std::path::PathBuf;

fn repo_file(relative: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative);
    fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn toolchain_channel() -> String {
    let file: toml::Table = repo_file("rust-toolchain.toml").parse().unwrap();
    file["toolchain"]["channel"].as_str().unwrap().to_owned()
}

fn is_exact_version(s: &str) -> bool {
    let parts: Vec<&str> = s.split('.').collect();
    parts.len() == 3
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
}

fn dockerfile_instructions() -> Vec<String> {
    let text = repo_file("Dockerfile");
    let mut out = Vec::new();
    let mut current = String::new();
    for line in text.lines() {
        let line = line.trim();
        if current.is_empty() && (line.is_empty() || line.starts_with('#')) {
            continue;
        }
        match line.strip_suffix('\\') {
            Some(head) => {
                current.push_str(head);
                current.push(' ');
            }
            None => {
                current.push_str(line);
                out.push(std::mem::take(&mut current));
            }
        }
    }
    out
}

#[test]
fn dockerfile_and_toolchain_file_pin_the_same_rust() {
    let channel = toolchain_channel();
    assert!(is_exact_version(&channel), "channel {channel:?}");
    let instructions = dockerfile_instructions();
    let from = instructions
        .iter()
        .find(|i| i.starts_with("FROM "))
        .expect("a FROM instruction");
    let prefix = format!("FROM rust:{channel}-bookworm@sha256:");
    let rest = from
        .strip_prefix(&prefix)
        .unwrap_or_else(|| panic!("{from:?} does not start with {prefix:?}"));
    let (digest, tail) = rest.split_at(64.min(rest.len()));
    assert!(
        digest.len() == 64
            && digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "digest {digest:?}"
    );
    assert_eq!(tail, " AS build");
}

#[test]
fn ci_installs_the_pinned_toolchain() {
    let ci = repo_file(".github/workflows/ci.yml");
    assert!(!ci.contains("toolchain install stable"));
    let jobs = ci.split_once("\njobs:\n").expect("a jobs section").1;
    let mut parsed: Vec<(String, String)> = Vec::new();
    for line in jobs.lines() {
        let is_job_header = line.len() > 3
            && line.starts_with("  ")
            && !line.starts_with("   ")
            && line.ends_with(':');
        if is_job_header {
            parsed.push((line.trim().trim_end_matches(':').to_owned(), String::new()));
        } else if let Some((_, body)) = parsed.last_mut() {
            body.push_str(line);
            body.push('\n');
        }
    }
    let names: Vec<&str> = parsed.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(
        names,
        [
            "fmt",
            "clippy",
            "test",
            "vendored-s3s",
            "build-isolated",
            "docker",
            "s3-tests"
        ],
        "jobs"
    );
    let reads_pin = "rustup toolchain install \"$(sed -n 's/^channel = \"\\(.*\\)\"/\\1/p' rust-toolchain.toml)\"";
    for (name, body) in &parsed {
        if name == "fmt" || !body.contains("cargo ") {
            continue;
        }
        assert!(
            body.contains(reads_pin),
            "job {name} does not install the toolchain of rust-toolchain.toml"
        );
    }
    let job = |name: &str| &parsed.iter().find(|(n, _)| n == name).expect(name).1;
    let isolated = job("build-isolated");
    assert!(isolated.contains("cargo check -p mucket-iam --locked"));
    assert!(isolated.contains("scripts/check-test-hooks.sh"));
    let vendored = job("vendored-s3s");
    assert!(vendored.contains("cargo \"+$toolchain\" test --lib --config"));
}

#[test]
fn dockerfile_shape() {
    let instructions = dockerfile_instructions();
    let has = |want: &str| instructions.iter().any(|i| i == want);
    assert!(has("FROM scratch"), "{instructions:#?}");
    assert!(has("USER 10001:10001"));
    assert!(has("VOLUME /data"));
    assert!(has("EXPOSE 9000 9001"));
    assert!(
        instructions
            .iter()
            .any(|i| i.starts_with("HEALTHCHECK ") && i.contains("healthcheck")),
        "no HEALTHCHECK running healthcheck"
    );
    assert!(
        !instructions
            .iter()
            .any(|i| i.starts_with("ENV ") && i.contains("MUCKET_ROOT")),
        "credentials in ENV"
    );
    assert!(
        !instructions.iter().any(|i| i.starts_with("CMD ")),
        "CMD would be replaced by flags given to docker run"
    );
}

#[test]
fn shipped_config_has_no_credentials_and_no_bootstrap() {
    let config: toml::Table = repo_file("docker/mucket.toml").parse().unwrap();
    for key in [
        "root_access_key",
        "root_secret_key",
        "bootstrap",
        "max_connections",
        "log_s3s_debug",
    ] {
        assert!(!config.contains_key(key), "{key} is set");
    }
    assert_eq!(config["default_public_access_block"].as_str(), Some("off"));
}
