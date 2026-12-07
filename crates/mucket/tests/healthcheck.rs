mod common;

use std::net::SocketAddr;
use std::process::{Command, Output};

use common::Mucket;

fn healthcheck(args: &[&str], api_addr: &str) -> Output {
    let tmp = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_mucket"))
        .args(args)
        .args(["--api-addr", api_addr])
        .env_clear()
        .env("MUCKET_CONFIG", common::empty_config(tmp.path()))
        .env("MUCKET_ROOT_ACCESS_KEY", "healthkey")
        .env("MUCKET_ROOT_SECRET_KEY", "healthsecret")
        .output()
        .unwrap()
}

fn start(tmp: &tempfile::TempDir) -> Mucket {
    Mucket::spawn(
        tmp.path(),
        "server",
        vec![
            (
                "MUCKET_DATA_DIR",
                tmp.path().join("data").display().to_string(),
            ),
            ("MUCKET_ROOT_ACCESS_KEY", "healthkey".to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", "healthsecret".to_owned()),
        ],
    )
}

#[tokio::test]
async fn healthcheck_against_a_running_server_exits_0() {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = start(&tmp);
    server.wait_healthy().await;
    let out = healthcheck(&["healthcheck"], &server.addr.to_string());
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn healthcheck_maps_an_unspecified_bind_address_to_loopback() {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = start(&tmp);
    server.wait_healthy().await;
    let unspecified = format!("0.0.0.0:{}", server.addr.port());
    let out = healthcheck(&["healthcheck"], &unspecified);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn healthcheck_against_a_closed_port_exits_1() {
    let closed = common::free_addr();
    let out = healthcheck(&["healthcheck"], &closed.to_string());
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains(&closed.to_string()), "{stderr}");
}

#[test]
fn healthcheck_with_an_invalid_api_address_exits_2() {
    let out = healthcheck(&["healthcheck"], "bogus");
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.starts_with("mucket healthcheck:"), "{stderr}");
    assert!(stderr.contains("--api-addr"), "{stderr}");
}

#[test]
fn unknown_arguments_exit_2_with_clap_usage() {
    for args in [
        &["serve"][..],
        &["healthcheck", "extra"],
        &["--no-such-flag"],
    ] {
        let out = healthcheck(args, "127.0.0.1:1");
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("Usage: mucket"), "{stderr}");
    }
}

#[tokio::test]
async fn healthcheck_takes_flags_before_or_after_the_subcommand() {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = start(&tmp);
    server.wait_healthy().await;
    let addr = server.addr.to_string();
    for args in [
        ["--api-addr", addr.as_str(), "healthcheck"],
        ["healthcheck", "--api-addr", addr.as_str()],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_mucket"))
            .args(args)
            .env_clear()
            .env("MUCKET_CONFIG", common::empty_config(tmp.path()))
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(0),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[tokio::test]
async fn healthcheck_needs_no_root_keys() {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = start(&tmp);
    server.wait_healthy().await;
    let out = Command::new(env!("CARGO_BIN_EXE_mucket"))
        .args(["healthcheck", "--api-addr", &server.addr.to_string()])
        .env_clear()
        .env("MUCKET_CONFIG", common::empty_config(tmp.path()))
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn healthcheck_probes_ipv6_loopback_for_unspecified_v6() {
    let Ok(probe) = std::net::TcpListener::bind("[::1]:0") else {
        eprintln!("skipping: the host has no IPv6 loopback");
        return;
    };
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let tmp = tempfile::tempdir().unwrap();
    let api_addr = format!("[::]:{port}");
    let mut server = Mucket::spawn_with_args(
        tmp.path(),
        "server",
        vec![
            (
                "MUCKET_DATA_DIR",
                tmp.path().join("data").display().to_string(),
            ),
            ("MUCKET_ROOT_ACCESS_KEY", "healthkey".to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", "healthsecret".to_owned()),
        ],
        &["--api-addr", &api_addr],
    );
    server.addr = SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], port));
    server.wait_healthy().await;
    let out = Command::new(env!("CARGO_BIN_EXE_mucket"))
        .args(["healthcheck", "--api-addr", &api_addr])
        .env_clear()
        .env("MUCKET_CONFIG", common::empty_config(tmp.path()))
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}
