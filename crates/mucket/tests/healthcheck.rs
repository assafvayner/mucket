mod common;

use std::process::{Command, Output};

use common::Mucket;

fn healthcheck(args: &[&str], api_addr: &str) -> Output {
    let tmp = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_mucket"))
        .args(args)
        .env_clear()
        .env("MUCKET_CONFIG", common::empty_config(tmp.path()))
        .env("MUCKET_ROOT_ACCESS_KEY", "healthkey")
        .env("MUCKET_ROOT_SECRET_KEY", "healthsecret")
        .env("MUCKET_API_ADDR", api_addr)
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
fn unknown_arguments_print_usage_and_exit_2() {
    for args in [&["serve"][..], &["healthcheck", "extra"], &["--help"]] {
        let out = healthcheck(args, "127.0.0.1:1");
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("usage: mucket [healthcheck]"), "{stderr}");
    }
}
