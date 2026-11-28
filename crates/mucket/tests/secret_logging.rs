mod common;

use std::time::Duration;

use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use common::Mucket;
use nix::sys::signal::Signal;

const ROOT_KEY: &str = "LOGROOTKEY0000000001";
const ROOT_SECRET: &str = "log-root-secret-0123456789";
const ACCOUNT: &str = "123456789012";
const REGION: &str = "us-east-1";

fn clients(
    addr: std::net::SocketAddr,
    key: &str,
    secret: &str,
) -> (aws_sdk_iam::Client, aws_sdk_sts::Client) {
    let creds = Credentials::new(key, secret, None, None, "test");
    let endpoint = format!("http://{addr}");
    let iam = aws_sdk_iam::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .retry_config(RetryConfig::disabled())
        .endpoint_url(&endpoint)
        .region(Region::new(REGION))
        .credentials_provider(creds.clone())
        .build();
    let sts = aws_sdk_sts::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .retry_config(RetryConfig::disabled())
        .endpoint_url(&endpoint)
        .region(Region::new(REGION))
        .credentials_provider(creds)
        .build();
    (
        aws_sdk_iam::Client::from_conf(iam),
        aws_sdk_sts::Client::from_conf(sts),
    )
}

/// Runs the three minting calls with every log target at `trace`, including s3s's own debug lines
/// (the documented override), and greps both log streams for what they returned.
#[tokio::test(flavor = "multi_thread")]
async fn minted_secrets_are_not_logged_at_trace() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let mut server = Mucket::spawn(
        dir.path(),
        "trace",
        vec![
            ("MUCKET_DATA_DIR", data.display().to_string()),
            ("MUCKET_REGION", REGION.to_owned()),
            ("MUCKET_ROOT_ACCESS_KEY", ROOT_KEY.to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", ROOT_SECRET.to_owned()),
            ("MUCKET_ACCOUNT_ID", ACCOUNT.to_owned()),
            ("RUST_LOG", "trace".to_owned()),
            ("MUCKET_LOG_S3S_DEBUG", "1".to_owned()),
        ],
    );
    server.wait_healthy().await;
    let (root_iam, _) = clients(server.addr, ROOT_KEY, ROOT_SECRET);

    root_iam.create_user().user_name("u").send().await.unwrap();
    let key = root_iam
        .create_access_key()
        .user_name("u")
        .send()
        .await
        .unwrap();
    let key = key.access_key().unwrap();
    let (key_id, key_secret) = (key.access_key_id(), key.secret_access_key());
    root_iam
        .put_user_policy()
        .user_name("u")
        .policy_name("p")
        .policy_document(
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"*"}]}"#,
        )
        .send()
        .await
        .unwrap();
    root_iam
        .create_role()
        .role_name("r")
        .assume_role_policy_document(format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::{ACCOUNT}:user/u"}},"Action":"sts:AssumeRole"}}]}}"#
        ))
        .send()
        .await
        .unwrap();

    let (_, user_sts) = clients(server.addr, key_id, key_secret);
    let session = user_sts.get_session_token().send().await.unwrap();
    let session = session.credentials().unwrap();
    let assumed = user_sts
        .assume_role()
        .role_arn(format!("arn:aws:iam::{ACCOUNT}:role/r"))
        .role_session_name("sess")
        .send()
        .await
        .unwrap();
    let assumed = assumed.credentials().unwrap();

    server.signal(Signal::SIGTERM);
    server.wait_exit(Duration::from_secs(10)).await;
    let logs = std::fs::read_to_string(dir.path().join("trace.stdout")).unwrap() + &server.stderr();
    assert!(
        logs.contains("s3s::service"),
        "s3s debug lines are not in the log, so the check proves nothing"
    );
    for (what, secret) in [
        ("CreateAccessKey secret", key_secret),
        ("GetSessionToken secret", session.secret_access_key()),
        ("GetSessionToken token", session.session_token()),
        ("AssumeRole secret", assumed.secret_access_key()),
        ("AssumeRole token", assumed.session_token()),
    ] {
        assert!(!logs.contains(secret), "{what} is in the log");
    }
}
