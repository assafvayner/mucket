mod common;

use std::fs;
use std::path::Path;
use std::time::Duration;

use common::Mucket;
use serde_json::Value;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const ROOT_KEY: &str = "LOGSROOTKEY000000001";
const ROOT_SECRET: &str = "logs-root-secret-0123456789";
const REGION: &str = "us-east-1";

fn spawn(dir: &Path, format: &str) -> Mucket {
    Mucket::spawn(
        dir,
        "server",
        vec![
            ("MUCKET_ROOT_ACCESS_KEY", ROOT_KEY.to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", ROOT_SECRET.to_owned()),
            ("MUCKET_REGION", REGION.to_owned()),
            ("MUCKET_DATA_DIR", dir.join("data").display().to_string()),
            ("MUCKET_FSYNC", "off".to_owned()),
            ("MUCKET_LOG_FORMAT", format.to_owned()),
        ],
    )
}

/// An unsigned GET of `path` and the response's `x-amz-request-id`, status and body.
async fn get(server: &Mucket, path: &str) -> (String, u16, String) {
    let mut stream = TcpStream::connect(server.addr).await.unwrap();
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut raw))
        .await
        .expect("no response in time")
        .unwrap();
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    let request_id = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("x-amz-request-id")
                .then(|| v.trim().to_owned())
        })
        .expect("x-amz-request-id");
    (request_id, status, body.to_owned())
}

fn json_lines(stdout: &str) -> Vec<Value> {
    stdout
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            let v: Value = serde_json::from_str(l).unwrap_or_else(|e| panic!("{e}: {l}"));
            assert!(v.is_object(), "{l}");
            for field in ["timestamp", "level", "fields"] {
                assert!(v.get(field).is_some(), "no {field}: {l}");
            }
            v
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn json_logs_are_json_and_carry_request_ids() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = spawn(dir.path(), "json");
    server.wait_healthy().await;
    let (request_id, status, body) = get(&server, "/no-such-bucket-logs?x=1").await;
    assert_eq!(status, 404, "{body}");
    assert!(
        body.contains(&format!("<RequestId>{request_id}</RequestId>")),
        "{body}"
    );
    server
        .wait_for_log(
            &format!(r#""request_id":"{request_id}""#),
            Duration::from_secs(10),
        )
        .await;
    let stdout = server.stdout();
    let lines = json_lines(&stdout);
    let requests: Vec<&Value> = lines
        .iter()
        .filter(|v| {
            v["fields"]["message"] == "request" && v["fields"]["request_id"] == request_id.as_str()
        })
        .collect();
    assert_eq!(requests.len(), 1, "{stdout}");
    assert_eq!(requests[0]["fields"]["status"], 404, "{stdout}");
    assert_eq!(
        requests[0]["fields"]["path"], "/no-such-bucket-logs",
        "{stdout}"
    );
    let loaded: Vec<&Value> = lines
        .iter()
        .filter(|v| v["fields"]["message"] == "configuration loaded")
        .collect();
    assert_eq!(loaded.len(), 1, "{stdout}");
    let loaded = loaded[0].to_string();
    assert!(!loaded.contains(ROOT_SECRET), "{loaded}");
    assert!(!loaded.contains(ROOT_KEY), "{loaded}");
}

#[tokio::test(flavor = "multi_thread")]
async fn text_logs_carry_request_ids() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = spawn(dir.path(), "text");
    server.wait_healthy().await;
    let (request_id, status, _) = get(&server, "/no-such-bucket-logs").await;
    assert_eq!(status, 404);
    let line = server
        .wait_for_log(&format!("request_id={request_id}"), Duration::from_secs(10))
        .await;
    assert!(line.contains(" request "), "{line}");
    assert!(line.contains("status=404"), "{line}");
}

fn remove_files(dir: &Path) -> usize {
    let mut removed = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            removed += remove_files(&entry.path());
        } else if kind.is_file() {
            fs::remove_file(entry.path()).unwrap();
            removed += 1;
        }
    }
    removed
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_blob_is_internal_error_with_a_logged_request_id() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = spawn(dir.path(), "json");
    server.wait_healthy().await;
    let client = common::client(server.addr, REGION, ROOT_KEY, ROOT_SECRET);
    client.create_bucket().bucket("logs").send().await.unwrap();
    client
        .put_object()
        .bucket("logs")
        .key("k")
        .body(b"lost".to_vec().into())
        .send()
        .await
        .unwrap();
    assert!(remove_files(&dir.path().join("data/blobs")) > 0);

    let err = client
        .get_object()
        .bucket("logs")
        .key("k")
        .send()
        .await
        .unwrap_err();
    let raw = err.raw_response().expect("an HTTP response");
    assert_eq!(raw.status().as_u16(), 500);
    let body = std::str::from_utf8(raw.body().bytes().unwrap()).unwrap();
    assert!(body.contains("<Code>InternalError</Code>"), "{body}");
    let request_id = raw.headers().get("x-amz-request-id").unwrap().to_owned();
    assert!(
        body.contains(&format!("<RequestId>{request_id}</RequestId>")),
        "{body}"
    );

    server
        .wait_for_log(
            &format!(r#""request_id":"{request_id}","method""#),
            Duration::from_secs(10),
        )
        .await;
    let stdout = server.stdout();
    let in_span = json_lines(&stdout).into_iter().any(|v| {
        v["level"] == "ERROR"
            && v["fields"].to_string().contains("missing")
            && v["span"]["request_id"] == request_id.as_str()
    });
    assert!(
        in_span,
        "no ERROR about the missing blob in {request_id}'s span: {stdout}"
    );

    client.head_bucket().bucket("logs").send().await.unwrap();
}
