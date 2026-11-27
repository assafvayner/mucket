mod common;

use std::net::SocketAddr;
use std::time::Duration;

use bucketd::Server;
use tempfile::TempDir;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;

const ACCESS_KEY: &str = "hardeningkey";
const SECRET_KEY: &str = "hardeningsecret";

async fn start() -> (SocketAddr, TempDir) {
    let data_dir = tempfile::tempdir().unwrap();
    let server = Server::bind(common::config(data_dir.path(), ACCESS_KEY, SECRET_KEY))
        .await
        .unwrap();
    (common::spawn(server), data_dir)
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_post_is_rejected_without_reading_the_body() {
    let (addr, _data_dir) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST /nosuchbucketxyz HTTP/1.1\r\nHost: {addr}\r\n\
         Content-Type: multipart/form-data; boundary=b0und4ry\r\n\
         Transfer-Encoding: chunked\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let prefix = vec![b'x'; 64 * 1024];
    stream
        .write_all(format!("{:x}\r\n", prefix.len()).as_bytes())
        .await
        .unwrap();
    stream.write_all(&prefix).await.unwrap();

    let resp = common::read_response(&mut stream, Duration::from_secs(2)).await;
    assert_eq!(resp.status_line, "HTTP/1.1 501 Not Implemented");
    let request_id = resp.header("x-amz-request-id").expect("request id");
    assert!(resp.header("x-amz-id-2").is_some());
    let body = String::from_utf8_lossy(&resp.body);
    assert!(body.contains("<Code>NotImplemented</Code>"), "{body}");
    assert!(
        body.contains(&format!("<RequestId>{request_id}</RequestId>")),
        "{body}"
    );
}
