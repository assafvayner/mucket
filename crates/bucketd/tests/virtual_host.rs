mod common;

use std::net::SocketAddr;
use std::time::{Duration, SystemTime};

use aws_credential_types::Credentials;
use aws_sigv4::http_request::{
    PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest, SigningSettings,
    UriPathNormalizationMode, sign,
};
use aws_sigv4::sign::v4;
use bucketd::Server;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;

const ACCESS_KEY: &str = "vhostkey";
const SECRET_KEY: &str = "vhostsecret";
const DOMAIN: &str = "s3.test";
const BUCKET: &str = "vhost-bucket";

/// Sends a SigV4-signed request with `host` as its `Host` header to the server at `addr`.
async fn send(
    addr: SocketAddr,
    method: &str,
    host: &str,
    path_and_query: &str,
    body: &[u8],
) -> common::Response {
    let host = format!("{host}:{}", addr.port());
    let mut req = http::Request::builder()
        .method(method)
        .uri(format!("http://{host}{path_and_query}"))
        .header(http::header::HOST, &host)
        .body(body.to_vec())
        .unwrap();
    let identity = Credentials::new(ACCESS_KEY, SECRET_KEY, None, None, "test").into();
    let mut settings = SigningSettings::default();
    settings.percent_encoding_mode = PercentEncodingMode::Single;
    settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
    settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region("us-east-1")
        .name("s3")
        .time(SystemTime::now())
        .settings(settings)
        .build()
        .unwrap()
        .into();
    let signable = SignableRequest::new(
        req.method().as_str(),
        req.uri().to_string(),
        req.headers()
            .iter()
            .map(|(k, v)| (k.as_str(), v.to_str().unwrap())),
        SignableBody::Bytes(req.body()),
    )
    .unwrap();
    let (instructions, _) = sign(signable, &params).unwrap().into_parts();
    instructions.apply_to_request_http1x(&mut req);

    let mut head = format!(
        "{method} {} HTTP/1.1\r\nContent-Length: {}\r\nConnection: close\r\n",
        req.uri().path_and_query().unwrap(),
        body.len()
    );
    for (name, value) in req.headers() {
        head.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
    }
    head.push_str("\r\n");
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    common::read_response(&mut stream, Duration::from_secs(5)).await
}

fn text(resp: &common::Response) -> String {
    String::from_utf8_lossy(&resp.body).into_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn virtual_host_and_path_style_addressing() {
    let data_dir = tempfile::tempdir().unwrap();
    let mut config = common::config(data_dir.path(), ACCESS_KEY, SECRET_KEY);
    config.domain = Some(DOMAIN.to_owned());
    let addr = common::spawn(Server::bind(config).await.unwrap());
    let vhost = format!("{BUCKET}.{DOMAIN}");

    let create = send(addr, "PUT", &vhost, "/", b"").await;
    assert_eq!(create.status_line, "HTTP/1.1 200 OK", "{}", text(&create));

    let put = send(addr, "PUT", &vhost, "/dir/k", b"virtual").await;
    assert_eq!(put.status_line, "HTTP/1.1 200 OK", "{}", text(&put));

    let get = send(addr, "GET", &vhost, "/dir/k", b"").await;
    assert_eq!(get.status_line, "HTTP/1.1 200 OK", "{}", text(&get));
    assert_eq!(get.body, b"virtual");

    let list = send(addr, "GET", &vhost, "/?list-type=2", b"").await;
    assert_eq!(list.status_line, "HTTP/1.1 200 OK", "{}", text(&list));
    let listing = text(&list);
    assert!(
        listing.contains(&format!("<Name>{BUCKET}</Name>")),
        "{listing}"
    );
    assert!(listing.contains("<Key>dir/k</Key>"), "{listing}");

    let path_style = send(addr, "GET", DOMAIN, &format!("/{BUCKET}/dir/k"), b"").await;
    assert_eq!(
        path_style.status_line,
        "HTTP/1.1 200 OK",
        "{}",
        text(&path_style)
    );
    assert_eq!(path_style.body, b"virtual");

    let missing = send(addr, "GET", &format!("other.{DOMAIN}"), "/dir/k", b"").await;
    assert_eq!(missing.status_line, "HTTP/1.1 404 Not Found");
    assert!(text(&missing).contains("<Code>NoSuchBucket</Code>"));
}
