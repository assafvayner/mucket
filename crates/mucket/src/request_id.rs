use http::header::{CONTENT_LENGTH, CONTENT_TYPE, Entry};
use http::{HeaderValue, Method};
use http_body::Body as _;
use mucket_iam::query::{QueryService, rewrap_s3_error};
use mucket_s3::http_error::ERROR_ELEMENT;
use quick_xml::Reader;
use quick_xml::Writer;
use quick_xml::events::{BytesEnd, BytesStart, BytesText, Event};
use s3s::{Body, HttpError, HttpResponse};

pub(crate) const MAX_ERROR_BODY: u64 = 64 * 1024;

const ERROR: &str = "Error";
const REQUEST_ID: &str = "RequestId";
const HOST_ID: &str = "HostId";
const CODE: &str = "Code";
const MESSAGE: &str = "Message";

/// An error document's `Message` replaced when its `Code` is `code`.
#[derive(Clone, Copy)]
pub(crate) struct MessageRewrite {
    pub code: &'static str,
    pub message: &'static str,
}

pub(crate) async fn stamp_error_body(
    method: &Method,
    resp: HttpResponse,
    request_id: &str,
    host_id: &str,
) -> Result<HttpResponse, HttpError> {
    stamp_error_body_with(method, resp, request_id, host_id, None).await
}

/// [`stamp_error_body`], also applying `rewrite`.
pub(crate) async fn stamp_error_body_with(
    method: &Method,
    mut resp: HttpResponse,
    request_id: &str,
    host_id: &str,
    rewrite: Option<MessageRewrite>,
) -> Result<HttpResponse, HttpError> {
    let elements = take_elements(&mut resp);
    if !should_stamp(method, &resp) {
        return Ok(resp);
    }
    // `should_stamp` admits only bodies whose size hint is bounded by the
    // limit, so this read cannot exceed it; on success s3s stores the bytes
    // back into the body, which is what a non-Error document is sent with.
    let body = resp
        .body_mut()
        .store_all_limited(MAX_ERROR_BODY as usize)
        .await
        .map_err(HttpError::from_std_error)?;
    if let Some(stamped) = with_ids(&body, &elements, request_id, host_id, rewrite) {
        resp.headers_mut()
            .insert(CONTENT_LENGTH, HeaderValue::from(stamped.len()));
        *resp.body_mut() = Body::from(stamped);
    }
    Ok(resp)
}

/// Replaces an S3 `<Error>` document s3s produced for an IAM or STS request (bad signature,
/// unknown key, …) with the query-protocol error envelope.
pub(crate) async fn rewrap_query_error(
    method: &Method,
    service: QueryService,
    mut resp: HttpResponse,
    request_id: &str,
) -> Result<HttpResponse, HttpError> {
    take_elements(&mut resp);
    if !should_stamp(method, &resp) {
        return Ok(resp);
    }
    let body = resp
        .body_mut()
        .store_all_limited(MAX_ERROR_BODY as usize)
        .await
        .map_err(HttpError::from_std_error)?;
    if let Some((status, envelope)) = rewrap_s3_error(service, resp.status(), &body, request_id) {
        *resp.status_mut() = status;
        let headers = resp.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/xml"));
        headers.insert(CONTENT_LENGTH, HeaderValue::from(envelope.len()));
        *resp.body_mut() = Body::from(envelope);
    }
    Ok(resp)
}

/// The `(name, value)` elements an error asked for through [`ERROR_ELEMENT`], removed from the
/// response's headers whether or not its body is stamped. `with_elements` sets only visible ASCII;
/// a value that is not (or has no `=`) is dropped.
fn take_elements(resp: &mut HttpResponse) -> Vec<(String, String)> {
    let values: Vec<HeaderValue> = match resp.headers_mut().entry(ERROR_ELEMENT) {
        Entry::Occupied(entry) => entry.remove_entry_mult().1.collect(),
        Entry::Vacant(_) => return Vec::new(),
    };
    debug_assert!(
        values.iter().all(|v| v.to_str().is_ok()),
        "error element is not visible ASCII: {values:?}"
    );
    values
        .iter()
        .filter_map(|v| v.to_str().ok()?.split_once('='))
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect()
}

fn should_stamp(method: &Method, resp: &HttpResponse) -> bool {
    *method != Method::HEAD
        && resp.status().as_u16() >= 400
        && resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.contains("xml"))
        && resp
            .body()
            .size_hint()
            .upper()
            .is_some_and(|n| n <= MAX_ERROR_BODY)
}

/// Streams `xml` through unchanged, except that an `Error` root gets `elements` and then its
/// `RequestId`/`HostId` children replaced by the given ids, appended last, and a `Message` that
/// follows the `Code` of `rewrite` replaced by its message.
/// Returns `None` when the body is not a well-formed `Error` document.
fn with_ids(
    xml: &[u8],
    elements: &[(String, String)],
    request_id: &str,
    host_id: &str,
    rewrite: Option<MessageRewrite>,
) -> Option<Vec<u8>> {
    let mut reader = Reader::from_reader(xml);
    let mut writer = Writer::new(Vec::with_capacity(xml.len() + 128));
    let mut depth = 0usize;
    let mut skip_until: Option<usize> = None;
    let mut saw_root = false;
    let mut in_code = false;
    let mut code_matches = false;

    loop {
        let event = reader.read_event().ok()?;
        match &event {
            Event::Eof => break,
            Event::Start(start) => {
                depth += 1;
                if depth == 1 {
                    if start.name().as_ref() != ERROR {
                        return None;
                    }
                    saw_root = true;
                }
                if skip_until.is_some() {
                    continue;
                }
                if depth == 2 && is_id(start) {
                    skip_until = Some(depth);
                    continue;
                }
                in_code = depth == 2 && start.name().as_ref() == CODE;
                if let Some(rewrite) = rewrite
                    && code_matches
                    && depth == 2
                    && start.name().as_ref() == MESSAGE
                {
                    writer
                        .create_element(MESSAGE)
                        .write_text_content(BytesText::new(rewrite.message))
                        .ok()?;
                    skip_until = Some(depth);
                    continue;
                }
            }
            Event::Text(text) if in_code && skip_until.is_none() => {
                code_matches = rewrite.is_some_and(|r| &text[..] == r.code);
            }
            Event::End(_) => {
                in_code = false;
                let closing = depth;
                depth = depth.checked_sub(1)?;
                if let Some(target) = skip_until {
                    if closing == target {
                        skip_until = None;
                    }
                    continue;
                }
                if closing == 1 {
                    write_ids(&mut writer, elements, request_id, host_id)?;
                }
            }
            Event::Empty(start) => {
                if depth == 0 {
                    if start.name().as_ref() != ERROR {
                        return None;
                    }
                    saw_root = true;
                    writer
                        .write_event(Event::Start(BytesStart::new(ERROR)))
                        .ok()?;
                    write_ids(&mut writer, elements, request_id, host_id)?;
                    writer.write_event(Event::End(BytesEnd::new(ERROR))).ok()?;
                    continue;
                }
                if skip_until.is_some() || (depth == 1 && is_id(start)) {
                    continue;
                }
            }
            _ => {
                if skip_until.is_some() {
                    continue;
                }
            }
        }
        writer.write_event(event).ok()?;
    }

    (saw_root && depth == 0).then(|| writer.into_inner())
}

fn is_id(start: &BytesStart<'_>) -> bool {
    let name = start.name();
    name.as_ref() == REQUEST_ID || name.as_ref() == HOST_ID
}

fn write_ids(
    writer: &mut Writer<Vec<u8>>,
    elements: &[(String, String)],
    request_id: &str,
    host_id: &str,
) -> Option<()> {
    let elements = elements.iter().map(|(n, v)| (n.as_str(), v.as_str()));
    for (name, value) in elements.chain([(REQUEST_ID, request_id), (HOST_ID, host_id)]) {
        writer
            .create_element(name)
            .write_text_content(BytesText::new(value))
            .ok()?;
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use http::StatusCode;
    use http_body::Frame;
    use http_body_util::{BodyExt as _, Full, StreamBody};

    use super::*;

    const DECL: &str = r#"<?xml version="1.0" encoding="UTF-8"?>"#;

    fn stamp(xml: &str) -> Option<String> {
        with_ids(xml.as_bytes(), &[], "REQ123", "aG9zdA+/=", None)
            .map(|v| String::from_utf8(v).unwrap())
    }

    #[test]
    fn adds_both_elements() {
        let out = stamp(&format!("{DECL}<Error><Code>NoSuchBucket</Code></Error>")).unwrap();
        assert_eq!(
            out,
            format!(
                "{DECL}<Error><Code>NoSuchBucket</Code>\
                 <RequestId>REQ123</RequestId><HostId>aG9zdA+/=</HostId></Error>"
            )
        );
    }

    #[test]
    fn preserves_unknown_children_and_escaping() {
        let input = format!(
            "{DECL}<Error><Code>NoSuchKey</Code><Message>a &amp; b &lt;c&gt; &quot;d&quot;</Message>\
             <Key>k&apos;1</Key><Resource>/b/k</Resource><Nested><X a=\"1\">y</X><Z/></Nested></Error>"
        );
        let out = stamp(&input).unwrap();
        assert_eq!(
            out,
            format!(
                "{DECL}<Error><Code>NoSuchKey</Code><Message>a &amp; b &lt;c&gt; &quot;d&quot;</Message>\
                 <Key>k&apos;1</Key><Resource>/b/k</Resource><Nested><X a=\"1\">y</X><Z/></Nested>\
                 <RequestId>REQ123</RequestId><HostId>aG9zdA+/=</HostId></Error>"
            )
        );
    }

    #[test]
    fn replaces_pre_existing_ids() {
        let out = stamp(
            "<Error><RequestId>OLD</RequestId><Code>X</Code><HostId/><Nested><RequestId>keep</RequestId></Nested></Error>",
        )
        .unwrap();
        assert_eq!(
            out,
            "<Error><Code>X</Code><Nested><RequestId>keep</RequestId></Nested>\
             <RequestId>REQ123</RequestId><HostId>aG9zdA+/=</HostId></Error>"
        );
    }

    #[test]
    fn leaves_non_error_xml_untouched() {
        assert_eq!(stamp("<ListAllMyBucketsResult/>"), None);
        assert_eq!(stamp("<Other><Code>X</Code></Other>"), None);
    }

    #[test]
    fn leaves_malformed_xml_untouched() {
        assert_eq!(stamp("<Error><Code>X</Error>"), None);
        assert_eq!(stamp("<Error><Code>X</Code>"), None);
        assert_eq!(stamp("not xml"), None);
    }

    fn error_response(body: Vec<u8>) -> HttpResponse {
        let mut resp = HttpResponse::new(Body::from(body));
        *resp.status_mut() = StatusCode::NOT_FOUND;
        resp.headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/xml"));
        resp
    }

    #[tokio::test]
    async fn stamps_error_responses_and_fixes_content_length() {
        let body = b"<Error><Code>NoSuchBucket</Code></Error>".to_vec();
        let mut resp = error_response(body.clone());
        resp.headers_mut()
            .insert(CONTENT_LENGTH, HeaderValue::from(body.len()));
        let mut resp = stamp_error_body(&Method::GET, resp, "REQ123", "aG9zdA+/=")
            .await
            .unwrap();
        let out = resp.body_mut().take_bytes().unwrap();
        assert!(out.ends_with(b"<RequestId>REQ123</RequestId><HostId>aG9zdA+/=</HostId></Error>"));
        assert_eq!(resp.headers()[CONTENT_LENGTH], HeaderValue::from(out.len()));
    }

    #[tokio::test]
    async fn moves_requested_elements_into_the_body() {
        for method in [Method::GET, Method::HEAD] {
            let mut resp =
                error_response(b"<Error><Code>X</Code><Message>m</Message></Error>".to_vec());
            for value in ["Header=Transfer-Encoding", "Detail=a&b", "junk"] {
                resp.headers_mut()
                    .append(ERROR_ELEMENT, HeaderValue::from_static(value));
            }
            let mut resp = stamp_error_body(&method, resp, "R", "H").await.unwrap();
            assert!(!resp.headers().contains_key(ERROR_ELEMENT), "{method}");
            if method == Method::GET {
                let out = resp.body_mut().take_bytes().unwrap();
                assert_eq!(
                    std::str::from_utf8(&out).unwrap(),
                    "<Error><Code>X</Code><Message>m</Message><Header>Transfer-Encoding</Header>\
                     <Detail>a&amp;b</Detail><RequestId>R</RequestId><HostId>H</HostId></Error>"
                );
            }
        }
    }

    #[tokio::test]
    async fn rewrites_the_message_of_the_named_code_only() {
        let rewrite = Some(MessageRewrite {
            code: "X",
            message: "new & improved",
        });
        let stamp = |body: &'static [u8], method: Method| async move {
            let mut resp =
                stamp_error_body_with(&method, error_response(body.to_vec()), "R", "H", rewrite)
                    .await
                    .unwrap();
            String::from_utf8(resp.body_mut().take_bytes().unwrap().to_vec()).unwrap()
        };
        assert_eq!(
            stamp(
                b"<Error><Code>X</Code><Message>old</Message></Error>",
                Method::GET
            )
            .await,
            "<Error><Code>X</Code><Message>new &amp; improved</Message>\
             <RequestId>R</RequestId><HostId>H</HostId></Error>"
        );
        assert_eq!(
            stamp(
                b"<Error><Code>Y</Code><Message>old</Message></Error>",
                Method::GET
            )
            .await,
            "<Error><Code>Y</Code><Message>old</Message><RequestId>R</RequestId><HostId>H</HostId></Error>"
        );
        assert_eq!(
            stamp(
                b"<Error><Code>X</Code><Message>old</Message></Error>",
                Method::HEAD
            )
            .await,
            "<Error><Code>X</Code><Message>old</Message></Error>"
        );
    }

    #[tokio::test]
    async fn leaves_oversized_bodies_untouched() {
        let mut body = b"<Error><Code>X</Code><Message>".to_vec();
        body.resize(MAX_ERROR_BODY as usize + 1, b'a');
        body.extend_from_slice(b"</Message></Error>");
        let mut resp = stamp_error_body(&Method::GET, error_response(body.clone()), "R", "H")
            .await
            .unwrap();
        assert_eq!(resp.body_mut().take_bytes().unwrap(), body);
    }

    #[tokio::test]
    async fn leaves_head_and_success_responses_untouched() {
        let body = b"<Error><Code>X</Code></Error>".to_vec();
        let mut resp = stamp_error_body(&Method::HEAD, error_response(body.clone()), "R", "H")
            .await
            .unwrap();
        assert_eq!(resp.body_mut().take_bytes().unwrap(), body);

        let mut ok = error_response(body.clone());
        *ok.status_mut() = StatusCode::OK;
        let mut resp = stamp_error_body(&Method::GET, ok, "R", "H").await.unwrap();
        assert_eq!(resp.body_mut().take_bytes().unwrap(), body);
    }

    fn streaming_error_response(body: Body) -> HttpResponse {
        let mut resp = error_response(Vec::new());
        *resp.body_mut() = body;
        resp
    }

    async fn collect(resp: HttpResponse) -> Bytes {
        resp.into_body().collect().await.unwrap().to_bytes()
    }

    #[tokio::test]
    async fn stamps_small_streaming_bodies() {
        let body = Body::http_body(Full::new(Bytes::from_static(
            b"<Error><Code>NoSuchBucket</Code></Error>",
        )));
        assert!(body.bytes().is_none(), "test body must not be buffered");
        let resp = stamp_error_body(&Method::GET, streaming_error_response(body), "R", "H")
            .await
            .unwrap();
        let expected =
            b"<Error><Code>NoSuchBucket</Code><RequestId>R</RequestId><HostId>H</HostId></Error>";
        assert_eq!(
            resp.headers()[CONTENT_LENGTH],
            HeaderValue::from(expected.len())
        );
        assert_eq!(&collect(resp).await[..], expected);
    }

    #[tokio::test]
    async fn leaves_large_streaming_bodies_intact() {
        let mut bytes = b"<Error><Code>X</Code><Message>".to_vec();
        bytes.resize(MAX_ERROR_BODY as usize + 1, b'a');
        bytes.extend_from_slice(b"</Message></Error>");
        let body = Body::http_body(Full::new(Bytes::from(bytes.clone())));
        let resp = stamp_error_body(&Method::GET, streaming_error_response(body), "R", "H")
            .await
            .unwrap();
        assert_eq!(collect(resp).await, bytes);
    }

    #[tokio::test]
    async fn leaves_streaming_bodies_of_unknown_size_intact() {
        let bytes = Bytes::from_static(b"<Error><Code>X</Code></Error>");
        let frames = futures_util::stream::iter([Ok::<_, std::convert::Infallible>(Frame::data(
            bytes.clone(),
        ))]);
        let body = Body::http_body(StreamBody::new(frames));
        let resp = stamp_error_body(&Method::GET, streaming_error_response(body), "R", "H")
            .await
            .unwrap();
        assert_eq!(collect(resp).await, bytes);
    }
}
