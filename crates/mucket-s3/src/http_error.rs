//! S3 `<Error>` documents for responses built outside s3s's typed operations.

use http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use http::{HeaderValue, StatusCode};
use s3s::{Body, S3Error};

/// `<?xml …?><Error><Code/><Message/>{<Name>value</Name> per extra}</Error>`, text XML-escaped.
pub fn error_response(
    status: StatusCode,
    code: &str,
    message: &str,
    extra: &[(&str, &str)],
) -> http::Response<Body> {
    let mut xml = String::from(r#"<?xml version="1.0" encoding="UTF-8"?><Error>"#);
    for (name, value) in [("Code", code), ("Message", message)].iter().chain(extra) {
        xml.push('<');
        xml.push_str(name);
        xml.push('>');
        escape_into(&mut xml, value);
        xml.push_str("</");
        xml.push_str(name);
        xml.push('>');
    }
    xml.push_str("</Error>");
    let len = xml.len();
    let mut resp = http::Response::new(Body::from(xml));
    *resp.status_mut() = status;
    let headers = resp.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/xml"));
    headers.insert(CONTENT_LENGTH, HeaderValue::from(len));
    resp
}

/// The `<Error>` document of `err`: its status (else its code's, else 500) and its message.
pub fn s3_error_response(err: &S3Error) -> http::Response<Body> {
    s3_error_response_with(err, &[])
}

/// [`s3_error_response`] with `extra` elements after the message.
pub fn s3_error_response_with(err: &S3Error, extra: &[(&str, &str)]) -> http::Response<Body> {
    error_response(
        err.status_code()
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        err.code().as_str(),
        err.message().unwrap_or_default(),
        extra,
    )
}

/// XML text escaping that keeps the document well-formed XML 1.0 for any input: tab, LF and CR
/// become character references; the characters XML 1.0 cannot hold at all (other C0 controls,
/// U+FFFE, U+FFFF) are percent-encoded as UTF-8 bytes, and `%` itself is passed through. The
/// encoding is lossy: a literal `%XX` in the text reads the same as an encoded character
/// (unverified: what S3 does with these characters).
pub(crate) fn escape_into(out: &mut String, text: &str) {
    for c in text.chars() {
        match c {
            '\t' => out.push_str("&#x9;"),
            '\n' => out.push_str("&#xA;"),
            '\r' => out.push_str("&#xD;"),
            c if not_xml(c) => {
                let mut buf = [0u8; 4];
                for b in c.encode_utf8(&mut buf).bytes() {
                    out.push_str(&format!("%{b:02X}"));
                }
            }
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
}

fn not_xml(c: char) -> bool {
    (c < ' ' && !matches!(c, '\t' | '\n' | '\r')) || c == '\u{fffe}' || c == '\u{ffff}'
}

#[cfg(test)]
mod tests {
    use super::*;

    fn code_and_message(resp: &mut http::Response<Body>) -> (String, String) {
        let body = resp.body_mut().bytes().unwrap();
        let text = std::str::from_utf8(&body).unwrap();
        let doc = roxmltree::Document::parse(text).unwrap();
        let field = |name: &str| {
            doc.root_element()
                .children()
                .find(|n| n.tag_name().name() == name)
                .map(|n| n.text().unwrap_or_default().to_owned())
                .unwrap()
        };
        (field("Code"), field("Message"))
    }

    #[test]
    fn error_response_from_s3_error() {
        let mut resp = s3_error_response(&s3s::s3_error!(NoSuchBucket));
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert_eq!(code_and_message(&mut resp).0, "NoSuchBucket");

        let mut resp = s3_error_response(&s3s::s3_error!(AccessDenied, "m"));
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            code_and_message(&mut resp),
            ("AccessDenied".to_owned(), "m".to_owned())
        );

        let mut custom = S3Error::new(s3s::S3ErrorCode::Custom("Precondition".into()));
        custom.set_status_code(StatusCode::PRECONDITION_FAILED);
        let mut resp = s3_error_response(&custom);
        assert_eq!(resp.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(
            code_and_message(&mut resp),
            ("Precondition".to_owned(), String::new())
        );

        let resp = s3_error_response(&S3Error::new(s3s::S3ErrorCode::Custom("X".into())));
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn error_bodies() {
        let mut resp = error_response(
            StatusCode::FORBIDDEN,
            "AccessForbidden",
            "a <b> & 'c'",
            &[("Method", "PUT"), ("ResourceType", "OBJECT")],
        );
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        assert_eq!(resp.headers()[CONTENT_TYPE], "application/xml");
        let body = resp.body_mut().bytes().unwrap();
        assert_eq!(
            resp.headers()[CONTENT_LENGTH],
            HeaderValue::from(body.len())
        );

        let text = std::str::from_utf8(&body).unwrap();
        let doc = roxmltree::Document::parse(text).unwrap();
        let fields: Vec<(String, String)> = doc
            .root_element()
            .children()
            .filter(roxmltree::Node::is_element)
            .map(|n| {
                (
                    n.tag_name().name().to_owned(),
                    n.text().unwrap_or_default().to_owned(),
                )
            })
            .collect();
        assert_eq!(
            fields,
            [
                ("Code".to_owned(), "AccessForbidden".to_owned()),
                ("Message".to_owned(), "a <b> & 'c'".to_owned()),
                ("Method".to_owned(), "PUT".to_owned()),
                ("ResourceType".to_owned(), "OBJECT".to_owned()),
            ]
        );
    }

    #[test]
    fn control_characters_are_encoded_lossily() {
        let escaped = |text: &str| {
            let mut out = String::new();
            escape_into(&mut out, text);
            out
        };
        assert_eq!(escaped("k\u{1}"), "k%01");
        assert_eq!(escaped("k%01"), "k%01");
        assert_eq!(escaped("100%"), "100%");
        assert_eq!(escaped("k%01\u{1}"), "k%01%01");
        assert_eq!(escaped("%\u{ffff}&"), "%%EF%BF%BF&amp;");
        assert_eq!(escaped("a%\tb\n\r"), "a%&#x9;b&#xA;&#xD;");
        assert_eq!(escaped("k%01"), escaped("k\u{1}"));
    }
}
