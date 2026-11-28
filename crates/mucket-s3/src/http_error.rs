//! S3 `<Error>` documents for responses built outside s3s's typed operations.

use http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use http::{HeaderValue, StatusCode};
use s3s::Body;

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

fn escape_into(out: &mut String, text: &str) {
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
