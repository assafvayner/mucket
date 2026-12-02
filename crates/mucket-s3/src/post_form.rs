//! POST Object form reader ("POST design" steps 2, 3 and 5 of the Plan 5 design).
//!
//! Only the fields before the part named `file` are held, under `MAX_PRE_FILE_BYTES`; the file
//! part is handed to the caller as a stream that ends at the delimiter after it. Nothing behind
//! that delimiter is read. A file whose data contains `\r\n--<boundary>` followed by other bytes
//! ends there: the sender broke RFC 2046 §5.1.1 and the reader cannot tell.
//!
//! The pre-file budget counts the bytes handed to the parser; one transport chunk (at most
//! 64 KiB, already allocated by hyper) may be held beyond it.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, ready};

use bytes::Bytes;
use futures_util::{Stream, StreamExt as _};
use http::header::CONTENT_TYPE;
use http::{HeaderMap, StatusCode};
use s3s::dto::ServerSideEncryption;
use s3s::{S3Error, S3ErrorCode};
use s3s_multipart::{
    Boundary, Error as MultipartError, Multipart, Part, parse_content_disposition,
};

use crate::checksum;

/// S3's limit on the form fields before the file: Σ(name + value bytes).
pub(crate) const MAX_PRE_FILE_BYTES: u64 = 20_480;
/// Bound on one part's header block; only the first three header lines of a part are looked at.
pub(crate) const PART_HEADER_LIMIT: usize = 8 * 1024;
/// Bound on the body bytes read before the file data begins (preamble, delimiters, part headers
/// and fields), refused as a malformed form: S3 answers MalformedPOSTRequest to a form with 30,000
/// bytes of part headers before the file (observed); its own threshold is unknown.
pub(crate) const MAX_PRE_FILE_CONSUMED: u64 = MAX_PRE_FILE_BYTES + PART_HEADER_LIMIT as u64;
/// Largest piece taken from the body at a time; a file chunk is at most this plus the up to 73
/// bytes the parser holds back while looking for the delimiter.
pub(crate) const MAX_CHUNK: usize = 64 * 1024;

pub(crate) type BodyError = Box<dyn std::error::Error + Send + Sync + 'static>;
pub(crate) type FileStream =
    Pin<Box<dyn Stream<Item = Result<Bytes, BodyError>> + Send + Sync + 'static>>;

pub(crate) struct PostForm {
    /// Lowercased names in order of first appearance; a repeated name joins its values with `,`.
    pub fields: Vec<(String, String)>,
    /// How many fields named `key` the form has.
    pub key_parts: usize,
    /// The file part's `filename` after its last `/` or `\`; empty when absent.
    pub file_name: String,
    /// Ends at the delimiter after the file; ends with an error when the body ends before it.
    pub file: FileStream,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FormError {
    NotMultipart,
    Malformed,
    PreFileTooLarge,
    /// More than `MAX_PRE_FILE_CONSUMED` body bytes before the file.
    PreFileFramingTooLarge,
    NoFile,
    /// The body has no `--<boundary>` at all.
    NoParts,
}

impl FormError {
    pub(crate) fn into_s3(self) -> S3Error {
        let (code, status, message) = match self {
            FormError::NotMultipart => (
                S3ErrorCode::RequestIsNotMultiPartContent,
                StatusCode::PRECONDITION_FAILED,
                "A bucket POST request must be of the enclosure-type multipart/form-data.",
            ),
            FormError::Malformed | FormError::PreFileFramingTooLarge => (
                S3ErrorCode::MalformedPOSTRequest,
                StatusCode::BAD_REQUEST,
                "The body of your POST request is not well-formed multipart/form-data.",
            ),
            // AWS's code and message, not the documented `MaxPostPreDataLengthExceededError`
            // (observed, run 7).
            FormError::PreFileTooLarge => (
                S3ErrorCode::Custom("MaxPostPreDataLengthExceeded".into()),
                StatusCode::BAD_REQUEST,
                "Your POST request fields preceeding the upload file was too large.",
            ),
            FormError::NoFile => (
                S3ErrorCode::InvalidArgument,
                StatusCode::BAD_REQUEST,
                "POST requires exactly one file upload per request.",
            ),
            // unverified: the message (AWS's code observed for the body `junk`).
            FormError::NoParts => (
                S3ErrorCode::InvalidArgument,
                StatusCode::BAD_REQUEST,
                "Bucket POST must contain a field named 'key'.  If it is specified, please check the order of the fields.",
            ),
        };
        let mut err = S3Error::with_message(code, message);
        err.set_status_code(status);
        err
    }
}

const OWS: [char; 2] = [' ', '\t'];

/// The `boundary` of the request's single `Content-Type`, which must be `multipart/form-data`
/// (ASCII-case-insensitive); the boundary is 1–70 RFC 2046 `bchars`, optionally quoted, and
/// named once.
pub(crate) fn boundary(headers: &HeaderMap) -> Result<Vec<u8>, FormError> {
    let mut values = headers.get_all(CONTENT_TYPE).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return Err(FormError::NotMultipart);
    };
    let value = value.to_str().map_err(|_| FormError::NotMultipart)?;
    let (media_type, mut rest) = value.split_once(';').unwrap_or((value, ""));
    if !media_type
        .trim_matches(OWS)
        .eq_ignore_ascii_case("multipart/form-data")
    {
        return Err(FormError::NotMultipart);
    }
    let mut found = None;
    loop {
        rest = rest.trim_start_matches(OWS);
        if rest.is_empty() {
            break;
        }
        let (name, after) = rest.split_once('=').ok_or(FormError::NotMultipart)?;
        let (value, next) = parameter_value(after)?;
        if name.trim_matches(OWS).eq_ignore_ascii_case("boundary") {
            if found.is_some() {
                return Err(FormError::NotMultipart);
            }
            found = Some(value);
        }
        rest = next;
    }
    let found = found.ok_or(FormError::NotMultipart)?;
    Boundary::new(found.as_bytes()).map_err(|_| FormError::NotMultipart)?;
    Ok(found.into_bytes())
}

/// A token or quoted-string parameter value and what follows its `;`.
fn parameter_value(input: &str) -> Result<(String, &str), FormError> {
    let input = input.trim_start_matches(OWS);
    let Some(quoted) = input.strip_prefix('"') else {
        let (value, next) = input.split_once(';').unwrap_or((input, ""));
        return Ok((value.trim_matches(OWS).to_owned(), next));
    };
    let mut value = String::new();
    let mut chars = quoted.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '\\' => value.push(chars.next().ok_or(FormError::NotMultipart)?.1),
            '"' => {
                let after = quoted[i + 1..].trim_start_matches(OWS);
                return match after.strip_prefix(';') {
                    Some(next) => Ok((value, next)),
                    None if after.is_empty() => Ok((value, after)),
                    None => Err(FormError::NotMultipart),
                };
            }
            c => value.push(c),
        }
    }
    Err(FormError::NotMultipart)
}

#[derive(Debug)]
struct PreFileLimit;

impl std::fmt::Display for PreFileLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("form fields preceding the file exceed the read limit")
    }
}

impl std::error::Error for PreFileLimit {}

/// The body as the parser sees it: chunks of at most `MAX_CHUNK` bytes, and no byte beyond
/// `budget` handed out (the inner stream is not polled once the budget is spent). The budget is
/// lifted when the file part begins. `delimiter_seen` is set once the bytes handed out contain
/// `--<boundary>`.
struct Metered<S> {
    inner: S,
    pending: Bytes,
    handed_out: u64,
    budget: Arc<AtomicU64>,
    delimiter: Vec<u8>,
    tail: Vec<u8>,
    delimiter_seen: Arc<AtomicBool>,
}

impl<S> Metered<S> {
    fn watch(&mut self, piece: &[u8]) {
        if self.delimiter_seen.load(Ordering::Relaxed) {
            return;
        }
        self.tail.extend_from_slice(piece);
        let n = self.delimiter.len();
        if self.tail.windows(n).any(|w| w == self.delimiter.as_slice()) {
            self.delimiter_seen.store(true, Ordering::Release);
            self.tail = Vec::new();
        } else {
            let keep = self.tail.len().min(n - 1);
            self.tail.drain(..self.tail.len() - keep);
        }
    }
}

impl<S> Stream for Metered<S>
where
    S: Stream<Item = Result<Bytes, BodyError>> + Unpin,
{
    type Item = Result<Bytes, MultipartError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let allowed = this
            .budget
            .load(Ordering::Acquire)
            .saturating_sub(this.handed_out);
        if allowed == 0 {
            return Poll::Ready(Some(Err(MultipartError::stream_read_failed(PreFileLimit))));
        }
        if this.pending.is_empty() {
            match ready!(Pin::new(&mut this.inner).poll_next(cx)) {
                Some(Ok(chunk)) => this.pending = chunk,
                Some(Err(e)) => {
                    return Poll::Ready(Some(Err(MultipartError::stream_read_failed(e))));
                }
                None => return Poll::Ready(None),
            }
        }
        let n = this
            .pending
            .len()
            .min(MAX_CHUNK)
            .min(usize::try_from(allowed).unwrap_or(usize::MAX));
        this.handed_out = this.handed_out.saturating_add(n as u64);
        let piece = this.pending.split_to(n);
        this.watch(&piece);
        Poll::Ready(Some(Ok(piece)))
    }
}

fn form_error(e: &MultipartError) -> FormError {
    match e {
        MultipartError::StreamReadFailed(source) if source.is::<PreFileLimit>() => {
            FormError::PreFileFramingTooLarge
        }
        _ => FormError::Malformed,
    }
}

fn body_error(e: MultipartError) -> BodyError {
    match e {
        MultipartError::StreamReadFailed(source) => source,
        e => Box::new(e),
    }
}

struct PartHead {
    name: String,
    file_name: Option<String>,
    /// The part has a header other than `Content-Disposition` and `Content-Type`.
    other_headers: bool,
}

fn utf8(bytes: &[u8]) -> Result<String, FormError> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| FormError::Malformed)
}

/// `Content-Disposition` (`form-data`, a non-empty `name`, `filename`; quoted values verbatim,
/// `filename*` not read) and `Content-Type` (not used: the object's type comes from the
/// `Content-Type` field), each at most once; other headers are skipped.
async fn read_head<S>(part: &mut Part<'_, S>) -> Result<PartHead, FormError>
where
    S: Stream<Item = Result<Bytes, MultipartError>> + Send + Unpin,
{
    let mut disposition = None;
    let mut content_type = false;
    let mut other_headers = false;
    while let Some(header) = part.next_header().await.map_err(|e| form_error(&e))? {
        if header.name.eq_ignore_ascii_case("content-disposition") {
            let cd = parse_content_disposition(header.value).ok_or(FormError::Malformed)?;
            let name = utf8(cd.name.ok_or(FormError::Malformed)?)?;
            let file_name = cd.file_name.map(utf8).transpose()?;
            if name.is_empty() || disposition.replace((name, file_name)).is_some() {
                return Err(FormError::Malformed);
            }
        } else if header.name.eq_ignore_ascii_case("content-type") {
            if std::mem::replace(&mut content_type, true) {
                return Err(FormError::Malformed);
            }
        } else {
            other_headers = true;
        }
    }
    let (name, file_name) = disposition.ok_or(FormError::Malformed)?;
    Ok(PartHead {
        name,
        file_name,
        other_headers,
    })
}

fn add_field_bytes(total: &mut u64, n: usize) -> Result<(), FormError> {
    *total = total.saturating_add(n as u64);
    if *total > MAX_PRE_FILE_BYTES {
        return Err(FormError::PreFileTooLarge);
    }
    Ok(())
}

/// Reads the fields up to the part named `file` (ASCII-case-insensitive) and returns with the
/// file part's data as a stream. Before the file: Σ(name + value bytes) > `MAX_PRE_FILE_BYTES`
/// → `PreFileTooLarge`; more than `MAX_PRE_FILE_CONSUMED` body bytes → `PreFileFramingTooLarge`
/// when a preamble without any delimiter or a part header other than `Content-Disposition` and
/// `Content-Type` came before, `PreFileTooLarge` otherwise (fields and their plain framing);
/// a body without any
/// `--<boundary>` → `NoParts`; any other framing, header or encoding fault, or an error of `body`
/// → `Malformed`. Cancel-safe: dropping the future drops the body.
// unverified: AWS's own rule between the two answers; observed are MalformedPOSTRequest for
// 30,000 bytes of extra part headers (runs 3-6) and MaxPostPreDataLengthExceeded for 250
// fields of 100 bytes (run 7).
pub(crate) async fn read_form<S>(body: S, boundary: &[u8]) -> Result<PostForm, FormError>
where
    S: Stream<Item = Result<Bytes, BodyError>> + Send + Sync + Unpin + 'static,
{
    let boundary = Boundary::new(boundary).map_err(|_| FormError::NotMultipart)?;
    let budget = Arc::new(AtomicU64::new(MAX_PRE_FILE_CONSUMED));
    let delimiter_seen = Arc::new(AtomicBool::new(false));
    let body = Metered {
        inner: body,
        pending: Bytes::new(),
        handed_out: 0,
        budget: budget.clone(),
        delimiter: [&b"--"[..], boundary.as_bytes()].concat(),
        tail: Vec::new(),
        delimiter_seen: delimiter_seen.clone(),
    };
    let mut multipart = Multipart::new(body, &boundary, PART_HEADER_LIMIT);
    let mut padded = false;
    match read_parts(&mut multipart, &budget, &delimiter_seen, &mut padded).await {
        Err(FormError::PreFileFramingTooLarge)
            if !padded && delimiter_seen.load(Ordering::Acquire) =>
        {
            Err(FormError::PreFileTooLarge)
        }
        result => result,
    }
}

/// `read_form`'s loop over the parts; `padded` is set once a part before the file has a header
/// other than `Content-Disposition` and `Content-Type`.
async fn read_parts<S>(
    multipart: &mut Multipart<Metered<S>>,
    budget: &AtomicU64,
    delimiter_seen: &AtomicBool,
    padded: &mut bool,
) -> Result<PostForm, FormError>
where
    S: Stream<Item = Result<Bytes, BodyError>> + Send + Sync + Unpin + 'static,
{
    let mut fields: Vec<(String, String)> = Vec::new();
    let mut key_parts = 0;
    let mut field_bytes = 0;
    loop {
        let mut part = match multipart.next_part().await {
            Ok(Some(part)) => part,
            Ok(None) => return Err(FormError::NoFile),
            Err(MultipartError::InvalidFormat) if !delimiter_seen.load(Ordering::Acquire) => {
                return Err(FormError::NoParts);
            }
            Err(e) => return Err(form_error(&e)),
        };
        let head = read_head(&mut part).await?;
        if head.name.eq_ignore_ascii_case("file") {
            let data = part.take_data_stream().map_err(|e| form_error(&e))?;
            budget.store(u64::MAX, Ordering::Release);
            let file_name = head
                .file_name
                .as_deref()
                .and_then(|f| f.rsplit(['/', '\\']).next())
                .unwrap_or_default()
                .to_owned();
            return Ok(PostForm {
                fields,
                key_parts,
                file_name,
                file: Box::pin(data.map(|chunk| chunk.map_err(body_error))),
            });
        }
        *padded |= head.other_headers;
        let name = head.name.to_ascii_lowercase();
        if name == "key" {
            key_parts += 1;
        }
        add_field_bytes(&mut field_bytes, name.len())?;
        let mut value = Vec::new();
        while let Some(chunk) = part.next_data().await.map_err(|e| form_error(&e))? {
            add_field_bytes(&mut field_bytes, chunk.len())?;
            value.extend_from_slice(&chunk);
        }
        let value = String::from_utf8(value).map_err(|_| FormError::Malformed)?;
        match fields.iter_mut().find(|(n, _)| *n == name) {
            Some((_, joined)) => {
                joined.push(',');
                joined.push_str(&value);
            }
            None => fields.push((name, value)),
        }
    }
}

impl PostForm {
    pub(crate) fn get(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    /// Replaces every `${filename}` in the `key` field; AWS documents the variable for `key` only.
    pub(crate) fn expand_filename(&mut self) {
        if let Some((_, key)) = self.fields.iter_mut().find(|(n, _)| n == "key") {
            *key = key.replace("${filename}", &self.file_name);
        }
    }
}

/// How the POST handler treats a form field (Plan 5 pre-flight ruling 7(b)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FieldClass {
    /// A field of the "Fields" table: the handler interprets it.
    Handled,
    /// `x-ignore-*`: ignored, as S3 documents.
    Ignored,
    /// Documented by S3 for this field or value, not implemented by Mucket: `501`.
    Unsupported,
    /// A name S3 does not document: a signed form must cover it by a policy condition
    /// (`check_policy` refuses it otherwise); then ignored, as on an anonymous form.
    Undocumented,
}

/// Fields of the "Fields" table besides `x-amz-meta-*`, the supported checksum values and the
/// value-checked `x-amz-server-side-encryption` and `x-amz-checksum-algorithm`. `acl` is decided by
/// the object-write ACL rule after authorization. `x-amz-grant-*` is `Undocumented`: AWS stores a
/// POST whose grant field names an id of no account (observed, run 5), so the field is ignored.
const HANDLED_FIELDS: [&str; 22] = [
    "acl",
    "key",
    "policy",
    "x-amz-algorithm",
    "x-amz-credential",
    "x-amz-date",
    "x-amz-signature",
    "x-amz-security-token",
    "bucket",
    "success_action_status",
    "success_action_redirect",
    "redirect",
    "content-type",
    "cache-control",
    "content-disposition",
    "content-encoding",
    "content-language",
    "expires",
    "content-md5",
    "x-amz-storage-class",
    "x-amz-website-redirect-location",
    "tagging",
];

/// Documented by S3, not implemented by Mucket (`501`): the SigV2 fields and conditional writes.
pub(crate) const UNSUPPORTED_FIELDS: [&str; 4] =
    ["awsaccesskeyid", "signature", "if-match", "if-none-match"];
/// SSE-KMS / SSE-C, object lock, and every checksum field other than the supported ones.
pub(crate) const UNSUPPORTED_FIELD_PREFIXES: [&str; 3] = [
    "x-amz-server-side-encryption-",
    "x-amz-object-lock-",
    "x-amz-checksum-",
];

/// `name` is lowercase. Value-dependent: `x-amz-server-side-encryption` other than `AES256` and
/// `x-amz-checksum-algorithm` naming an algorithm Mucket lacks are `Unsupported`; an unknown
/// algorithm name is left to put_object's own `400`.
pub(crate) fn classify_field(name: &str, value: &str) -> FieldClass {
    let supported = |yes: bool| {
        if yes {
            FieldClass::Handled
        } else {
            FieldClass::Unsupported
        }
    };
    match name {
        "x-amz-server-side-encryption" => supported(value == ServerSideEncryption::AES256),
        "x-amz-checksum-algorithm" => supported(!matches!(
            checksum::requested_algorithm(value),
            Err(e) if *e.code() == S3ErrorCode::NotImplemented
        )),
        _ if name.starts_with("x-ignore-") => FieldClass::Ignored,
        _ if HANDLED_FIELDS.contains(&name)
            || name.starts_with("x-amz-meta-")
            || checksum::Algo::ALL.iter().any(|a| a.header_name() == name) =>
        {
            FieldClass::Handled
        }
        _ if UNSUPPORTED_FIELDS.contains(&name)
            || UNSUPPORTED_FIELD_PREFIXES
                .iter()
                .any(|p| name.starts_with(p)) =>
        {
            FieldClass::Unsupported
        }
        _ => FieldClass::Undocumented,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use futures_util::stream;
    use http::HeaderValue;

    use super::*;

    const B: &str = "b0und4ry";

    type Parts<'a> = [(&'a str, Option<&'a str>, &'a [u8])];

    fn part_bytes(out: &mut Vec<u8>, params: &str, content_type: Option<&str>, data: &[u8]) {
        out.extend_from_slice(
            format!("--{B}\r\nContent-Disposition: form-data; {params}\r\n").as_bytes(),
        );
        if let Some(ct) = content_type {
            out.extend_from_slice(format!("Content-Type: {ct}\r\n").as_bytes());
        }
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(data);
        out.extend_from_slice(b"\r\n");
    }

    fn form(parts: &Parts<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        for (params, ct, data) in parts {
            part_bytes(&mut out, params, *ct, data);
        }
        out.extend_from_slice(format!("--{B}--\r\n").as_bytes());
        out
    }

    /// Yields queued items and counts the bytes and items handed out.
    struct Source {
        items: VecDeque<Result<Bytes, BodyError>>,
        pulled: Arc<AtomicU64>,
    }

    impl Stream for Source {
        type Item = Result<Bytes, BodyError>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let item = self.items.pop_front();
            if let Some(Ok(b)) = &item {
                self.pulled.fetch_add(b.len() as u64, Ordering::Relaxed);
            }
            Poll::Ready(item)
        }
    }

    fn chunks(bytes: &[u8], n: usize) -> Source {
        Source {
            items: bytes
                .chunks(n)
                .map(|c| Ok(Bytes::copy_from_slice(c)))
                .collect(),
            pulled: Arc::default(),
        }
    }

    async fn read(bytes: &[u8]) -> Result<PostForm, FormError> {
        read_form(chunks(bytes, 7), B.as_bytes()).await
    }

    fn error(r: Result<PostForm, FormError>) -> FormError {
        match r {
            Ok(_) => panic!("expected an error"),
            Err(e) => e,
        }
    }

    async fn drain(mut file: FileStream) -> Result<Vec<u8>, BodyError> {
        let mut out = Vec::new();
        while let Some(chunk) = file.next().await {
            out.extend_from_slice(&chunk?);
        }
        Ok(out)
    }

    fn fields(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(n, v)| ((*n).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn content_types(values: &[&[u8]]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for v in values {
            h.append(CONTENT_TYPE, HeaderValue::from_bytes(v).unwrap());
        }
        h
    }

    #[test]
    fn boundary_parsing() {
        assert_eq!(
            boundary(&content_types(&[b"multipart/form-data; boundary=abc"])),
            Ok(b"abc".to_vec())
        );
        assert_eq!(
            boundary(&content_types(&[
                b"Multipart/Form-Data ; charset=utf-8; BOUNDARY=\"a b\"; x=y"
            ])),
            Ok(b"a b".to_vec())
        );
        let seventy = format!("multipart/form-data; boundary={}", "a".repeat(70));
        assert_eq!(
            boundary(&content_types(&[seventy.as_bytes()])),
            Ok(vec![b'a'; 70])
        );
        let seventy_one = format!("multipart/form-data; boundary={}", "a".repeat(71));
        let two = content_types(&[
            b"multipart/form-data; boundary=a",
            b"multipart/form-data; boundary=a",
        ]);
        for headers in [
            HeaderMap::new(),
            two,
            content_types(&[b"multipart/mixed; boundary=a"]),
            content_types(&[b"multipart/form-data+x; boundary=a"]),
            content_types(&[b"multipart/form-data"]),
            content_types(&[b"multipart/form-data; boundary="]),
            content_types(&[b"multipart/form-data; boundary=\"\""]),
            content_types(&[seventy_one.as_bytes()]),
            content_types(&[b"multipart/form-data; boundary=a\xe9b"]),
            content_types(&[b"application/x-multipart-thing"]),
            content_types(&[b"multipart/form-data; boundary=a; boundary=b"]),
            content_types(&[b"multipart/form-data; boundary=a*b"]),
            content_types(&[b"multipart/form-data; boundary=\"abc"]),
            content_types(&[b"multipart/form-data; boundary"]),
        ] {
            assert_eq!(
                boundary(&headers),
                Err(FormError::NotMultipart),
                "{headers:?}"
            );
        }
    }

    #[tokio::test]
    async fn fields_and_file() {
        let body = form(&[
            ("name=\"Key\"", None, b"k"),
            ("name=\"X-Amz-Meta-A\"", None, b"1"),
            ("name=\"x-amz-meta-a\"", None, b"2"),
            (
                "name=\"file\"; filename=\"C:\\dir\\photo.jpg\"",
                Some("image/jpeg"),
                b"DATA",
            ),
        ]);
        let f = read(&body).await.unwrap();
        assert_eq!(f.fields, fields(&[("key", "k"), ("x-amz-meta-a", "1,2")]));
        assert_eq!(f.get("key"), Some("k"));
        assert_eq!(f.get("nope"), None);
        assert_eq!(f.file_name, "photo.jpg");
        assert_eq!(drain(f.file).await.unwrap(), b"DATA");

        let f = read(&form(&[(
            "name=\"file\"; filename=\"a/b/c.txt\"",
            None,
            b"x",
        )]))
        .await
        .unwrap();
        assert_eq!(f.file_name, "c.txt");

        let f = read(&form(&[("name=\"file\"", None, b"x")])).await.unwrap();
        assert_eq!(f.file_name, "");

        let f = read(&form(&[
            (
                "name=\"note\"; filename=\"n.txt\"",
                Some("text/plain"),
                b"v",
            ),
            ("name=\"FILE\"; filename=\"up.bin\"", None, b"x"),
        ]))
        .await
        .unwrap();
        assert_eq!(f.fields, fields(&[("note", "v")]));
        assert_eq!(f.file_name, "up.bin");
        assert_eq!(drain(f.file).await.unwrap(), b"x");
    }

    #[tokio::test]
    async fn fields_after_the_file_are_not_read() {
        let body = form(&[
            ("name=\"key\"", None, b"k"),
            ("name=\"file\"; filename=\"f\"", None, b"DATA"),
            ("name=\"submit\"", None, b"Upload"),
        ]);
        let f = read(&body).await.unwrap();
        assert_eq!(f.fields, fields(&[("key", "k")]));
        assert_eq!(drain(f.file).await.unwrap(), b"DATA");

        let end = format!("DATA\r\n--{B}");
        let cut = body
            .windows(end.len())
            .position(|w| w == end.as_bytes())
            .unwrap()
            + end.len();
        let f = read(&body[..cut]).await.unwrap();
        assert_eq!(f.fields, fields(&[("key", "k")]));
        assert_eq!(drain(f.file).await.unwrap(), b"DATA");
    }

    /// The head (`key` and the file part's headers), `left` lazily made 1 MiB chunks, the tail;
    /// counts the chunks handed out.
    struct Lazy {
        head: Option<Bytes>,
        left: usize,
        tail: Option<Bytes>,
        produced: Arc<AtomicUsize>,
    }

    impl Stream for Lazy {
        type Item = Result<Bytes, BodyError>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let item = if let Some(head) = self.head.take() {
                Some(head)
            } else if self.left > 0 {
                self.left -= 1;
                Some(Bytes::from(vec![b'x'; 1 << 20]))
            } else {
                self.tail.take()
            };
            if item.is_some() {
                self.produced.fetch_add(1, Ordering::Relaxed);
            }
            Poll::Ready(item.map(Ok))
        }
    }

    #[tokio::test]
    async fn file_part_is_streamed() {
        let mut head = Vec::new();
        part_bytes(&mut head, "name=\"key\"", None, b"k");
        head.extend_from_slice(
            format!("--{B}\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\n").as_bytes(),
        );
        let produced = Arc::new(AtomicUsize::new(0));
        let body = Lazy {
            head: Some(head.into()),
            left: 64,
            tail: Some(format!("\r\n--{B}--\r\n").into()),
            produced: produced.clone(),
        };
        let mut f = read_form(body, B.as_bytes()).await.unwrap();
        let after_read = produced.load(Ordering::Relaxed);
        assert!(after_read <= 2, "{after_read}");
        let mut total = 0;
        for _ in 0..3 {
            let chunk = f.file.next().await.unwrap().unwrap();
            assert!(chunk.len() <= MAX_CHUNK);
            total += chunk.len();
        }
        let after_three = produced.load(Ordering::Relaxed);
        assert!(after_three <= after_read + 4, "{after_read} {after_three}");
        while let Some(chunk) = f.file.next().await {
            let chunk = chunk.unwrap();
            assert!(chunk.len() <= MAX_CHUNK);
            total += chunk.len();
        }
        assert_eq!(total, 64 << 20);
    }

    #[tokio::test]
    async fn truncated_file_is_an_error() {
        let mut body = Vec::new();
        part_bytes(&mut body, "name=\"key\"", None, b"k");
        body.extend_from_slice(
            format!("--{B}\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\n").as_bytes(),
        );
        body.extend_from_slice(b"DATA-THAT-NEVER-ENDS");
        let mut f = read(&body).await.unwrap();
        let mut got = Vec::new();
        let mut failed = false;
        while let Some(chunk) = f.file.next().await {
            match chunk {
                Ok(c) => {
                    assert!(!failed);
                    got.extend_from_slice(&c);
                }
                Err(_) => failed = true,
            }
        }
        assert!(failed);
        assert!(b"DATA-THAT-NEVER-ENDS".starts_with(&got));

        let mut items: VecDeque<Result<Bytes, BodyError>> = VecDeque::new();
        items.push_back(Ok(body[..body.len() - 4].to_vec().into()));
        items.push_back(Err(Box::new(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "reset",
        ))));
        let source = Source {
            items,
            pulled: Arc::default(),
        };
        let f = read_form(source, B.as_bytes()).await.unwrap();
        let err = drain(f.file).await.unwrap_err();
        assert_eq!(
            err.downcast_ref::<std::io::Error>()
                .map(std::io::Error::kind),
            Some(std::io::ErrorKind::ConnectionReset)
        );
    }

    async fn read_counted(body: &[u8]) -> (Result<PostForm, FormError>, u64) {
        let source = chunks(body, 7);
        let pulled = source.pulled.clone();
        let r = read_form(source, B.as_bytes()).await;
        (r, pulled.load(Ordering::Relaxed))
    }

    #[tokio::test]
    async fn pre_file_fields_are_capped() {
        let file = ("name=\"file\"", None, &b"x"[..]);
        let value = |n: usize| vec![b'v'; n];

        let ok = value(20_400);
        read(&form(&[("name=\"v\"", None, &ok), file]))
            .await
            .unwrap();
        let exact = value(20_480 - 1);
        read(&form(&[("name=\"v\"", None, &exact), file]))
            .await
            .unwrap();
        let over = value(20_480);
        assert_eq!(
            error(read(&form(&[("name=\"v\"", None, &over), file])).await),
            FormError::PreFileTooLarge
        );

        let big = value(21_000);
        let (r, pulled) = read_counted(&form(&[("name=\"v\"", None, &big), file])).await;
        assert_eq!(error(r), FormError::PreFileTooLarge);
        assert!(
            pulled <= MAX_PRE_FILE_BYTES + PART_HEADER_LIMIT as u64,
            "{pulled}"
        );

        let hundred = value(100);
        let mut many: Vec<(String, Option<&str>, &[u8])> = (0..300)
            .map(|i| (format!("name=\"f{i}\""), None, &hundred[..]))
            .collect();
        many.push(("name=\"file\"".to_owned(), None, b"x"));
        let many: Vec<_> = many.iter().map(|(p, c, d)| (p.as_str(), *c, *d)).collect();
        let (r, pulled) = read_counted(&form(&many)).await;
        assert_eq!(error(r), FormError::PreFileTooLarge);
        assert!(pulled <= MAX_PRE_FILE_CONSUMED, "{pulled}");

        let padded = |n: usize| {
            let mut body = Vec::new();
            for i in 0..n {
                body.extend_from_slice(
                    format!(
                        "--{B}\r\nContent-Disposition: form-data; name=\"p{i}\"\r\nX-Pad: {}\r\n\r\n1\r\n",
                        "p".repeat(7_000)
                    )
                    .as_bytes(),
                );
            }
            part_bytes(&mut body, "name=\"file\"", None, b"x");
            body.extend_from_slice(format!("--{B}--\r\n").as_bytes());
            body
        };
        let f = read(&padded(3)).await.unwrap();
        assert_eq!(f.fields.len(), 3);
        let (r, pulled) = read_counted(&padded(5)).await;
        assert_eq!(error(r), FormError::PreFileFramingTooLarge);
        assert!(pulled <= MAX_PRE_FILE_CONSUMED, "{pulled}");

        let mut preamble = vec![b'#'; 30_000];
        preamble.extend_from_slice(b"\r\n");
        preamble.extend_from_slice(&form(&[file]));
        assert_eq!(
            error(read(&preamble).await),
            FormError::PreFileFramingTooLarge
        );

        let long_header = format!(
            "--{B}\r\nContent-Disposition: form-data; name=\"k\"\r\nX-Pad: {}\r\n\r\nv\r\n--{B}--\r\n",
            "p".repeat(9_000)
        );
        assert_eq!(
            error(read(long_header.as_bytes()).await),
            FormError::Malformed
        );
    }

    #[tokio::test]
    async fn malformed_forms() {
        let file = ("name=\"file\"", None, &b"x"[..]);
        let raw_part = |headers: &[u8], value: &[u8]| {
            let mut body = format!("--{B}\r\n").into_bytes();
            body.extend_from_slice(headers);
            body.extend_from_slice(b"\r\n\r\n");
            body.extend_from_slice(value);
            body.extend_from_slice(b"\r\n");
            part_bytes(&mut body, "name=\"file\"", None, b"x");
            body.extend_from_slice(format!("--{B}--\r\n").as_bytes());
            body
        };
        for body in [
            form(&[("filename=\"x\"", None, b"v"), file]),
            form(&[("name=\"\"", None, b"v"), file]),
            form(&[("name=\"k\"", None, b"\xff"), file]),
            raw_part(b"Content-Disposition: form-data; name=\"\xff\"", b"v"),
            raw_part(b"Content-Type: text/plain", b"v"),
            raw_part(b"Content-Disposition: attachment; name=\"k\"", b"v"),
            raw_part(
                b"Content-Disposition: form-data; name=\"k\"\r\nContent-Disposition: form-data; name=\"j\"",
                b"v",
            ),
            raw_part(
                b"Content-Disposition: form-data; name=\"file\"\r\nContent-Type: a/b\r\nContent-Type: c/d",
                b"v",
            ),
            raw_part(
                b"Content-Disposition: form-data; name=\"file\"; filename=\"\xff\"",
                b"v",
            ),
            format!("--{B}\nContent-Disposition: form-data; name=\"file\"\n\nx\n--{B}--\n")
                .into_bytes(),
            format!("--{B}\r\nContent-Disposition: form-data; name=\"k\"\r\n\r\nv").into_bytes(),
        ] {
            assert_eq!(
                error(read(&body).await),
                FormError::Malformed,
                "{}",
                String::from_utf8_lossy(&body)
            );
        }
        assert_eq!(
            error(read(&form(&[("name=\"key\"", None, b"k")])).await),
            FormError::NoFile
        );
    }

    #[tokio::test]
    async fn bodies_without_parts() {
        for body in [
            Vec::new(),
            b"junk".to_vec(),
            b"no boundary here at all".to_vec(),
            format!("-{B}\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\nx\r\n-{B}--")
                .into_bytes(),
        ] {
            assert_eq!(
                error(read(&body).await),
                FormError::NoParts,
                "{}",
                String::from_utf8_lossy(&body)
            );
        }
        let lf = format!("--{B}\nContent-Disposition: form-data; name=\"file\"\n\nx\n--{B}--\n");
        for n in [1, 3] {
            assert_eq!(
                error(read_form(chunks(lf.as_bytes(), n), B.as_bytes()).await),
                FormError::Malformed
            );
        }
        assert_eq!(
            error(read(format!("--{B}--\r\n").as_bytes()).await),
            FormError::NoFile
        );
    }

    #[tokio::test]
    async fn key_fields_are_counted() {
        let file = ("name=\"file\"", None, &b"x"[..]);
        let f = read(&form(&[file])).await.unwrap();
        assert_eq!(f.key_parts, 0);
        let f = read(&form(&[("name=\"key\"", None, b"a"), file]))
            .await
            .unwrap();
        assert_eq!(f.key_parts, 1);
        let f = read(&form(&[
            ("name=\"key\"", None, b"a"),
            ("name=\"Key\"", None, b"b"),
            file,
        ]))
        .await
        .unwrap();
        assert_eq!(f.key_parts, 2);
        assert_eq!(f.get("key"), Some("a,b"));
    }

    #[tokio::test]
    async fn framing_edges() {
        let mut body = b"preamble text\r\n".to_vec();
        body.extend_from_slice(&form(&[("name=\"file\"; filename=\"e\"", None, b"")]));
        let f = read(&body).await.unwrap();
        assert_eq!(f.file_name, "e");
        assert_eq!(drain(f.file).await.unwrap(), b"");

        let mut body = format!("--{B}\r\n").into_bytes();
        body.extend_from_slice(
            b"Content-Disposition: form-data; name=\"file\"\r\nContent-Type: a/\xff\r\n\r\nx\r\n",
        );
        body.extend_from_slice(format!("--{B}--\r\n").as_bytes());
        let f = read(&body).await.unwrap();
        assert_eq!(drain(f.file).await.unwrap(), b"x");

        let data = format!("a--{B}b\n--{B}c\r\n--{B}");
        let body = form(&[("name=\"file\"", None, data.as_bytes())]);
        let f = read(&body).await.unwrap();
        assert_eq!(
            drain(f.file).await.unwrap(),
            format!("a--{B}b\n--{B}c").as_bytes()
        );

        let binary: Vec<u8> = (0..=255u8).cycle().take(5_000).collect();
        let f = read(&form(&[
            ("name=\"k\"", None, "é\r\nv".as_bytes()),
            ("name=\"file\"", None, &binary),
        ]))
        .await
        .unwrap();
        assert_eq!(f.fields, fields(&[("k", "é\r\nv")]));
        assert_eq!(drain(f.file).await.unwrap(), binary);

        let f = read(&form(&[
            ("NAME=x-amz-meta-t; filename*=UTF-8''n.txt", None, b"1"),
            ("name=\"file\"; filename*=UTF-8''f.txt", None, b"x"),
        ]))
        .await
        .unwrap();
        assert_eq!(f.fields, fields(&[("x-amz-meta-t", "1")]));
        assert_eq!(f.file_name, "");
    }

    /// Never ready and never wakes: counts how often it is polled.
    struct Stalled {
        head: Option<Bytes>,
        polls: Arc<AtomicUsize>,
    }

    impl Stream for Stalled {
        type Item = Result<Bytes, BodyError>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if let Some(head) = self.head.take() {
                return Poll::Ready(Some(Ok(head)));
            }
            self.polls.fetch_add(1, Ordering::Relaxed);
            Poll::Pending
        }
    }

    /// One poll, plus the one `timeout` makes at its deadline.
    #[tokio::test]
    async fn a_stalled_body_is_not_spun_on() {
        let polls = Arc::new(AtomicUsize::new(0));
        let body = Stalled {
            head: Some(
                format!("--{B}\r\nContent-Disposition: form-data; name=\"k\"\r\n\r\nv").into(),
            ),
            polls: polls.clone(),
        };
        let r =
            tokio::time::timeout(Duration::from_millis(50), read_form(body, B.as_bytes())).await;
        assert!(r.is_err());
        assert!(polls.load(Ordering::Relaxed) <= 2);

        let polls = Arc::new(AtomicUsize::new(0));
        let body = Stalled {
            head: Some(
                format!("--{B}\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\nxy").into(),
            ),
            polls: polls.clone(),
        };
        let mut f = read_form(body, B.as_bytes()).await.unwrap();
        let r = tokio::time::timeout(Duration::from_millis(50), async {
            while f.file.next().await.is_some() {}
        })
        .await;
        assert!(r.is_err());
        assert!(polls.load(Ordering::Relaxed) <= 2);
    }

    #[tokio::test]
    async fn mutated_forms_never_panic_nor_invent_file_bytes() {
        let base = form(&[
            ("name=\"key\"", None, b"user/${filename}"),
            ("name=\"x-amz-meta-a\"", None, b"1"),
            (
                "name=\"file\"; filename=\"p.jpg\"",
                Some("image/jpeg"),
                b"0123456789abcdef",
            ),
            ("name=\"submit\"", None, b"Upload"),
        ]);
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move |bound: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            usize::try_from(seed % bound as u64).unwrap()
        };
        for _ in 0..3_000 {
            let mut body = base.clone();
            for _ in 0..1 + next(4) {
                let at = next(body.len() + 1);
                match next(4) {
                    0 if at < body.len() => body[at] = u8::try_from(next(256)).unwrap(),
                    1 if at < body.len() => {
                        body.remove(at);
                    }
                    2 => body.insert(at, *b"\r\n-b0und4ry\"".get(next(12)).unwrap()),
                    _ => body.truncate(at),
                }
            }
            let Ok(f) = read_form(chunks(&body, 1 + next(40)), B.as_bytes()).await else {
                continue;
            };
            match drain_all(f.file).await {
                (got, true) => assert!(is_file_slice(&body, &got), "{body:?} {got:?}"),
                (got, false) => assert!(got.len() <= body.len()),
            }
        }
    }

    /// The bytes delivered, and whether the stream ended cleanly.
    async fn drain_all(mut file: FileStream) -> (Vec<u8>, bool) {
        let mut got = Vec::new();
        while let Some(chunk) = file.next().await {
            match chunk {
                Ok(c) => got.extend_from_slice(&c),
                Err(_) => return (got, false),
            }
        }
        (got, true)
    }

    /// `data` sits in `body` right after the part-header block of some part (the first empty line
    /// after a `--boundary` at the start of a line; httparse also takes a bare LF as a line end
    /// there), contains no delimiter and is followed by one: the exact data of that part up to its
    /// first full delimiter.
    fn is_file_slice(body: &[u8], data: &[u8]) -> bool {
        let delimiter = format!("\r\n--{B}");
        let delimiter = delimiter.as_bytes();
        let has_delimiter = |s: &[u8]| s.windows(delimiter.len()).any(|w| w == delimiter);
        !has_delimiter(data)
            && part_data_starts(body).into_iter().any(|start| {
                body[start..].starts_with(data) && body[start + data.len()..].starts_with(delimiter)
            })
    }

    #[test]
    fn file_slice_oracle_is_anchored_to_part_headers() {
        let body = form(&[
            ("name=\"key\"", None, b"a\n\r\nzz"),
            ("name=\"file\"", None, b"data"),
        ]);
        assert!(is_file_slice(&body, b"data"));
        assert!(is_file_slice(&body, b"a\n\r\nzz"));
        assert!(!is_file_slice(&body, b"zz"));
        assert!(!is_file_slice(&body, b"ata"));
    }

    /// The offsets where a part's data can begin: the end of the first empty line after each
    /// `--boundary` that starts `body` or a line of it.
    fn part_data_starts(body: &[u8]) -> Vec<usize> {
        let dash_boundary = format!("--{B}");
        let dash_boundary = dash_boundary.as_bytes();
        (0..body.len())
            .filter(|&at| {
                body[at..].starts_with(dash_boundary) && (at == 0 || body[at - 1] == b'\n')
            })
            .filter_map(|at| {
                (at + dash_boundary.len()..=body.len())
                    .find(|&end| body[..end].ends_with(b"\n\r\n") || body[..end].ends_with(b"\n\n"))
            })
            .collect()
    }

    #[tokio::test]
    async fn every_truncation_of_a_form_fails_until_the_file_delimiter() {
        let base = form(&[
            ("name=\"key\"", None, b"k"),
            ("name=\"file\"; filename=\"p\"", None, b"0123456789abcdef"),
            ("name=\"submit\"", None, b"Upload"),
        ]);
        let file_end = format!("0123456789abcdef\r\n--{B}");
        let complete = base
            .windows(file_end.len())
            .position(|w| w == file_end.as_bytes())
            .unwrap()
            + file_end.len();
        for cut in 0..=base.len() {
            let clean = match read_form(chunks(&base[..cut], 5), B.as_bytes()).await {
                Ok(f) => match drain_all(f.file).await {
                    (got, true) => {
                        assert_eq!(got, b"0123456789abcdef", "cut {cut}");
                        true
                    }
                    (_, false) => false,
                },
                Err(_) => false,
            };
            assert_eq!(clean, cut >= complete, "cut {cut}");
        }
    }

    #[test]
    fn filename_expansion() {
        let mut f = PostForm {
            fields: fields(&[
                ("key", "user/${filename}"),
                ("x-amz-meta-a", "${filename}/${filename}"),
                ("x-amz-meta-t", "t=${filename}"),
            ]),
            key_parts: 1,
            file_name: "p.jpg".to_owned(),
            file: Box::pin(stream::empty()),
        };
        f.expand_filename();
        // unverified: fields other than `key` keep `${filename}` literally.
        assert_eq!(
            f.fields,
            fields(&[
                ("key", "user/p.jpg"),
                ("x-amz-meta-a", "${filename}/${filename}"),
                ("x-amz-meta-t", "t=${filename}"),
            ])
        );
        let mut f = PostForm {
            fields: fields(&[("key", "${filename}/${filename}")]),
            key_parts: 1,
            file_name: "p.jpg".to_owned(),
            file: Box::pin(stream::empty()),
        };
        f.expand_filename();
        assert_eq!(f.get("key"), Some("p.jpg/p.jpg"));
        let mut f = PostForm {
            fields: fields(&[("key", "a/${filename}")]),
            key_parts: 1,
            file_name: String::new(),
            file: Box::pin(stream::empty()),
        };
        f.expand_filename();
        assert_eq!(f.get("key"), Some("a/"));
    }

    #[test]
    fn form_errors_as_s3() {
        for (e, status, code, message) in [
            (
                FormError::NotMultipart,
                412,
                "RequestIsNotMultiPartContent",
                "A bucket POST request must be of the enclosure-type multipart/form-data.",
            ),
            (
                FormError::Malformed,
                400,
                "MalformedPOSTRequest",
                "The body of your POST request is not well-formed multipart/form-data.",
            ),
            (
                FormError::PreFileTooLarge,
                400,
                "MaxPostPreDataLengthExceeded",
                "Your POST request fields preceeding the upload file was too large.",
            ),
            (
                FormError::PreFileFramingTooLarge,
                400,
                "MalformedPOSTRequest",
                "The body of your POST request is not well-formed multipart/form-data.",
            ),
            (
                FormError::NoFile,
                400,
                "InvalidArgument",
                "POST requires exactly one file upload per request.",
            ),
            (
                FormError::NoParts,
                400,
                "InvalidArgument",
                "Bucket POST must contain a field named 'key'.  If it is specified, please check the order of the fields.",
            ),
        ] {
            let err = e.into_s3();
            assert_eq!(err.status_code().map(|s| s.as_u16()), Some(status));
            assert_eq!(err.code().as_str(), code);
            assert_eq!(err.message(), Some(message));
        }
    }

    #[test]
    fn field_classes() {
        use FieldClass::*;
        for (name, value, class) in [
            ("key", "k", Handled),
            ("policy", "p", Handled),
            ("x-amz-algorithm", "AWS4-HMAC-SHA256", Handled),
            ("x-amz-credential", "c", Handled),
            ("x-amz-date", "d", Handled),
            ("x-amz-signature", "s", Handled),
            ("x-amz-security-token", "t", Handled),
            ("bucket", "b", Handled),
            ("success_action_status", "201", Handled),
            ("success_action_redirect", "http://x", Handled),
            ("redirect", "http://x", Handled),
            ("content-type", "a/b", Handled),
            ("cache-control", "c", Handled),
            ("content-disposition", "c", Handled),
            ("content-encoding", "c", Handled),
            ("content-language", "en", Handled),
            ("expires", "e", Handled),
            ("content-md5", "m", Handled),
            ("x-amz-meta-color", "blue", Handled),
            ("x-amz-storage-class", "STANDARD", Handled),
            ("x-amz-website-redirect-location", "/x", Handled),
            ("x-amz-server-side-encryption", "AES256", Handled),
            ("x-amz-server-side-encryption", "aws:kms", Unsupported),
            ("x-amz-server-side-encryption", "aws:kms:dsse", Unsupported),
            ("acl", "private", Handled),
            ("acl", "bucket-owner-full-control", Handled),
            ("acl", "public-read", Handled),
            ("tagging", "<Tagging/>", Handled),
            ("x-amz-checksum-algorithm", "CRC32", Handled),
            ("x-amz-checksum-algorithm", "crc64nvme", Handled),
            ("x-amz-checksum-algorithm", "SHA512", Unsupported),
            ("x-amz-checksum-algorithm", "MD5", Unsupported),
            ("x-amz-checksum-algorithm", "nonsense", Handled),
            ("x-amz-checksum-crc32", "v", Handled),
            ("x-amz-checksum-crc32c", "v", Handled),
            ("x-amz-checksum-crc64nvme", "v", Handled),
            ("x-amz-checksum-sha1", "v", Handled),
            ("x-amz-checksum-sha256", "v", Handled),
            ("x-amz-checksum-md5", "v", Unsupported),
            ("x-amz-checksum-xxhash64", "v", Unsupported),
            ("x-amz-checksum-type", "FULL_OBJECT", Unsupported),
            (
                "x-amz-server-side-encryption-aws-kms-key-id",
                "k",
                Unsupported,
            ),
            ("x-amz-server-side-encryption-context", "c", Unsupported),
            (
                "x-amz-server-side-encryption-bucket-key-enabled",
                "true",
                Unsupported,
            ),
            (
                "x-amz-server-side-encryption-customer-algorithm",
                "AES256",
                Unsupported,
            ),
            (
                "x-amz-server-side-encryption-customer-key",
                "k",
                Unsupported,
            ),
            (
                "x-amz-server-side-encryption-customer-key-md5",
                "m",
                Unsupported,
            ),
            ("x-amz-grant-read", "id=x", Undocumented),
            ("x-amz-object-lock-mode", "GOVERNANCE", Unsupported),
            ("if-match", "\"e\"", Unsupported),
            ("if-none-match", "*", Unsupported),
            ("awsaccesskeyid", "AKIA", Unsupported),
            ("signature", "s", Unsupported),
            ("x-ignore-note", "n", Ignored),
            ("x-ignore-", "n", Ignored),
            // unverified: a repeated field is classified by its joined value.
            ("x-amz-server-side-encryption", "AES256,AES256", Unsupported),
            ("submit", "Upload", Undocumented),
            ("frobnicate", "1", Undocumented),
            ("x-amz-request-payer", "requester", Undocumented),
        ] {
            assert_eq!(classify_field(name, value), class, "{name}={value}");
        }
    }
}
