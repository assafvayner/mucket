use std::sync::{Arc, OnceLock};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use http::{HeaderMap, HeaderName, StatusCode};
use mucket_store::ChecksumKind;
use s3s::crypto::{Checksum as _, Crc32, Crc32c, Crc64Nvme, Md5, Sha1, Sha256};
use s3s::dto::{PutObjectInput, UploadPartInput};
use s3s::{S3Error, S3ErrorCode, S3Result, s3_error};

const SDK_CHECKSUM_ALGORITHM: HeaderName = HeaderName::from_static("x-amz-sdk-checksum-algorithm");
const CONTENT_MD5: HeaderName = HeaderName::from_static("content-md5");
const TRAILER: HeaderName = HeaderName::from_static("x-amz-trailer");

/// Algorithms S3 defines that mucket does not implement: (header name, S3 name).
const UNSUPPORTED: [(&str, &str); 5] = [
    ("x-amz-checksum-md5", "MD5"),
    ("x-amz-checksum-sha512", "SHA512"),
    ("x-amz-checksum-xxhash64", "XXHASH64"),
    ("x-amz-checksum-xxhash3", "XXHASH3"),
    ("x-amz-checksum-xxhash128", "XXHASH128"),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Algo {
    Crc32,
    Crc32c,
    Crc64Nvme,
    Sha1,
    Sha256,
}

impl Algo {
    pub(crate) const ALL: [Algo; 5] = [
        Algo::Crc32,
        Algo::Crc32c,
        Algo::Crc64Nvme,
        Algo::Sha1,
        Algo::Sha256,
    ];

    pub fn header_name(self) -> &'static str {
        match self {
            Algo::Crc32 => "x-amz-checksum-crc32",
            Algo::Crc32c => "x-amz-checksum-crc32c",
            Algo::Crc64Nvme => "x-amz-checksum-crc64nvme",
            Algo::Sha1 => "x-amz-checksum-sha1",
            Algo::Sha256 => "x-amz-checksum-sha256",
        }
    }

    pub fn s3_name(self) -> &'static str {
        match self {
            Algo::Crc32 => "CRC32",
            Algo::Crc32c => "CRC32C",
            Algo::Crc64Nvme => "CRC64NVME",
            Algo::Sha1 => "SHA1",
            Algo::Sha256 => "SHA256",
        }
    }

    pub fn from_s3_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|a| a.s3_name() == name)
    }

    fn digest_len(self) -> usize {
        match self {
            Algo::Crc32 | Algo::Crc32c => 4,
            Algo::Crc64Nvme => 8,
            Algo::Sha1 => 20,
            Algo::Sha256 => 32,
        }
    }

    fn from_header_name(name: &str) -> S3Result<Option<Self>> {
        if let Some(algo) = Self::ALL
            .into_iter()
            .find(|a| a.header_name().eq_ignore_ascii_case(name))
        {
            return Ok(Some(algo));
        }
        if let Some((header, _)) = UNSUPPORTED
            .iter()
            .find(|(h, _)| h.eq_ignore_ascii_case(name))
        {
            return Err(s3_error!(NotImplemented, "{header} is not supported"));
        }
        Ok(None)
    }
}

enum Digest {
    Crc32(Crc32),
    Crc32c(Crc32c),
    Crc64Nvme(Crc64Nvme),
    Sha1(Sha1),
    Sha256(Sha256),
}

/// One running digest.
pub struct Hasher(Digest);

impl Hasher {
    pub fn new(algo: Algo) -> Self {
        Self(match algo {
            Algo::Crc32 => Digest::Crc32(Crc32::new()),
            Algo::Crc32c => Digest::Crc32c(Crc32c::new()),
            Algo::Crc64Nvme => Digest::Crc64Nvme(Crc64Nvme::new()),
            Algo::Sha1 => Digest::Sha1(Sha1::new()),
            Algo::Sha256 => Digest::Sha256(Sha256::new()),
        })
    }

    pub fn update(&mut self, chunk: &[u8]) {
        match &mut self.0 {
            Digest::Crc32(d) => d.update(chunk),
            Digest::Crc32c(d) => d.update(chunk),
            Digest::Crc64Nvme(d) => d.update(chunk),
            Digest::Sha1(d) => d.update(chunk),
            Digest::Sha256(d) => d.update(chunk),
        }
    }

    pub fn finish_base64(self) -> String {
        match self.0 {
            Digest::Crc32(d) => BASE64.encode(d.finalize()),
            Digest::Crc32c(d) => BASE64.encode(d.finalize()),
            Digest::Crc64Nvme(d) => BASE64.encode(d.finalize()),
            Digest::Sha1(d) => BASE64.encode(d.finalize()),
            Digest::Sha256(d) => BASE64.encode(d.finalize()),
        }
    }
}

/// Sets the checksum (and, given a kind, its type) on an operation output.
macro_rules! set_output_checksum {
    ($out:expr, $algo:expr, $value:expr) => {{
        let value = Some($value);
        match $algo {
            $crate::checksum::Algo::Crc32 => $out.checksum_crc32 = value,
            $crate::checksum::Algo::Crc32c => $out.checksum_crc32c = value,
            $crate::checksum::Algo::Crc64Nvme => $out.checksum_crc64nvme = value,
            $crate::checksum::Algo::Sha1 => $out.checksum_sha1 = value,
            $crate::checksum::Algo::Sha256 => $out.checksum_sha256 = value,
        }
    }};
    ($out:expr, $algo:expr, $value:expr, $kind:expr) => {{
        $crate::checksum::set_output_checksum!($out, $algo, $value);
        $out.checksum_type = Some(::s3s::dto::ChecksumType::from($kind.as_str().to_owned()));
    }};
}
pub(crate) use set_output_checksum;

/// The full-object checksum of a concatenation, from each part's base64 checksum and length.
/// Only the CRC algorithms combine.
pub fn combine(algo: Algo, parts: &[(&str, u64)]) -> S3Result<String> {
    let crc = match algo {
        Algo::Crc32 => crc_fast::CrcAlgorithm::Crc32IsoHdlc,
        Algo::Crc32c => crc_fast::CrcAlgorithm::Crc32Iscsi,
        Algo::Crc64Nvme => crc_fast::CrcAlgorithm::Crc64Nvme,
        Algo::Sha1 | Algo::Sha256 => {
            return Err(s3s::S3Error::internal_error(std::io::Error::other(
                format!("{} checksums cannot be combined", algo.s3_name()),
            )));
        }
    };
    let width = algo.digest_len();
    let decode = |value: &str| -> S3Result<u64> {
        let bytes = BASE64
            .decode(value)
            .ok()
            .filter(|b| b.len() == width)
            .ok_or_else(|| {
                s3s::S3Error::internal_error(std::io::Error::other(format!(
                    "stored {} value {value:?} is malformed",
                    algo.s3_name()
                )))
            })?;
        Ok(bytes.iter().fold(0u64, |acc, b| acc << 8 | u64::from(*b)))
    };
    let (first, rest) = parts.split_first().ok_or_else(|| {
        s3s::S3Error::internal_error(std::io::Error::other("no checksums to combine"))
    })?;
    let mut acc = decode(first.0)?;
    for (value, len) in rest {
        acc = crc_fast::checksum_combine(crc, acc, decode(value)?, *len);
    }
    Ok(BASE64.encode(&acc.to_be_bytes()[8 - width..]))
}

/// S3's composite checksum of a multipart object: the digest of the concatenated binary part
/// digests, in base64, a dash, and the part count.
pub fn composite(algo: Algo, part_values: &[&str]) -> S3Result<String> {
    if part_values.is_empty() {
        return Err(s3s::S3Error::internal_error(std::io::Error::other(
            "no checksums to combine",
        )));
    }
    let mut hasher = Hasher::new(algo);
    for value in part_values {
        let bytes = BASE64
            .decode(value)
            .ok()
            .filter(|b| b.len() == algo.digest_len())
            .ok_or_else(|| {
                s3s::S3Error::internal_error(std::io::Error::other(format!(
                    "stored {} value {value:?} is malformed",
                    algo.s3_name()
                )))
            })?;
        hasher.update(&bytes);
    }
    Ok(format!("{}-{}", hasher.finish_base64(), part_values.len()))
}

/// The checksum value in canonical base64, or `InvalidRequest` if it cannot be one for `algo`.
pub(crate) fn canonical_value(algo: Algo, value: &str) -> S3Result<String> {
    BASE64
        .decode(value)
        .ok()
        .filter(|d| d.len() == algo.digest_len())
        .map(|d| BASE64.encode(d))
        .ok_or_else(|| {
            s3_error!(
                InvalidRequest,
                "Value for {} header is invalid.",
                algo.header_name()
            )
        })
}

fn sdk_algorithm(headers: &HeaderMap) -> S3Result<Option<Algo>> {
    let mut values = headers.get_all(SDK_CHECKSUM_ALGORITHM).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    let invalid = || {
        s3_error!(
            InvalidRequest,
            "Value for x-amz-sdk-checksum-algorithm header is invalid."
        )
    };
    if values.next().is_some() {
        return Err(invalid());
    }
    let name = value.to_str().map_err(|_| invalid())?;
    parse_algorithm(name, invalid).map(Some)
}

/// An S3 algorithm name: `NotImplemented` for one Mucket lacks, `invalid()` for an unknown one.
fn parse_algorithm(name: &str, invalid: impl FnOnce() -> s3s::S3Error) -> S3Result<Algo> {
    if let Some(algo) = Algo::ALL
        .into_iter()
        .find(|a| a.s3_name().eq_ignore_ascii_case(name))
    {
        return Ok(algo);
    }
    if let Some((_, s3_name)) = UNSUPPORTED
        .iter()
        .find(|(_, n)| n.eq_ignore_ascii_case(name))
    {
        return Err(s3_error!(
            NotImplemented,
            "{s3_name} checksums are not supported"
        ));
    }
    Err(invalid())
}

/// The algorithm named by `x-amz-checksum-algorithm`.
pub(crate) fn requested_algorithm(name: &str) -> S3Result<Algo> {
    parse_algorithm(name, || {
        s3_error!(
            InvalidRequest,
            "Value for x-amz-checksum-algorithm header is invalid."
        )
    })
}

/// The checksum algorithm and type of a new multipart upload, from `x-amz-checksum-algorithm`
/// and `x-amz-checksum-type`. The type defaults to FULL_OBJECT for CRC64NVME, else COMPOSITE.
pub fn multipart_checksum(
    algorithm: Option<&str>,
    kind: Option<&str>,
) -> S3Result<Option<(Algo, ChecksumKind)>> {
    let Some(algorithm) = algorithm else {
        return match kind {
            Some(_) => Err(s3_error!(
                InvalidRequest,
                "The x-amz-checksum-type header can only be used with the x-amz-checksum-algorithm header."
            )),
            None => Ok(None),
        };
    };
    let algo = requested_algorithm(algorithm)?;
    let kind = match kind {
        None if algo == Algo::Crc64Nvme => ChecksumKind::FullObject,
        None => ChecksumKind::Composite,
        Some(kind) => parse_kind(kind)?,
    };
    let supported = match kind {
        ChecksumKind::FullObject => !matches!(algo, Algo::Sha1 | Algo::Sha256),
        ChecksumKind::Composite => algo != Algo::Crc64Nvme,
    };
    if !supported {
        return Err(s3_error!(
            InvalidRequest,
            "The {} checksum type cannot be used with the {} checksum algorithm.",
            kind.as_str(),
            algo.s3_name().to_ascii_lowercase()
        ));
    }
    Ok(Some((algo, kind)))
}

/// A checksum type named by `x-amz-checksum-type`.
pub fn parse_kind(kind: &str) -> S3Result<ChecksumKind> {
    ChecksumKind::parse(&kind.to_ascii_uppercase()).ok_or_else(|| {
        s3_error!(
            InvalidRequest,
            "Value for x-amz-checksum-type header is invalid."
        )
    })
}

/// A request checksum in another algorithm than the upload's (`None`: the upload has none).
pub fn type_mismatch(expected: Option<Algo>, actual: Algo) -> s3s::S3Error {
    let expected = expected.map_or_else(|| "null".to_owned(), |a| a.s3_name().to_ascii_lowercase());
    s3_error!(
        InvalidRequest,
        "Checksum Type mismatch occurred, expected checksum Type: {expected}, actual checksum Type: {}",
        actual.s3_name().to_ascii_lowercase()
    )
}

fn declared_trailer(headers: &HeaderMap) -> S3Result<Option<Algo>> {
    let mut declared = None;
    for value in headers.get_all(TRAILER) {
        let value = value
            .to_str()
            .map_err(|_| s3_error!(InvalidRequest, "Value for x-amz-trailer header is invalid."))?;
        for name in value.split(',').map(str::trim).filter(|n| !n.is_empty()) {
            let algo = Algo::from_header_name(name)?.ok_or_else(|| {
                s3_error!(
                    InvalidRequest,
                    "Unsupported trailer {name} in x-amz-trailer."
                )
            })?;
            if declared.replace(algo).is_some() {
                return Err(multiple_checksums());
            }
        }
    }
    Ok(declared)
}

pub(crate) fn multiple_checksums() -> s3s::S3Error {
    s3_error!(
        InvalidRequest,
        "Expecting a single x-amz-checksum- header. Multiple checksum Types are not allowed."
    )
}

/// The `x-amz-checksum-*` request headers s3s parsed into an operation's input.
pub struct HeaderChecksums<'a> {
    pub crc32: Option<&'a str>,
    pub crc32c: Option<&'a str>,
    pub crc64nvme: Option<&'a str>,
    pub sha1: Option<&'a str>,
    pub sha256: Option<&'a str>,
    /// Presence of md5, sha512, xxhash64, xxhash3, xxhash128, in `UNSUPPORTED` order.
    pub unsupported: [bool; 5],
}

macro_rules! header_checksums {
    ($input:expr) => {{
        let input = $input;
        HeaderChecksums {
            crc32: input.checksum_crc32.as_deref(),
            crc32c: input.checksum_crc32c.as_deref(),
            crc64nvme: input.checksum_crc64nvme.as_deref(),
            sha1: input.checksum_sha1.as_deref(),
            sha256: input.checksum_sha256.as_deref(),
            unsupported: [
                input.checksum_md5.is_some(),
                input.checksum_sha512.is_some(),
                input.checksum_xxhash64.is_some(),
                input.checksum_xxhash3.is_some(),
                input.checksum_xxhash128.is_some(),
            ],
        }
    }};
}

impl<'a> From<&'a PutObjectInput> for HeaderChecksums<'a> {
    fn from(input: &'a PutObjectInput) -> Self {
        header_checksums!(input)
    }
}

impl<'a> From<&'a UploadPartInput> for HeaderChecksums<'a> {
    fn from(input: &'a UploadPartInput) -> Self {
        header_checksums!(input)
    }
}

/// Which algorithm the request asks for and the value its headers claim. A `None` value means the
/// value is declared in `x-amz-trailer` and arrives after the body (see [`claimed`]).
pub fn requested(
    claims: &HeaderChecksums<'_>,
    headers: &HeaderMap,
) -> S3Result<Option<(Algo, Option<String>)>> {
    for (present, (header, _)) in claims.unsupported.into_iter().zip(UNSUPPORTED) {
        if present {
            return Err(s3_error!(NotImplemented, "{header} is not supported"));
        }
    }
    let sdk = sdk_algorithm(headers)?;
    let trailer = declared_trailer(headers)?;

    let mut supplied = [
        (Algo::Crc32, claims.crc32),
        (Algo::Crc32c, claims.crc32c),
        (Algo::Crc64Nvme, claims.crc64nvme),
        (Algo::Sha1, claims.sha1),
        (Algo::Sha256, claims.sha256),
    ]
    .into_iter()
    .filter_map(|(algo, value)| value.map(|v| (algo, v)));
    let header = supplied.next();
    if supplied.next().is_some() || (header.is_some() && trailer.is_some()) {
        return Err(multiple_checksums());
    }

    let claimed = match (header, trailer) {
        (Some((algo, value)), _) => Some((algo, Some(canonical_value(algo, value)?))),
        (None, Some(algo)) => Some((algo, None)),
        (None, None) => None,
    };
    check_sdk_algorithm(sdk, claimed.as_ref().map(|(algo, _)| *algo))?;
    Ok(claimed)
}

/// `x-amz-sdk-checksum-algorithm` must name the algorithm of the checksum header or trailer sent.
fn check_sdk_algorithm(sdk: Option<Algo>, claimed: Option<Algo>) -> S3Result<()> {
    match (sdk, claimed) {
        (Some(_), None) => Err(s3_error!(
            InvalidRequest,
            "x-amz-sdk-checksum-algorithm specified, but no corresponding x-amz-checksum-* or x-amz-trailer headers were found."
        )),
        (Some(sdk), Some(algo)) if sdk != algo => Err(s3_error!(
            InvalidRequest,
            "Value for x-amz-sdk-checksum-algorithm header is invalid."
        )),
        _ => Ok(()),
    }
}

/// S3's answer to a trailer section that does not match `x-amz-trailer`.
fn malformed_trailer(message: String) -> S3Error {
    let mut err =
        S3Error::with_message(S3ErrorCode::Custom("MalformedTrailerError".into()), message);
    err.set_status_code(StatusCode::BAD_REQUEST);
    err
}

/// The value the request claims once the body has been read: from its headers, or from the
/// trailer it declared. A trailer that was not declared, or a declared one that is missing, is
/// `MalformedTrailerError`.
pub fn claimed(
    requested: Option<&(Algo, Option<String>)>,
    trailers: Option<&HeaderMap>,
) -> S3Result<Option<String>> {
    let expected_trailer = match requested {
        Some((algo, None)) => Some(*algo),
        _ => None,
    };
    if let Some(trailers) = trailers
        && let Some(name) = trailers
            .keys()
            .find(|name| expected_trailer.is_none_or(|a| name.as_str() != a.header_name()))
    {
        return Err(malformed_trailer(format!(
            "Trailer {name} was not declared in x-amz-trailer."
        )));
    }
    match requested {
        None => Ok(None),
        Some((_, Some(value))) => Ok(Some(value.clone())),
        Some((algo, None)) => {
            let mut values = trailers
                .into_iter()
                .flat_map(|t| t.get_all(algo.header_name()));
            let value = values.next().ok_or_else(|| {
                malformed_trailer(format!(
                    "The {} trailer declared in x-amz-trailer is missing.",
                    algo.header_name()
                ))
            })?;
            if values.next().is_some() {
                return Err(multiple_checksums());
            }
            let value = value.to_str().map_err(|_| {
                s3_error!(
                    InvalidRequest,
                    "Value for {} trailing header is invalid.",
                    algo.header_name()
                )
            })?;
            canonical_value(*algo, value).map(Some)
        }
    }
}

/// Fails with `BadDigest` when `claimed` is not the `computed` digest.
pub fn verify(algo: Algo, claimed: Option<&str>, computed: &str) -> S3Result<()> {
    match claimed {
        Some(claimed) if claimed != computed => Err(s3_error!(
            BadDigest,
            "The {} you specified did not match the calculated checksum.",
            algo.s3_name()
        )),
        _ => Ok(()),
    }
}

/// Digests of a request body that s3s consumes before a handler can see its bytes.
#[derive(Clone, Debug)]
pub struct BodyDigest {
    pub md5: [u8; 16],
    /// Checksum, in base64, of the algorithm the request headers name.
    pub checksum: Option<(Algo, String)>,
}

fn named_algorithms(headers: &HeaderMap) -> impl Iterator<Item = Algo> + '_ {
    Algo::ALL
        .into_iter()
        .filter(|a| headers.contains_key(a.header_name()))
}

/// Hashes a request body as it streams past: MD5 plus the checksum algorithm the headers name.
pub struct BodyHasher {
    md5: Md5,
    checksum: Option<(Algo, Hasher)>,
}

impl BodyHasher {
    pub fn new(headers: &HeaderMap) -> Self {
        Self {
            md5: Md5::new(),
            checksum: named_algorithms(headers)
                .next()
                .map(|algo| (algo, Hasher::new(algo))),
        }
    }

    pub fn update(&mut self, chunk: &[u8]) {
        self.md5.update(chunk);
        if let Some((_, hasher)) = &mut self.checksum {
            hasher.update(chunk);
        }
    }

    pub fn finish(self) -> BodyDigest {
        BodyDigest {
            md5: self.md5.finalize(),
            checksum: self.checksum.map(|(algo, h)| (algo, h.finish_base64())),
        }
    }
}

pub fn digest_body(headers: &HeaderMap, body: &[u8]) -> BodyDigest {
    let mut hasher = BodyHasher::new(headers);
    hasher.update(body);
    hasher.finish()
}

/// Request extension the server fills with the digest once s3s has read the whole body.
#[derive(Clone, Debug, Default)]
pub struct BodyDigestSlot(Arc<OnceLock<BodyDigest>>);

impl BodyDigestSlot {
    pub fn set(&self, digest: BodyDigest) {
        let _ = self.0.set(digest);
    }

    pub fn get(&self) -> Option<&BodyDigest> {
        self.0.get()
    }
}

pub(crate) fn body_digest(extensions: &http::Extensions) -> Option<&BodyDigest> {
    extensions.get::<BodyDigestSlot>()?.get()
}

/// The refusal of a request that must carry `Content-MD5` or a checksum and carries neither
/// (observed on DeleteObjects).
pub(crate) fn missing_integrity_header() -> S3Error {
    s3_error!(
        InvalidRequest,
        "Missing required header for this request: Content-MD5 OR x-amz-checksum-*"
    )
}

/// Whether `headers` name any integrity check of the body: `Content-MD5`, a checksum value, an
/// SDK checksum algorithm or a trailer.
pub(crate) fn names_integrity_check(headers: &HeaderMap) -> bool {
    headers.contains_key(CONTENT_MD5)
        || headers.contains_key(SDK_CHECKSUM_ALGORITHM)
        || headers.contains_key(TRAILER)
        || headers.keys().any(|name| {
            name.as_str().starts_with("x-amz-checksum-")
                && !matches!(
                    name.as_str(),
                    "x-amz-checksum-type" | "x-amz-checksum-algorithm" | "x-amz-checksum-mode"
                )
        })
}

/// Checks `Content-MD5` and `x-amz-checksum-*` of an XML-bodied request against the body digest
/// computed by the server, and that `x-amz-sdk-checksum-algorithm` names the checksum header sent.
/// With `required`, `Content-MD5` or a checksum header must be present. A trailing checksum
/// (`x-amz-trailer`) is not implemented for XML bodies.
pub(crate) fn verify_body_digest(
    headers: &HeaderMap,
    digest: Option<&BodyDigest>,
    required: bool,
) -> S3Result<()> {
    if let Some((header, _)) = UNSUPPORTED.iter().find(|(h, _)| headers.contains_key(*h)) {
        return Err(s3_error!(NotImplemented, "{header} is not supported"));
    }
    if headers.contains_key(TRAILER) {
        return Err(s3_error!(
            NotImplemented,
            "x-amz-trailer is not supported on this operation"
        ));
    }
    let sdk = sdk_algorithm(headers)?;
    let content_md5 = headers.get(CONTENT_MD5);
    let mut algos = named_algorithms(headers);
    let algo = algos.next();
    if algos.next().is_some() {
        return Err(multiple_checksums());
    }
    check_sdk_algorithm(sdk, algo)?;
    if content_md5.is_none() && algo.is_none() {
        return if required {
            Err(missing_integrity_header())
        } else {
            Ok(())
        };
    }
    let digest = digest.ok_or_else(|| {
        s3s::S3Error::internal_error(std::io::Error::other("request body digest missing"))
    })?;
    if let Some(value) = content_md5 {
        let expected = value
            .to_str()
            .ok()
            .and_then(|v| BASE64.decode(v).ok())
            .and_then(|d| <[u8; 16]>::try_from(d).ok())
            .ok_or_else(|| s3_error!(InvalidDigest))?;
        if expected != digest.md5 {
            return Err(s3_error!(BadDigest));
        }
    }
    if let Some(algo) = algo {
        let claimed = headers
            .get(algo.header_name())
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                s3_error!(
                    InvalidRequest,
                    "Value for {} header is invalid.",
                    algo.header_name()
                )
            })
            .and_then(|v| canonical_value(algo, v))?;
        let computed = digest
            .checksum
            .as_ref()
            .filter(|(a, _)| *a == algo)
            .map(|(_, v)| v.as_str());
        verify(algo, Some(&claimed), computed.unwrap_or_default())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;

    use super::*;

    const HELLO: &[u8] = b"hello world";

    fn digest(algo: Algo, chunks: &[&[u8]]) -> String {
        let mut hasher = Hasher::new(algo);
        for chunk in chunks {
            hasher.update(chunk);
        }
        hasher.finish_base64()
    }

    #[test]
    fn known_values() {
        for (algo, expected) in [
            (Algo::Crc32, "DUoRhQ=="),
            (Algo::Crc32c, "yZRlqg=="),
            (Algo::Crc64Nvme, "jSnVw/bqjr4="),
            (Algo::Sha1, "Kq5sNclPz7QV2+lfQIuc6R7oRu0="),
            (Algo::Sha256, "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek="),
        ] {
            assert_eq!(digest(algo, &[HELLO]), expected, "{algo:?}");
            assert_eq!(
                digest(algo, &[b"hello", b" ", b"world"]),
                expected,
                "{algo:?}"
            );
        }
    }

    #[test]
    fn combine_matches_whole_digest() {
        let parts: [&[u8]; 4] = [b"hello", b"", b" ", b"world"];
        for algo in [Algo::Crc32, Algo::Crc32c, Algo::Crc64Nvme] {
            let digests: Vec<String> = parts.iter().map(|p| digest(algo, &[p])).collect();
            let listed: Vec<(&str, u64)> = digests
                .iter()
                .zip(parts)
                .map(|(d, p)| (d.as_str(), p.len() as u64))
                .collect();
            assert_eq!(
                combine(algo, &listed).unwrap(),
                digest(algo, &[HELLO]),
                "{algo:?}"
            );
            assert_eq!(
                combine(algo, &listed[..1]).unwrap(),
                digest(algo, &[b"hello"])
            );
        }
        assert!(combine(Algo::Sha256, &[("x", 1)]).is_err());
        assert!(combine(Algo::Crc32, &[]).is_err());
    }

    #[test]
    fn combine_matches_whole() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let whole: Vec<u8> = (0..1000).map(|_| next() as u8).collect();
        let mut cuts: Vec<usize> = (0..10).map(|_| (next() % 1001) as usize).collect();
        cuts.extend([0, 1000]);
        cuts.sort_unstable();
        let pieces: Vec<&[u8]> = cuts.windows(2).map(|w| &whole[w[0]..w[1]]).collect();
        assert_eq!(pieces.len(), 11);
        for algo in [Algo::Crc32, Algo::Crc32c, Algo::Crc64Nvme] {
            let digests: Vec<String> = pieces.iter().map(|p| digest(algo, &[p])).collect();
            let listed: Vec<(&str, u64)> = digests
                .iter()
                .zip(&pieces)
                .map(|(d, p)| (d.as_str(), p.len() as u64))
                .collect();
            assert_eq!(
                combine(algo, &listed).unwrap(),
                digest(algo, &[&whole]),
                "{algo:?}"
            );
        }
    }

    #[test]
    fn composite_known_value() {
        let hello = digest(Algo::Crc32, &[b"hello"]);
        let world = digest(Algo::Crc32, &[b" world"]);
        let mut concat = BASE64.decode(&hello).unwrap();
        concat.extend(BASE64.decode(&world).unwrap());
        let expected = format!("{}-2", digest(Algo::Crc32, &[&concat]));
        assert_eq!(expected, "otMqCw==-2");
        assert_eq!(composite(Algo::Crc32, &[&hello, &world]).unwrap(), expected);
        assert!(composite(Algo::Crc32, &[]).is_err());
        assert!(composite(Algo::Crc32, &["AAAA"]).is_err());
    }

    #[test]
    fn multipart_checksum_matrix() {
        use ChecksumKind::{Composite, FullObject};
        for (algo, default, full_object, composite) in [
            (Algo::Crc32, Composite, true, true),
            (Algo::Crc32c, Composite, true, true),
            (Algo::Crc64Nvme, FullObject, true, false),
            (Algo::Sha1, Composite, false, true),
            (Algo::Sha256, Composite, false, true),
        ] {
            let name = algo.s3_name();
            assert_eq!(
                multipart_checksum(Some(name), None).unwrap(),
                Some((algo, default)),
                "{name}"
            );
            for (kind, allowed) in [(FullObject, full_object), (Composite, composite)] {
                let result = multipart_checksum(Some(name), Some(kind.as_str()));
                if allowed {
                    assert_eq!(result.unwrap(), Some((algo, kind)), "{name} {kind:?}");
                } else {
                    assert_eq!(code(result), "InvalidRequest", "{name} {kind:?}");
                }
            }
        }
        assert_eq!(multipart_checksum(None, None).unwrap(), None);
        for kind in ["FULL_OBJECT", "COMPOSITE"] {
            assert_eq!(code(multipart_checksum(None, Some(kind))), "InvalidRequest");
        }
        assert_eq!(
            code(multipart_checksum(Some("CRC32"), Some("PARTIAL"))),
            "InvalidRequest"
        );
        assert_eq!(
            code(multipart_checksum(Some("CRC16"), None)),
            "InvalidRequest"
        );
        for name in ["MD5", "SHA512", "XXHASH64", "XXHASH3", "XXHASH128"] {
            assert_eq!(code(multipart_checksum(Some(name), None)), "NotImplemented");
        }
    }

    #[test]
    fn type_mismatch_names_both_algorithms() {
        let err = type_mismatch(Some(Algo::Sha256), Algo::Crc32);
        assert_eq!(err.code().as_str(), "InvalidRequest");
        assert_eq!(
            err.message(),
            Some(
                "Checksum Type mismatch occurred, expected checksum Type: sha256, actual checksum Type: crc32"
            )
        );
        assert_eq!(
            type_mismatch(None, Algo::Crc32c).message(),
            Some(
                "Checksum Type mismatch occurred, expected checksum Type: null, actual checksum Type: crc32c"
            )
        );
    }

    #[test]
    fn names() {
        for algo in Algo::ALL {
            assert_eq!(Algo::from_s3_name(algo.s3_name()), Some(algo));
            assert_eq!(
                algo.header_name(),
                format!("x-amz-checksum-{}", algo.s3_name().to_ascii_lowercase())
            );
        }
        assert_eq!(Algo::from_s3_name("MD5"), None);
    }

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(*name, HeaderValue::from_static(value));
        }
        map
    }

    fn code(result: S3Result<impl std::fmt::Debug>) -> String {
        result.unwrap_err().code().as_str().to_owned()
    }

    #[test]
    fn requested_from_header() {
        let input = PutObjectInput {
            checksum_crc32: Some("DUoRhQ==".to_owned()),
            ..Default::default()
        };
        let sdk = headers(&[("x-amz-sdk-checksum-algorithm", "CRC32")]);
        let expected = Some((Algo::Crc32, Some("DUoRhQ==".to_owned())));
        assert_eq!(
            requested(&HeaderChecksums::from(&input), &HeaderMap::new()).unwrap(),
            expected
        );
        assert_eq!(
            requested(&HeaderChecksums::from(&input), &sdk).unwrap(),
            expected
        );
        let other = headers(&[("x-amz-sdk-checksum-algorithm", "SHA256")]);
        assert_eq!(
            code(requested(&HeaderChecksums::from(&input), &other)),
            "InvalidRequest"
        );
    }

    #[test]
    fn requested_from_upload_part_headers() {
        let input = UploadPartInput {
            checksum_sha1: Some("Kq5sNclPz7QV2+lfQIuc6R7oRu0=".to_owned()),
            ..Default::default()
        };
        assert_eq!(
            requested(&HeaderChecksums::from(&input), &HeaderMap::new()).unwrap(),
            Some((Algo::Sha1, Some("Kq5sNclPz7QV2+lfQIuc6R7oRu0=".to_owned())))
        );
        let unsupported = UploadPartInput {
            checksum_xxhash3: Some("x".to_owned()),
            ..Default::default()
        };
        assert_eq!(
            code(requested(
                &HeaderChecksums::from(&unsupported),
                &HeaderMap::new()
            )),
            "NotImplemented"
        );
    }

    #[test]
    fn requested_from_trailer() {
        let input = PutObjectInput::default();
        let trailer = headers(&[
            ("x-amz-sdk-checksum-algorithm", "CRC32C"),
            ("x-amz-trailer", "x-amz-checksum-crc32c"),
        ]);
        assert_eq!(
            requested(&HeaderChecksums::from(&input), &trailer).unwrap(),
            Some((Algo::Crc32c, None))
        );
        let meta = headers(&[("x-amz-trailer", "x-amz-meta-foo")]);
        assert_eq!(
            code(requested(&HeaderChecksums::from(&input), &meta)),
            "InvalidRequest"
        );
        let two = headers(&[("x-amz-trailer", "x-amz-checksum-crc32, x-amz-checksum-sha1")]);
        assert_eq!(
            code(requested(&HeaderChecksums::from(&input), &two)),
            "InvalidRequest"
        );
    }

    #[test]
    fn requested_nothing() {
        let input = PutObjectInput::default();
        assert_eq!(
            requested(&HeaderChecksums::from(&input), &HeaderMap::new()).unwrap(),
            None
        );
        let sdk = headers(&[("x-amz-sdk-checksum-algorithm", "CRC32")]);
        assert_eq!(
            code(requested(&HeaderChecksums::from(&input), &sdk)),
            "InvalidRequest"
        );
    }

    #[test]
    fn requested_rejects_bad_combinations() {
        let two = PutObjectInput {
            checksum_crc32: Some("DUoRhQ==".to_owned()),
            checksum_sha1: Some("Kq5sNclPz7QV2+lfQIuc6R7oRu0=".to_owned()),
            ..Default::default()
        };
        assert_eq!(
            code(requested(&HeaderChecksums::from(&two), &HeaderMap::new())),
            "InvalidRequest"
        );
        let header_and_trailer = PutObjectInput {
            checksum_crc32: Some("DUoRhQ==".to_owned()),
            ..Default::default()
        };
        let trailer = headers(&[("x-amz-trailer", "x-amz-checksum-crc32")]);
        assert_eq!(
            code(requested(
                &HeaderChecksums::from(&header_and_trailer),
                &trailer
            )),
            "InvalidRequest"
        );
    }

    #[test]
    fn requested_rejects_malformed_values() {
        for value in ["not-base64!", "AAAA", "AAAAAAAAAAA="] {
            let input = PutObjectInput {
                checksum_crc32: Some(value.to_owned()),
                ..Default::default()
            };
            assert_eq!(
                code(requested(&HeaderChecksums::from(&input), &HeaderMap::new())),
                "InvalidRequest",
                "{value}"
            );
        }
    }

    #[test]
    fn unsupported_algorithms_are_not_implemented() {
        let input = PutObjectInput {
            checksum_sha512: Some("x".to_owned()),
            ..Default::default()
        };
        assert_eq!(
            code(requested(&HeaderChecksums::from(&input), &HeaderMap::new())),
            "NotImplemented"
        );
        let empty = PutObjectInput::default();
        for pairs in [
            [("x-amz-sdk-checksum-algorithm", "XXHASH64")],
            [("x-amz-trailer", "x-amz-checksum-md5")],
        ] {
            assert_eq!(
                code(requested(&HeaderChecksums::from(&empty), &headers(&pairs))),
                "NotImplemented"
            );
        }
        let unknown = headers(&[("x-amz-sdk-checksum-algorithm", "CRC16")]);
        assert_eq!(
            code(requested(&HeaderChecksums::from(&empty), &unknown)),
            "InvalidRequest"
        );
    }

    #[test]
    fn claimed_from_trailer() {
        let requested = (Algo::Crc32, None);
        let good = headers(&[("x-amz-checksum-crc32", "DUoRhQ==")]);
        assert_eq!(
            claimed(Some(&requested), Some(&good)).unwrap().as_deref(),
            Some("DUoRhQ==")
        );
        assert_eq!(
            code(claimed(Some(&requested), None)),
            "MalformedTrailerError"
        );
        assert_eq!(
            code(claimed(Some(&requested), Some(&HeaderMap::new()))),
            "MalformedTrailerError"
        );
        let extra = headers(&[
            ("x-amz-checksum-crc32", "DUoRhQ=="),
            ("x-amz-checksum-sha1", "Kq5sNclPz7QV2+lfQIuc6R7oRu0="),
        ]);
        assert_eq!(
            code(claimed(Some(&requested), Some(&extra))),
            "MalformedTrailerError"
        );
        let malformed = headers(&[("x-amz-checksum-crc32", "AAAA")]);
        assert_eq!(
            code(claimed(Some(&requested), Some(&malformed))),
            "InvalidRequest"
        );
    }

    #[test]
    fn undeclared_trailers_are_rejected() {
        let trailer = headers(&[("x-amz-checksum-crc32", "DUoRhQ==")]);
        assert_eq!(code(claimed(None, Some(&trailer))), "MalformedTrailerError");
        let from_header = (Algo::Crc32, Some("DUoRhQ==".to_owned()));
        assert_eq!(
            code(claimed(Some(&from_header), Some(&trailer))),
            "MalformedTrailerError"
        );
        assert_eq!(
            claimed(Some(&from_header), None).unwrap().as_deref(),
            Some("DUoRhQ==")
        );
        assert_eq!(claimed(None, None).unwrap(), None);
    }

    #[test]
    fn verify_compares() {
        assert!(verify(Algo::Crc32, Some("DUoRhQ=="), "DUoRhQ==").is_ok());
        assert!(verify(Algo::Crc32, None, "DUoRhQ==").is_ok());
        assert_eq!(
            code(verify(Algo::Crc32, Some("AAAAAA=="), "DUoRhQ==")),
            "BadDigest"
        );
    }

    #[test]
    fn body_digest_gate() {
        let body = b"<Tagging/>";
        let md5 = BASE64.encode(Md5::checksum(body));
        let plain = HeaderMap::new();
        let d = digest_body(&plain, body);
        assert!(d.checksum.is_none());
        assert!(verify_body_digest(&plain, Some(&d), false).is_ok());
        assert_eq!(
            code(verify_body_digest(&plain, Some(&d), true)),
            "InvalidRequest"
        );

        let ok = headers(&[]);
        let mut with_md5 = ok.clone();
        with_md5.insert("content-md5", HeaderValue::from_str(&md5).unwrap());
        assert!(verify_body_digest(&with_md5, Some(&d), true).is_ok());

        let mut wrong = ok.clone();
        wrong.insert(
            "content-md5",
            HeaderValue::from_str(&BASE64.encode([0u8; 16])).unwrap(),
        );
        assert_eq!(
            code(verify_body_digest(&wrong, Some(&d), true)),
            "BadDigest"
        );
        let mut malformed = ok.clone();
        malformed.insert("content-md5", HeaderValue::from_static("not base64!"));
        assert_eq!(
            code(verify_body_digest(&malformed, Some(&d), true)),
            "InvalidDigest"
        );

        let mut crc = HeaderMap::new();
        let mut hasher = Hasher::new(Algo::Crc32);
        hasher.update(body);
        crc.insert(
            "x-amz-checksum-crc32",
            HeaderValue::from_str(&hasher.finish_base64()).unwrap(),
        );
        let d = digest_body(&crc, body);
        assert!(verify_body_digest(&crc, Some(&d), true).is_ok());
        let d = digest_body(&crc, b"other");
        assert_eq!(code(verify_body_digest(&crc, Some(&d), true)), "BadDigest");
    }

    #[test]
    fn body_digest_gate_checks_sdk_algorithm_and_trailer() {
        let body = b"<Tagging/>";
        let mut hasher = Hasher::new(Algo::Crc32);
        hasher.update(body);
        let crc = HeaderValue::from_str(&hasher.finish_base64()).unwrap();
        let md5 = HeaderValue::from_str(&BASE64.encode(Md5::checksum(body))).unwrap();
        let check = |mut map: HeaderMap, crc_value: bool, md5_value: bool| {
            if crc_value {
                map.insert("x-amz-checksum-crc32", crc.clone());
            }
            if md5_value {
                map.insert("content-md5", md5.clone());
            }
            let d = digest_body(&map, body);
            verify_body_digest(&map, Some(&d), false)
        };
        let sdk = |value: &'static str| headers(&[("x-amz-sdk-checksum-algorithm", value)]);
        assert!(check(sdk("CRC32"), true, false).is_ok());
        assert!(check(sdk("crc32"), true, true).is_ok());
        assert_eq!(code(check(sdk("CRC32"), false, false)), "InvalidRequest");
        assert_eq!(code(check(sdk("CRC32"), false, true)), "InvalidRequest");
        assert_eq!(code(check(sdk("SHA256"), true, false)), "InvalidRequest");
        assert_eq!(code(check(sdk("BOGUS"), true, false)), "InvalidRequest");
        assert_eq!(code(check(sdk("XXHASH3"), false, false)), "NotImplemented");
        let trailer = headers(&[("x-amz-trailer", "x-amz-checksum-crc32")]);
        assert_eq!(code(check(trailer.clone(), false, true)), "NotImplemented");
        assert_eq!(code(check(trailer, true, false)), "NotImplemented");
    }
}
