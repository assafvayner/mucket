# Vendored crates

`s3s` 0.17.0 and `s3s-sigv4` 0.17.0, copied from the crates.io packages that `Cargo.lock` pinned
(sha256 `030a43692a1fd97bbd2c594eeaad8f5c1e452a9d29ad6a3eebce1650937c4a77` and
`330996b9a24804b3df4ad37e62e7817968857d99cf6029c21512b6b64b97f645`), and used through
`[patch.crates-io]` in the workspace `Cargo.toml`. They are excluded from the workspace, so
`cargo fmt`, `cargo clippy --workspace` and `cargo test --workspace` do not touch them.

## Why

S3 accepts a SigV4 header-authenticated request without `x-amz-date`: the `Date` header is then the
signing time, whether or not it is in `SignedHeaders`, and its value goes verbatim on the timestamp
line of the string to sign (observed on AWS 2026-12-03; the ISO 8601 form of the same time gets 403
`SignatureDoesNotMatch`). s3s 0.17.0 refuses every such request with `400 InvalidRequest` "missing
header: x-amz-date", and the string to sign cannot be changed from outside s3s.

Upstream issue: <https://github.com/s3s-project/s3s/issues/1037>. The fix is commit `de5c451` (branch
`fix/sigv4-date-header`, on upstream main `81dccd0`), under review at
<https://github.com/assafvayner/s3s/pull/1>; not yet upstream. The change here is that commit
backported to 0.17.0.

## Diff from the published 0.17.0

- `s3s-sigv4/src/amz_date.rs`: `AmzDate::from_timestamp_line(line, jiff::Timestamp)` (verbatim `Date`
  value plus its parsed time; rejects empty lines and control characters other than HTAB) and
  `write_timestamp_line` (that value, or the ISO 8601 form).
- `s3s-sigv4/src/methods.rs`: the seed, chunk and trailer strings to sign write the timestamp line
  through `write_timestamp_line`.
- `s3s/src/dto/timestamp.rs`: `Timestamp::parse_sigv4_date(s, now)`, S3's lenient `Date` reader
  (RFC 1123 / RFC 2822 with any zone name or offset, case-insensitive names, 1-2 digit day, 4-digit
  year; RFC 850 with a `now`-relative 2-digit year; asctime), on jiff's `fmt::rfc2822` as upstream.
  0.17.0 has no `s3s-time` crate, so it lives here; `TimestampFormat::HttpDate` is unchanged. New
  `ParseTimestampError::{InvalidFormat, OutOfRange}`.
- `s3s/src/ops/signature.rs`: `extract_sig_v4_header_auth_date` replaces the `x-amz-date`-only lookup
  of header auth: any `x-amz-date` (first value) times the request, else the first `Date` value;
  no usable time is 403 `AccessDenied` "AWS authentication requires a valid Date or x-amz-date
  header". Scope-date and clock-skew checks use the parsed instant and one `now`.
- Tests: upstream's, adapted to 0.17.0 (no `path_encoding`; parser tests in `timestamp.rs`).
  `ops/tests/budget.rs`: `prepare` cap 1700 -> 1800 (measures 1704).

Presigned URLs, POST policies and SigV2 are unchanged.

## Mucket-only changes (not upstream)

- `Range` on GetObject and HeadObject: S3 ignores a `Range` it cannot use (unparseable, or several
  ranges) and serves the whole object (observed on AWS, `unusable_ranges_are_ignored`); 0.17.0
  refuses it with `400 InvalidArgument`. The header is signed, so Mucket cannot drop it before s3s.
  `http::parse_opt_header_or_ignore` (`s3s/src/http/de.rs`) reads it as absent; the generated
  `get_object.rs` and `head_object.rs` call it for `RANGE`. A repeated `Range` is still refused.
  unverified: a syntactically valid range `Range::parse` rejects (a bound above `i64::MAX`, such
  as `bytes=9223372036854775808-`, which S3 would answer `416`) now also gets the whole object,
  and `partNumber` with an unparseable `Range` serves the part instead of `400`.
- Conditional headers on GetObject and HeadObject: S3 ignores an `If-Modified-Since` or
  `If-Unmodified-Since` that is not an HTTP date (`garbage`, ISO 8601) and reads unquoted ETags,
  also in a list (`<etag>, abc`), as quoted ones (observed in run 11,
  `invalid_conditional_dates_are_ignored`, `unquoted_etags_are_read_as_quoted`); 0.17.0 refuses
  them with `400 InvalidArgument`. The generated `get_object.rs` and `head_object.rs` read the two
  dates through `http::parse_opt_header_timestamp_or_ignore` (`s3s/src/http/de.rs`) and `If-Match`
  / `If-None-Match` through `parse_opt_header_or_ignore`; Mucket evaluates the raw `If-Match` and
  `If-None-Match` lists itself. A repeated header is still refused.
- `multipart/form-data` POST to an object URL, or to a bucket URL whose query names an operation:
  S3 performs the operation its query names (a CreateMultipartUpload of an object of that content
  type is 200, `form_data_post_to_object_url`; a signed POST to `?delete` is DeleteObjects,
  `form_data_post_to_bucket_query_is_delete_objects`); 0.17.0 form-parses every such POST and
  answers an object URL `405`. `is_multipart_post` (`s3s/src/ops/mod.rs`) now takes only the
  service root and bucket URLs that `resolve_route` resolves to no operation, `verify_signature`
  passes the content type to the signature check only for those, and an object-URL form whose
  query names no operation is still `405 MethodNotAllowed`. Mucket's server makes the same
  decision before s3s (`names_operation`, `crates/mucket/src/server.rs`) from a fixed list of
  queries (`uploads`, `uploadId`, `restore`, `select` on an object; `delete`,
  `metadataConfiguration`, `metadataTable` on a bucket), the ones `resolve_route` resolves a
  bucket or object POST through; a new POST operation in s3s needs adding there.
- Anonymous `STREAMING-UNSIGNED-PAYLOAD-TRAILER` bodies (what `aws --no-sign-request s3 cp`
  sends): S3 stores the decoded payload (`anonymous_streaming_upload`); 0.17.0 decodes aws-chunked
  only after verifying a signature, so an anonymous body kept its framing. `SignatureContext::check`
  (`s3s/src/ops/signature.rs`) now decodes it when no signature was found, through
  `decode_aws_chunked`, the signed path's decoding moved into a method, with a fixed signing
  context (empty secret, epoch date, empty region, zero seed): chunk or trailer signatures in such
  a body are checked against a fixed public key, so they authenticate nothing, and one that does
  not match it fails the body. Trailing checksums reach the handler as for a signed request. The
  decoding runs in the signature step, before Mucket authorizes the request: an anonymous request
  of this form without `x-amz-trailer` is `400 InvalidRequest` and one without
  `x-amz-decoded-content-length` is `411 MissingContentLength`, ahead of any `403`.

The same header-auth path serves Mucket's IAM and STS query endpoints, which AWS does not time by an
HTTP `Date` (observed in run 11: 400 `IncompleteSignature` "Date must be in ISO-8601 'basic
format'…", and for neither header "Authorization header requires existence of either a
'X-Amz-Date' or a 'Date' header…"). Mucket gives those answers before s3s
(`check_query_signing_date`, `crates/mucket/src/server.rs`).

Running the vendored tests (CI job `vendored-s3s` does this): copy `vendor/` elsewhere (the
packaged `Cargo.lock` is rewritten; copy the workspace `Cargo.lock` over each crate's, as the CI job does) and run
`cargo test --lib --config 'patch.crates-io.s3s-sigv4.path="../s3s-sigv4"'` in `s3s/`, and
`cargo test` in `s3s-sigv4/`, with the toolchain of `rust-toolchain.toml`. The packaged integration test `s3s/tests/timestamp.rs` needs a data
file that is not in the crate package and does not build.

`parse_sigv4_date` uses jiff 0.2's `fmt::rfc2822` (upstream uses jiff 1.x): bumping jiff can change
the accepted `Date` forms, so rerun the vendored tests (recipe above) when it moves.

Drop this directory and the `[patch.crates-io]` entries when upstream ships equivalent behaviour.
