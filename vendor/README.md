# Vendored crates

`s3s` 0.17.0 and `s3s-sigv4` 0.17.0, copied from the crates.io packages that `Cargo.lock` pinned
(sha256 `030a43692a1fd97bbd2c594eeaad8f5c1e452a9d29ad6a3eebce1650937c4a77` and
`330996b9a24804b3df4ad37e62e7817968857d99cf6029c21512b6b64b97f645`), and used through
`[patch.crates-io]` in the workspace `Cargo.toml`. They are excluded from the workspace, so
`cargo fmt`, `cargo clippy --workspace` and `cargo test --workspace` do not touch them.

## Why

S3 accepts a SigV4 header-authenticated request that has no `x-amz-date` and lists `date` in
`SignedHeaders`: the `Date` header is the signing time, and its value goes verbatim on the timestamp
line of the string to sign (observed on AWS 2026-12-03: signed that way 200; signed with the ISO 8601
form of the same time 403 `SignatureDoesNotMatch`). s3s 0.17.0 refuses every such request with
`400 InvalidRequest` "missing header: x-amz-date", and the string to sign cannot be changed from
outside s3s.

Upstream issue: <https://github.com/s3s-project/s3s/issues/1037>. The fix is a draft (commit
`77035a1`, branch `fix/sigv4-date-header`, on upstream main `81dccd0`); the pull request is not
published yet. The change here is that commit backported to 0.17.0.

## Diff from the published 0.17.0

- `s3s-sigv4/src/amz_date.rs`: `AmzDate` gains a private `timestamp_line: Option<Box<str>>`,
  `AmzDate::from_timestamp_line(line, jiff::Timestamp)` (the verbatim header value plus its parsed
  time, used for the scope date and `to_time`), and `write_timestamp_line`, which writes that value
  or the ISO 8601 form. Unit tests.
- `s3s-sigv4/src/methods.rs`: `create_string_to_sign`, `create_chunk_string_to_sign` and
  `create_trailer_string_to_sign` write the timestamp line through `write_timestamp_line`, so
  aws-chunked bodies chain from a `Date`-timed seed with the same line. Unit test.
- `s3s/src/dto/timestamp.rs`: `Timestamp::parse_sigv4_date`, the IMF-fixdate grammar of
  `TimestampFormat::HttpDate` with the zone `GMT`, `-0000` or `+0000`, and a new
  `ParseTimestampError::InvalidFormat` for any other zone. 0.17.0 has no `s3s-time` crate: its HTTP
  date grammar is the `time` format description in this file, so the port reuses that description
  without its zone. `TimestampFormat::HttpDate` parsing is unchanged. Unit tests (upstream's
  `s3s-time/tests/strict_grammar.rs` cases).
- `s3s/src/ops/signature.rs`: `extract_sig_v4_header_auth_date` replaces the `x-amz-date`-only lookup
  in `v4_check_header_auth`: `x-amz-date` takes precedence; otherwise a `Date` listed in
  `SignedHeaders` times the request (`400 InvalidRequest` "invalid header: date" when it does not
  parse); otherwise "missing header: x-amz-date" as before. The credential-scope date and clock-skew
  checks use the parsed time.
- `s3s/src/ops/tests/signature_header_auth.rs`: upstream's tests, adapted to 0.17.0 (no
  `path_encoding` field on `SignatureContext`; dates formatted with `time` instead of `jiff`).
- `s3s/src/ops/tests/budget.rs`: the `prepare` future-size cap goes from 1700 to 1800 (1704 with the
  larger `AmzDate`, rounded up as that file's policy says).

Presigned URLs, POST policies and SigV2 are unchanged.

Running the vendored tests: copy `vendor/` elsewhere (the packaged `Cargo.lock` is rewritten) and
run `cargo test --lib --config 'patch.crates-io.s3s-sigv4.path="../s3s-sigv4"'` in `s3s/`, and
`cargo test` in `s3s-sigv4/`. The packaged integration test `s3s/tests/timestamp.rs` needs a data
file that is not in the crate package and does not build.

Drop this directory and the `[patch.crates-io]` entries when upstream ships equivalent behaviour.
