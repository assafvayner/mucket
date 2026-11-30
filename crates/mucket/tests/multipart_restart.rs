mod common;

use std::fs::{self, File};
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use aws_sdk_s3::Client;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{ChecksumAlgorithm, CompletedMultipartUpload, CompletedPart};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use common::Mucket;
use md5::{Digest as _, Md5};
use nix::sys::signal::Signal;
use tokio::io::AsyncWriteExt as _;

const ACCESS_KEY: &str = "multipartkey";
const SECRET_KEY: &str = "multipartsecret";
const MIB: usize = 1 << 20;
const BUCKET: &str = "mpu";
const KEY: &str = "big";

struct Settings {
    data_dir: PathBuf,
    region: &'static str,
    access_key: &'static str,
    secret_key: &'static str,
    fsync: bool,
}

impl Settings {
    fn new(data_dir: PathBuf) -> Settings {
        Settings {
            data_dir,
            region: "us-east-1",
            access_key: ACCESS_KEY,
            secret_key: SECRET_KEY,
            fsync: true,
        }
    }

    fn vars(&self) -> Vec<(&'static str, String)> {
        let mut vars = vec![
            ("MUCKET_DATA_DIR", self.data_dir.display().to_string()),
            ("MUCKET_REGION", self.region.to_owned()),
            ("MUCKET_ROOT_ACCESS_KEY", self.access_key.to_owned()),
            ("MUCKET_ROOT_SECRET_KEY", self.secret_key.to_owned()),
        ];
        if !self.fsync {
            vars.push(("MUCKET_FSYNC", "off".to_owned()));
        }
        vars
    }

    fn start(&self, logs: &Path, name: &str) -> Mucket {
        Mucket::spawn(logs, name, self.vars())
    }

    fn client(&self, server: &Mucket) -> Client {
        common::client(server.addr, self.region, self.access_key, self.secret_key)
    }
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn md5_hex(parts: &[&[u8]]) -> String {
    let mut h = Md5::new();
    for p in parts {
        h.update(p);
    }
    hex(&h.finalize())
}

fn multipart_etag(parts: &[&[u8]]) -> String {
    let mut h = Md5::new();
    for p in parts {
        h.update(Md5::digest(p));
    }
    format!("\"{}-{}\"", hex(&h.finalize()), parts.len())
}

fn code(err: &impl ProvideErrorMetadata) -> Option<&str> {
    err.code()
}

fn blob_files(data_dir: &Path) -> Vec<PathBuf> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for e in entries {
            let e = e.unwrap();
            let ft = e.file_type().unwrap();
            if ft.is_dir() {
                walk(&e.path(), out);
            } else if ft.is_file() {
                out.push(e.path());
            }
        }
    }
    let mut out = Vec::new();
    walk(&data_dir.join("blobs"), &mut out);
    out
}

fn tmp_files_with_data(data_dir: &Path) -> usize {
    fs::read_dir(data_dir.join("tmp"))
        .unwrap()
        .filter(|e| e.as_ref().unwrap().metadata().unwrap().len() > 0)
        .count()
}

fn crc32(bytes: &[u8]) -> String {
    let mut hasher = aws_smithy_checksums::ChecksumAlgorithm::Crc32.into_impl();
    hasher.update(bytes);
    BASE64.encode(hasher.finalize())
}

/// S3's composite CRC32 of a multipart object: CRC32 of the parts' binary CRC32s, then `-N`.
fn composite_crc32(parts: &[&[u8]]) -> String {
    let mut concat = Vec::new();
    for p in parts {
        concat.extend(BASE64.decode(crc32(p)).unwrap());
    }
    format!("{}-{}", crc32(&concat), parts.len())
}

async fn create_upload(client: &Client) -> String {
    create_upload_with(client, None).await
}

async fn create_upload_with(client: &Client, algo: Option<ChecksumAlgorithm>) -> String {
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    client
        .create_multipart_upload()
        .bucket(BUCKET)
        .key(KEY)
        .set_checksum_algorithm(algo)
        .send()
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_owned()
}

async fn upload_part(
    client: &Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    n: i32,
    body: &[u8],
) -> String {
    client
        .upload_part()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .part_number(n)
        .body(ByteStream::from(body.to_vec()))
        .send()
        .await
        .unwrap_or_else(|e| panic!("upload part {n}: {e:?}"))
        .e_tag()
        .unwrap()
        .to_owned()
}

/// Uploads a part with a CRC32 checksum: (ETag, the CRC32 the response returned).
async fn upload_part_crc32(
    client: &Client,
    upload_id: &str,
    n: i32,
    body: &[u8],
) -> (String, String) {
    let out = client
        .upload_part()
        .bucket(BUCKET)
        .key(KEY)
        .upload_id(upload_id)
        .part_number(n)
        .checksum_algorithm(ChecksumAlgorithm::Crc32)
        .body(ByteStream::from(body.to_vec()))
        .send()
        .await
        .unwrap_or_else(|e| panic!("upload part {n}: {e:?}"));
    (
        out.e_tag().unwrap().to_owned(),
        out.checksum_crc32().unwrap().to_owned(),
    )
}

#[derive(Debug, PartialEq)]
struct Listed {
    number: i32,
    etag: String,
    size: i64,
    last_modified: DateTime,
    crc32: Option<String>,
}

async fn list_parts(client: &Client, upload_id: &str) -> Vec<Listed> {
    client
        .list_parts()
        .bucket(BUCKET)
        .key(KEY)
        .upload_id(upload_id)
        .send()
        .await
        .unwrap()
        .parts()
        .iter()
        .map(|p| Listed {
            number: p.part_number().unwrap(),
            etag: p.e_tag().unwrap().to_owned(),
            size: p.size().unwrap(),
            last_modified: *p.last_modified().unwrap(),
            crc32: p.checksum_crc32().map(str::to_owned),
        })
        .collect()
}

fn summary(listed: &[Listed]) -> Vec<(i32, &str)> {
    listed.iter().map(|p| (p.number, p.etag.as_str())).collect()
}

/// The quoted object ETag, or the error code.
async fn complete(
    client: &Client,
    upload_id: &str,
    parts: &[(i32, &str)],
) -> Result<String, String> {
    let parts = parts
        .iter()
        .map(|(n, e)| CompletedPart::builder().part_number(*n).e_tag(*e).build())
        .collect();
    let out = client
        .complete_multipart_upload()
        .bucket(BUCKET)
        .key(KEY)
        .upload_id(upload_id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build(),
        )
        .send()
        .await
        .map_err(|e| e.code().map_or_else(|| format!("{e:?}"), str::to_owned))?;
    Ok(out.e_tag().unwrap().to_owned())
}

/// Completes with each part's CRC32: (quoted ETag, object CRC32), or the error code.
async fn complete_crc32(
    client: &Client,
    upload_id: &str,
    parts: &[(i32, &str, &str)],
) -> Result<(String, Option<String>), String> {
    let parts = parts
        .iter()
        .map(|(n, e, c)| {
            CompletedPart::builder()
                .part_number(*n)
                .e_tag(*e)
                .checksum_crc32(*c)
                .build()
        })
        .collect();
    let out = client
        .complete_multipart_upload()
        .bucket(BUCKET)
        .key(KEY)
        .upload_id(upload_id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build(),
        )
        .send()
        .await
        .map_err(|e| e.code().map_or_else(|| format!("{e:?}"), str::to_owned))?;
    Ok((
        out.e_tag().unwrap().to_owned(),
        out.checksum_crc32().map(str::to_owned),
    ))
}

/// (Content-Length, ETag, md5 of the body)
async fn get(client: &Client) -> (i64, String, String) {
    get_key(client, KEY).await
}

async fn get_key(client: &Client, key: &str) -> (i64, String, String) {
    let out = client
        .get_object()
        .bucket(BUCKET)
        .key(key)
        .send()
        .await
        .unwrap();
    let len = out.content_length().unwrap();
    let etag = out.e_tag().unwrap().to_owned();
    let body = out.body.collect().await.unwrap().to_vec();
    (len, etag, md5_hex(&[&body]))
}

async fn restart(
    settings: &Settings,
    mut old: Mucket,
    stop: Signal,
    logs: &Path,
    name: &str,
) -> Mucket {
    old.signal(stop);
    let status = old.wait_exit(Duration::from_secs(10)).await;
    match stop {
        Signal::SIGKILL => assert_eq!(status.signal(), Some(Signal::SIGKILL as i32)),
        _ => assert_eq!(status.code(), Some(0), "{}", old.stderr()),
    }
    drop(old);
    let mut new = settings.start(logs, name);
    new.wait_healthy().await;
    new
}

async fn parts_survive_restart(stop: Signal, fsync: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let mut settings = Settings::new(tmp.path().join("data"));
    settings.fsync = fsync;
    let (p1, p2, p3) = (pattern(5 * MIB, 1), pattern(5 * MIB, 2), pattern(MIB, 3));

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    let id = create_upload_with(&client, Some(ChecksumAlgorithm::Crc32)).await;
    let (e1, c1) = upload_part_crc32(&client, &id, 1, &p1).await;
    let (e2, c2) = upload_part_crc32(&client, &id, 2, &p2).await;
    assert_eq!([c1.as_str(), c2.as_str()], [crc32(&p1), crc32(&p2)]);
    let before = list_parts(&client, &id).await;
    drop(client);

    let second = restart(&settings, first, stop, tmp.path(), "second").await;
    let client = settings.client(&second);
    let after = list_parts(&client, &id).await;
    assert_eq!(summary(&after), [(1, e1.as_str()), (2, e2.as_str())]);
    assert_eq!(
        after.iter().map(|p| p.size).collect::<Vec<_>>(),
        [5 * MIB as i64; 2]
    );
    assert_eq!(
        after.iter().map(|p| p.crc32.as_deref()).collect::<Vec<_>>(),
        [Some(c1.as_str()), Some(c2.as_str())]
    );
    assert_eq!(after, before);

    let (e3, c3) = upload_part_crc32(&client, &id, 3, &p3).await;
    let (etag, checksum) =
        complete_crc32(&client, &id, &[(1, &e1, &c1), (2, &e2, &c2), (3, &e3, &c3)])
            .await
            .unwrap();
    assert_eq!(checksum, Some(composite_crc32(&[&p1, &p2, &p3])));
    assert_eq!(etag, multipart_etag(&[&p1, &p2, &p3]));
    assert!(etag.ends_with("-3\""), "{etag}");
    assert_eq!(
        get(&client).await,
        (11 * MIB as i64, etag, md5_hex(&[&p1, &p2, &p3]))
    );
}

#[tokio::test]
async fn parts_survive_sigkill() {
    parts_survive_restart(Signal::SIGKILL, true).await;
}

#[tokio::test]
async fn parts_survive_sigterm() {
    parts_survive_restart(Signal::SIGTERM, true).await;
}

#[tokio::test]
async fn parts_survive_sigkill_without_fsync() {
    parts_survive_restart(Signal::SIGKILL, false).await;
}

#[tokio::test]
async fn replaced_part_after_restart_wins() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let (p1, p2, p2b) = (
        pattern(5 * MIB, 1),
        pattern(5 * MIB, 2),
        pattern(5 * MIB, 4),
    );

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    let id = create_upload(&client).await;
    let e1 = upload_part(&client, BUCKET, KEY, &id, 1, &p1).await;
    let e2 = upload_part(&client, BUCKET, KEY, &id, 2, &p2).await;
    drop(client);

    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    let client = settings.client(&second);
    let e2b = upload_part(&client, BUCKET, KEY, &id, 2, &p2b).await;
    assert_ne!(e2b, e2);
    assert_eq!(
        summary(&list_parts(&client, &id).await),
        [(1, e1.as_str()), (2, e2b.as_str())]
    );

    assert_eq!(
        complete(&client, &id, &[(1, &e1), (2, &e2)]).await,
        Err("InvalidPart".to_owned())
    );
    assert_eq!(list_parts(&client, &id).await.len(), 2);

    let etag = complete(&client, &id, &[(1, &e1), (2, &e2b)])
        .await
        .unwrap();
    assert_eq!(etag, multipart_etag(&[&p1, &p2b]));
    assert_eq!(get(&client).await.2, md5_hex(&[&p1, &p2b]));
    assert_eq!(blob_files(&settings.data_dir).len(), 2);
}

#[tokio::test]
async fn copied_part_survives_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let (p1, src) = (pattern(5 * MIB, 1), pattern(3 * MIB, 6));
    let copied = &src[MIB..2 * MIB];

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    let id = create_upload_with(&client, Some(ChecksumAlgorithm::Crc32)).await;
    client
        .put_object()
        .bucket(BUCKET)
        .key("src")
        .body(ByteStream::from(src.clone()))
        .send()
        .await
        .unwrap();
    let (e1, c1) = upload_part_crc32(&client, &id, 1, &p1).await;
    let e2 = client
        .upload_part_copy()
        .bucket(BUCKET)
        .key(KEY)
        .upload_id(&id)
        .part_number(2)
        .copy_source(format!("{BUCKET}/src"))
        .copy_source_range(format!("bytes={}-{}", MIB, 2 * MIB - 1))
        .send()
        .await
        .unwrap()
        .copy_part_result()
        .unwrap()
        .e_tag()
        .unwrap()
        .to_owned();
    assert_eq!(e2, format!("\"{}\"", md5_hex(&[copied])));
    let before = list_parts(&client, &id).await;
    assert_eq!(before[1].crc32.as_deref(), Some(crc32(copied).as_str()));
    drop(client);

    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    let client = settings.client(&second);
    let after = list_parts(&client, &id).await;
    assert_eq!(summary(&after), [(1, e1.as_str()), (2, e2.as_str())]);
    assert_eq!(after, before);

    let c2 = crc32(copied);
    let (etag, checksum) = complete_crc32(&client, &id, &[(1, &e1, &c1), (2, &e2, &c2)])
        .await
        .unwrap();
    assert_eq!(checksum, Some(composite_crc32(&[&p1, copied])));
    assert_eq!(etag, multipart_etag(&[&p1, copied]));
    assert_eq!(
        get(&client).await,
        ((5 * MIB + MIB) as i64, etag, md5_hex(&[&p1, copied]))
    );
}

#[tokio::test]
async fn recopied_part_leaves_one_blob() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let mut server = settings.start(tmp.path(), "only");
    server.wait_healthy().await;
    let client = settings.client(&server);
    let id = create_upload(&client).await;
    client
        .put_object()
        .bucket(BUCKET)
        .key("src")
        .body(ByteStream::from(pattern(1000, 5)))
        .send()
        .await
        .unwrap();
    for range in ["bytes=0-99", "bytes=100-299"] {
        client
            .upload_part_copy()
            .bucket(BUCKET)
            .key(KEY)
            .upload_id(&id)
            .part_number(1)
            .copy_source(format!("{BUCKET}/src"))
            .copy_source_range(range)
            .send()
            .await
            .unwrap();
    }
    assert_eq!(list_parts(&client, &id).await.len(), 1);
    // The source object's blob plus the one surviving part blob.
    assert_eq!(blob_files(&settings.data_dir).len(), 2);
}

#[tokio::test]
async fn completed_upload_survives_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let (p1, p2, p3) = (pattern(5 * MIB, 1), pattern(5 * MIB, 2), pattern(MIB, 3));

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    let id = create_upload_with(&client, Some(ChecksumAlgorithm::Crc32)).await;
    let (e1, c1) = upload_part_crc32(&client, &id, 1, &p1).await;
    let (e2, c2) = upload_part_crc32(&client, &id, 2, &p2).await;
    let (e3, c3) = upload_part_crc32(&client, &id, 3, &p3).await;
    let listed = [(1, e1.as_str(), c1.as_str()), (2, &e2, &c2), (3, &e3, &c3)];
    let (etag, checksum) = complete_crc32(&client, &id, &listed).await.unwrap();
    assert_eq!(checksum, Some(composite_crc32(&[&p1, &p2, &p3])));
    drop(client);

    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    let client = settings.client(&second);
    assert_eq!(
        get(&client).await,
        (11 * MIB as i64, etag.clone(), md5_hex(&[&p1, &p2, &p3]))
    );

    let boundary = 5 * MIB - 1;
    let ranged = client
        .get_object()
        .bucket(BUCKET)
        .key(KEY)
        .range(format!("bytes={}-{}", boundary, boundary + 1))
        .send()
        .await
        .unwrap();
    assert_eq!(
        ranged.content_range(),
        Some(format!("bytes {}-{}/{}", boundary, boundary + 1, 11 * MIB).as_str())
    );
    let bytes = ranged.body.collect().await.unwrap().to_vec();
    assert_eq!(bytes, [p1[boundary], p2[0]]);

    let gone = client
        .list_parts()
        .bucket(BUCKET)
        .key(KEY)
        .upload_id(&id)
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&gone), Some("NoSuchUpload"), "{gone:?}");
    assert_eq!(
        complete_crc32(&client, &id, &listed).await.unwrap(),
        (etag, None)
    );
}

/// A Complete retried after a SIGKILL answers from the committed version and its part manifest
/// alone: the identical list succeeds without its checksum claims being checked and without a
/// checksum in the answer, any other list is `NoSuchUpload`, also one naming the freed part. The
/// kill is simulated between the commit and the unlink of the unlisted part's blob: that blob is
/// put back before the restart, changes no answer, and startup GC removes it once aged.
#[tokio::test]
async fn retried_complete_after_sigkill_answers_from_durable_state() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let (p1, p2, p3) = (pattern(5 * MIB, 1), pattern(MIB, 2), pattern(MIB, 3));

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    let id = create_upload_with(&client, Some(ChecksumAlgorithm::Crc32)).await;
    let (e1, c1) = upload_part_crc32(&client, &id, 1, &p1).await;
    let (e2, c2) = upload_part_crc32(&client, &id, 2, &p2).await;
    let (e3, c3) = upload_part_crc32(&client, &id, 3, &p3).await;
    let uploaded = blob_files(&settings.data_dir);
    let listed = [(1, e1.as_str(), c1.as_str()), (2, &e2, &c2)];
    let (etag, checksum) = complete_crc32(&client, &id, &listed).await.unwrap();
    assert_eq!(checksum, Some(composite_crc32(&[&p1, &p2])));
    drop(client);

    let blobs = blob_files(&settings.data_dir);
    assert_eq!(blobs.len(), 2, "part 3's blob is freed: {blobs:?}");
    let freed: Vec<&PathBuf> = uploaded.iter().filter(|f| !blobs.contains(f)).collect();
    let [freed] = freed[..] else {
        panic!("one freed blob expected: {uploaded:?} vs {blobs:?}");
    };
    first.signal(Signal::SIGKILL);
    let status = first.wait_exit(Duration::from_secs(10)).await;
    assert_eq!(status.signal(), Some(Signal::SIGKILL as i32));
    drop(first);
    fs::write(freed, &p3).unwrap();

    let mut second = settings.start(tmp.path(), "second");
    second.wait_healthy().await;
    let gc = second
        .wait_for_log("garbage collection finished", Duration::from_secs(30))
        .await;
    assert!(
        gc.contains("blobs_removed=0"),
        "a young orphan is kept: {gc}"
    );
    assert!(freed.exists());
    let client = settings.client(&second);

    assert_eq!(
        complete_crc32(&client, &id, &listed).await,
        Ok((etag.clone(), None))
    );
    let wrong = [(1, e1.as_str(), "AAAAAA=="), (2, &e2, "AAAAAA==")];
    assert_eq!(
        complete_crc32(&client, &id, &wrong).await,
        Ok((etag.clone(), None))
    );
    let no_such_upload = "NoSuchUpload".to_owned();
    let with_freed = [listed[0], listed[1], (3, &e3, &c3)];
    for other in [&listed[..1], &with_freed] {
        assert_eq!(
            complete_crc32(&client, &id, other).await,
            Err(no_such_upload.clone())
        );
    }
    assert_eq!(
        complete(&client, &id, &[(1, &e1), (3, &e3)]).await,
        Err(no_such_upload)
    );

    let mut with_orphan = blobs.clone();
    with_orphan.push(freed.clone());
    with_orphan.sort();
    let mut now = blob_files(&settings.data_dir);
    now.sort();
    assert_eq!(now, with_orphan);
    assert_eq!(
        get(&client).await,
        (6 * MIB as i64, etag.clone(), md5_hex(&[&p1, &p2]))
    );
    drop(client);

    let aged = SystemTime::now() - Duration::from_secs(2 * 3600);
    File::options()
        .write(true)
        .open(freed)
        .unwrap()
        .set_modified(aged)
        .unwrap();
    let mut third = restart(&settings, second, Signal::SIGKILL, tmp.path(), "third").await;
    let gc = third
        .wait_for_log("garbage collection finished", Duration::from_secs(30))
        .await;
    assert!(gc.contains("blobs_removed=1"), "{gc}");
    assert!(!freed.exists(), "orphan blob survived GC: {gc}");
    let mut remaining = blob_files(&settings.data_dir);
    remaining.sort();
    let mut kept = blobs;
    kept.sort();
    assert_eq!(remaining, kept);
    let client = settings.client(&third);
    assert_eq!(
        complete_crc32(&client, &id, &listed).await,
        Ok((etag.clone(), None))
    );
    assert_eq!(
        get(&client).await,
        (6 * MIB as i64, etag, md5_hex(&[&p1, &p2]))
    );
}

#[tokio::test]
async fn aborted_upload_stays_aborted_after_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let p1 = pattern(5 * MIB, 1);

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    let id = create_upload(&client).await;
    let e1 = upload_part(&client, BUCKET, KEY, &id, 1, &p1).await;
    client
        .abort_multipart_upload()
        .bucket(BUCKET)
        .key(KEY)
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    drop(client);

    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    let client = settings.client(&second);
    let listed = client
        .list_parts()
        .bucket(BUCKET)
        .key(KEY)
        .upload_id(&id)
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&listed), Some("NoSuchUpload"), "{listed:?}");
    let part = client
        .upload_part()
        .bucket(BUCKET)
        .key(KEY)
        .upload_id(&id)
        .part_number(2)
        .body(ByteStream::from_static(b"late"))
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&part), Some("NoSuchUpload"), "{part:?}");
    let abort = client
        .abort_multipart_upload()
        .bucket(BUCKET)
        .key(KEY)
        .upload_id(&id)
        .send()
        .await
        .unwrap_err();
    assert_eq!(code(&abort), Some("NoSuchUpload"), "{abort:?}");
    assert_eq!(
        complete(&client, &id, &[(1, &e1)]).await,
        Err("NoSuchUpload".to_owned())
    );
    assert_eq!(blob_files(&settings.data_dir), Vec::<PathBuf>::new());
    let head = client
        .head_object()
        .bucket(BUCKET)
        .key(KEY)
        .send()
        .await
        .unwrap_err();
    assert!(
        head.as_service_error().is_some_and(|e| e.is_not_found()),
        "{head:?}"
    );
}

#[tokio::test]
async fn upload_part_killed_mid_body_leaves_previous_state() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let (p1, p2) = (pattern(5 * MIB, 1), pattern(5 * MIB, 2));

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    let id = create_upload(&client).await;
    let e1 = upload_part(&client, BUCKET, KEY, &id, 1, &p1).await;

    let declared = 16 * MIB;
    let prefix = 4 * MIB;
    let mut streams = Vec::new();
    for n in [1, 2] {
        let mut stream =
            common::begin_upload_part(&client, first.addr, BUCKET, KEY, &id, n, declared).await;
        let body = pattern(prefix, 0x40 + n as u8);
        for chunk in body.chunks(256 * 1024) {
            stream.write_all(chunk).await.unwrap();
        }
        streams.push(stream);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while tmp_files_with_data(&settings.data_dir) < 2 {
        assert!(
            Instant::now() < deadline,
            "server never started writing both parts"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(client);

    let second = restart(&settings, first, Signal::SIGKILL, tmp.path(), "second").await;
    drop(streams);
    let leftover: Vec<_> = fs::read_dir(settings.data_dir.join("tmp"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert!(leftover.is_empty(), "tmp/ not emptied: {leftover:?}");
    let client = settings.client(&second);
    assert_eq!(summary(&list_parts(&client, &id).await), [(1, e1.as_str())]);

    let e2 = upload_part(&client, BUCKET, KEY, &id, 2, &p2).await;
    complete(&client, &id, &[(1, &e1), (2, &e2)]).await.unwrap();
    assert_eq!(get(&client).await.2, md5_hex(&[&p1, &p2]));
}

/// Startup GC after a SIGKILL removes an aged orphan blob but no aged blob that `parts` or
/// `version_parts` (or `versions`) still references.
#[tokio::test]
async fn startup_gc_keeps_aged_referenced_blobs() {
    let tmp = tempfile::tempdir().unwrap();
    let settings = Settings::new(tmp.path().join("data"));
    let (p1, p2) = (pattern(5 * MIB, 1), pattern(MIB, 2));
    let (d1, d2) = (pattern(5 * MIB, 5), pattern(MIB, 6));
    let plain = pattern(MIB, 7);

    let mut first = settings.start(tmp.path(), "first");
    first.wait_healthy().await;
    let client = settings.client(&first);
    let id = create_upload(&client).await;
    let e1 = upload_part(&client, BUCKET, KEY, &id, 1, &p1).await;
    let e2 = upload_part(&client, BUCKET, KEY, &id, 2, &p2).await;
    let done_id = client
        .create_multipart_upload()
        .bucket(BUCKET)
        .key("done")
        .send()
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_owned();
    let de1 = upload_part(&client, BUCKET, "done", &done_id, 1, &d1).await;
    let de2 = upload_part(&client, BUCKET, "done", &done_id, 2, &d2).await;
    let done_parts = [(1, de1), (2, de2)]
        .into_iter()
        .map(|(n, e)| CompletedPart::builder().part_number(n).e_tag(e).build())
        .collect();
    client
        .complete_multipart_upload()
        .bucket(BUCKET)
        .key("done")
        .upload_id(&done_id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(done_parts))
                .build(),
        )
        .send()
        .await
        .unwrap();
    client
        .put_object()
        .bucket(BUCKET)
        .key("plain")
        .body(ByteStream::from(plain.clone()))
        .send()
        .await
        .unwrap();
    let before = list_parts(&client, &id).await;
    let mut kept = blob_files(&settings.data_dir);
    kept.sort();
    assert_eq!(
        kept.len(),
        5,
        "two open parts, two completed parts, one plain blob"
    );
    drop(client);

    first.signal(Signal::SIGKILL);
    let status = first.wait_exit(Duration::from_secs(10)).await;
    assert_eq!(status.signal(), Some(Signal::SIGKILL as i32));
    drop(first);

    let orphan = kept[0]
        .parent()
        .unwrap()
        .join("0123456789abcdef0123456789abcdef");
    fs::write(&orphan, b"never committed").unwrap();
    let aged = SystemTime::now() - Duration::from_secs(2 * 3600);
    for f in blob_files(&settings.data_dir) {
        File::options()
            .write(true)
            .open(&f)
            .unwrap()
            .set_modified(aged)
            .unwrap();
    }

    let mut second = settings.start(tmp.path(), "second");
    second.wait_healthy().await;
    let gc = second
        .wait_for_log("garbage collection finished", Duration::from_secs(30))
        .await;
    assert!(gc.contains("blobs_removed=1"), "{gc}");
    assert!(!orphan.exists(), "orphan blob survived GC: {gc}");
    let mut remaining = blob_files(&settings.data_dir);
    remaining.sort();
    assert_eq!(remaining, kept, "{gc}");

    let client = settings.client(&second);
    assert_eq!(list_parts(&client, &id).await, before);
    let etag = complete(&client, &id, &[(1, &e1), (2, &e2)]).await.unwrap();
    assert_eq!(etag, multipart_etag(&[&p1, &p2]));
    assert_eq!(
        get(&client).await,
        (6 * MIB as i64, etag, md5_hex(&[&p1, &p2]))
    );
    assert_eq!(
        get_key(&client, "done").await,
        (
            6 * MIB as i64,
            multipart_etag(&[&d1, &d2]),
            md5_hex(&[&d1, &d2])
        )
    );
    let plain_got = get_key(&client, "plain").await;
    assert_eq!((plain_got.0, plain_got.2), (MIB as i64, md5_hex(&[&plain])));
}
