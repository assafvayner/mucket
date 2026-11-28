"""boto3 smoke run against a Mucket endpoint.

Environment: SMOKE_ENDPOINT, SMOKE_ACCESS_KEY, SMOKE_SECRET_KEY (root credentials), SMOKE_REGION.
Prints `ok <step>` per step and `PASS boto3 <version>`; any exception prints a traceback, exit 1.
"""

import os
import secrets
import sys
import tempfile
import traceback
import urllib.request

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import ClientError

ENDPOINT = os.environ["SMOKE_ENDPOINT"]
ACCESS_KEY = os.environ["SMOKE_ACCESS_KEY"]
SECRET_KEY = os.environ["SMOKE_SECRET_KEY"]
REGION = os.environ.get("SMOKE_REGION", "us-east-1")
CONFIG = Config(signature_version="s3v4", s3={"addressing_style": "path"})
MIB = 1024 * 1024


def client(service, access_key=ACCESS_KEY, secret_key=SECRET_KEY):
    return boto3.client(
        service,
        endpoint_url=ENDPOINT,
        region_name=REGION,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=CONFIG,
    )


def ok(step):
    print(f"ok {step}", flush=True)


def check(cond, what):
    if not cond:
        raise AssertionError(what)


def main():
    s3 = client("s3")
    bucket = f"b3-{secrets.token_hex(4)}"
    user = f"b3u-{secrets.token_hex(4)}"

    s3.create_bucket(Bucket=bucket)
    ok("create_bucket")

    small = os.urandom(5 * 1024)
    put = s3.put_object(Bucket=bucket, Key="small.bin", Body=small)
    check("ChecksumCRC32" in put, f"no ChecksumCRC32 in put response: {put}")
    got = s3.get_object(Bucket=bucket, Key="small.bin")["Body"].read()
    check(got == small, "get_object bytes differ")
    ok("put_object/get_object")

    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, "big.bin")
        dst = os.path.join(tmp, "big.out")
        big = os.urandom(12 * MIB)
        with open(src, "wb") as f:
            f.write(big)
        transfer = TransferConfig(multipart_threshold=5 * MIB, multipart_chunksize=5 * MIB)
        s3.upload_file(src, bucket, "big.bin", Config=transfer)
        head = s3.head_object(Bucket=bucket, Key="big.bin")
        check(head["ETag"].strip('"').endswith("-3"), f"multipart ETag {head['ETag']}")
        check(head["ContentLength"] == len(big), f"size {head['ContentLength']}")
        s3.download_file(bucket, "big.bin", dst, Config=transfer)
        with open(dst, "rb") as f:
            check(f.read() == big, "download_file bytes differ")
    ok("upload_file multipart/head_object/download_file")

    keys = [f"list/k{i}" for i in range(5)]
    for k in keys:
        s3.put_object(Bucket=bucket, Key=k, Body=k.encode())
    v2 = [
        o["Key"]
        for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix="list/", PaginationConfig={"PageSize": 2}
        )
        for o in page.get("Contents", [])
    ]
    check(v2 == keys, f"list_objects_v2 {v2}")
    ok("list_objects_v2 paginator")
    v1 = [
        o["Key"]
        for page in s3.get_paginator("list_objects").paginate(
            Bucket=bucket, Prefix="list/", PaginationConfig={"PageSize": 2}
        )
        for o in page.get("Contents", [])
    ]
    check(v1 == keys, f"list_objects {v1}")
    ok("list_objects paginator")

    s3.copy_object(Bucket=bucket, Key="copy.bin", CopySource={"Bucket": bucket, "Key": "small.bin"})
    got = s3.get_object(Bucket=bucket, Key="copy.bin")["Body"].read()
    check(got == small, "copy_object bytes differ")
    ok("copy_object")

    url = s3.generate_presigned_url(
        "get_object", Params={"Bucket": bucket, "Key": "small.bin"}, ExpiresIn=300
    )
    with urllib.request.urlopen(url, timeout=30) as resp:
        check(resp.status == 200, f"presigned status {resp.status}")
        check(resp.read() == small, "presigned bytes differ")
    ok("generate_presigned_url")

    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    s3.put_object(Bucket=bucket, Key="ver/key", Body=b"one")
    s3.put_object(Bucket=bucket, Key="ver/key", Body=b"two")
    s3.delete_object(Bucket=bucket, Key="ver/key")
    listed = s3.list_object_versions(Bucket=bucket, Prefix="ver/")
    check(len(listed.get("Versions", [])) == 2, f"versions {listed.get('Versions')}")
    check(len(listed.get("DeleteMarkers", [])) == 1, f"markers {listed.get('DeleteMarkers')}")
    ok("versioning")

    everything = []
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket):
        for entry in page.get("Versions", []) + page.get("DeleteMarkers", []):
            everything.append({"Key": entry["Key"], "VersionId": entry["VersionId"]})
    deleted = s3.delete_objects(Bucket=bucket, Delete={"Objects": everything})
    check(not deleted.get("Errors"), f"delete_objects errors {deleted.get('Errors')}")
    check(len(deleted.get("Deleted", [])) == len(everything), "delete_objects count")
    left = s3.list_object_versions(Bucket=bucket)
    check(not left.get("Versions") and not left.get("DeleteMarkers"), "bucket not empty")
    ok("delete_objects")

    enc = s3.get_bucket_encryption(Bucket=bucket)
    rule = enc["ServerSideEncryptionConfiguration"]["Rules"][0]
    check(rule["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"] == "AES256", f"encryption {enc}")
    ok("get_bucket_encryption")
    grants = s3.get_bucket_acl(Bucket=bucket)["Grants"]
    check(len(grants) == 1 and grants[0]["Permission"] == "FULL_CONTROL", f"grants {grants}")
    ok("get_bucket_acl")
    try:
        s3.get_bucket_lifecycle_configuration(Bucket=bucket)
        raise AssertionError("get_bucket_lifecycle_configuration did not raise")
    except ClientError as e:
        code = e.response["Error"]["Code"]
        check(code == "NoSuchLifecycleConfiguration", f"lifecycle error {code}")
    ok("get_bucket_lifecycle_configuration")
    logging = s3.get_bucket_logging(Bucket=bucket)
    check("LoggingEnabled" not in logging, f"logging {logging}")
    ok("get_bucket_logging")

    iam = client("iam")
    iam.create_user(UserName=user)
    key = iam.create_access_key(UserName=user)["AccessKey"]
    iam.put_user_policy(
        UserName=user,
        PolicyName="all-s3",
        PolicyDocument='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}',
    )
    ok("iam create_user/create_access_key/put_user_policy")
    user_s3 = client("s3", key["AccessKeyId"], key["SecretAccessKey"])
    user_s3.list_objects_v2(Bucket=bucket)
    ok("list_objects_v2 as user")
    sts = client("sts", key["AccessKeyId"], key["SecretAccessKey"])
    arn = sts.get_caller_identity()["Arn"]
    check(arn.endswith(f":user/{user}"), f"caller arn {arn}")
    ok("sts get_caller_identity")

    iam.delete_user_policy(UserName=user, PolicyName="all-s3")
    iam.delete_access_key(UserName=user, AccessKeyId=key["AccessKeyId"])
    iam.delete_user(UserName=user)
    s3.delete_bucket(Bucket=bucket)
    ok("cleanup")

    print(f"PASS boto3 {boto3.__version__}", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
