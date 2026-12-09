"""pytest plugin (`-p mucket_cleanup`): the suite's bucket cleanup without x-amz-bypass-governance-retention.

The autouse fixture of s3-tests empties buckets with DeleteObjects(BypassGovernanceRetention=True).
Mucket has no object lock and answers that header 501 (deviation delete-objects-unsupported-inputs),
so every test would error in its setup. Only the cleanup helper `nuke_bucket` is changed; a test
that sends the header itself still gets the 501. Also records selected pytest node IDs for JUnit
completeness checks.
"""

import os
from pathlib import Path


class _NoBypass:
    def __init__(self, client):
        self._client = client

    def __getattr__(self, name):
        return getattr(self._client, name)

    def delete_objects(self, **kwargs):
        kwargs.pop("BypassGovernanceRetention", None)
        return self._client.delete_objects(**kwargs)


def pytest_configure(config):
    import s3tests.functional as functional

    original = functional.nuke_bucket

    def nuke_bucket(client, bucket):
        return original(_NoBypass(client), bucket)

    functional.nuke_bucket = nuke_bucket


def pytest_collection_finish(session):
    path = os.environ.get("MUCKET_S3TESTS_COLLECTED")
    if path:
        Path(path).write_text("".join(f"{item.nodeid}\n" for item in session.items), encoding="utf-8")
