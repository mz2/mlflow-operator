# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Read and verify independent curated objects on the workload's S3 service."""
from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

MAX_BYTES = 64 * 1024 * 1024
MAX_TOTAL = 256 * 1024 * 1024
MAX_SNAPSHOTS = 1000
MAX_FILES = 10000


def encoded(value):
    return (
        json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, indent=2) + "\n"
    ).encode()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def safe_name(name):
    if (
        not isinstance(name, str)
        or len(name) > 1024
        or any(
            not re.fullmatch(r"[a-zA-Z0-9_.-]+", p) or p in {".", ".."} for p in name.split("/")
        )
    ):
        raise ValueError("unsafe object name")
    return name


class S3Evidence:
    def __init__(self, uri, scope, client=None):
        parsed = urlsplit(uri)
        prefix = parsed.path.removeprefix("/")
        if (
            parsed.scheme != "s3"
            or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", parsed.netloc)
            or parsed.query
            or parsed.fragment
            or not prefix
            or prefix.split("/")[:2] != ["curated", scope["tenant"]]
        ):
            raise ValueError(
                "store must be s3://bucket/curated/tenant with an optional store name"
            )
        self.prefix = safe_name(prefix) + "/"
        self.bucket, self.scope, self.uri = parsed.netloc, scope, uri
        if client is None:
            import boto3
            from botocore.config import Config

            client = boto3.client(
                "s3",
                endpoint_url=os.environ.get("MLFLOW_S3_ENDPOINT_URL"),
                config=Config(
                    connect_timeout=10,
                    read_timeout=30,
                    request_checksum_calculation="when_required",
                    response_checksum_validation="when_required",
                    retries={"mode": "standard", "max_attempts": 3},
                ),
            )
        self.client = client

    def get(self, name, limit=MAX_BYTES):
        response = self.client.get_object(Bucket=self.bucket, Key=self.prefix + safe_name(name))
        stream = response["Body"]
        try:
            if response["ContentLength"] > limit:
                raise ValueError("object exceeds read limit")
            content = stream.read(limit + 1)
            if len(content) > limit or len(content) != response["ContentLength"]:
                raise ValueError("object size mismatch")
            return content
        finally:
            stream.close()

    def bind(self):
        if self.get("scope.json", 1024 * 1024) != encoded(self.scope):
            raise ValueError("object store scope mismatch")

    def manifests(self):
        """List complete snapshots only, with bounded inventory and pagination."""
        from botocore.exceptions import ClientError

        prefix = self.prefix + "snapshots/"
        token, seen, result, total = None, set(), [], 0
        while True:
            kwargs = {"Bucket": self.bucket, "Prefix": prefix, "Delimiter": "/", "MaxKeys": 1000}
            if token:
                kwargs["ContinuationToken"] = token
            page = self.client.list_objects_v2(**kwargs)
            for row in page.get("CommonPrefixes", []):
                path = row["Prefix"]
                identity = path.removeprefix(prefix).removesuffix("/")
                if (
                    not path.startswith(prefix)
                    or not path.endswith("/")
                    or not re.fullmatch(r"[0-9a-f]{64}", identity)
                    or identity in seen
                ):
                    raise ValueError("invalid snapshot inventory")
                seen.add(identity)
                if len(seen) > MAX_SNAPSHOTS:
                    raise ValueError("snapshot inventory exceeds limit")
                try:
                    manifest = self.get(
                        "snapshots/" + identity + "/manifest.json",
                        min(MAX_BYTES, MAX_TOTAL - total),
                    )
                except ClientError as error:
                    if error.response.get("Error", {}).get("Code") not in {"NoSuchKey", "404"}:
                        raise
                    continue  # An interrupted publication has no manifest.
                total += len(manifest)
                if total > MAX_TOTAL:
                    raise ValueError("manifest inventory exceeds byte limit")
                if digest(manifest) != identity:
                    raise ValueError("snapshot manifest hash mismatch")
                result.append((identity, manifest))
            if not page.get("IsTruncated"):
                return sorted(result)
            next_token = page.get("NextContinuationToken")
            if not next_token or next_token == token or not page.get("CommonPrefixes"):
                raise ValueError("invalid inventory continuation")
            token = next_token

    def download(self, identity, manifest, directory, budget=MAX_BYTES):
        if not re.fullmatch(r"[0-9a-f]{64}", identity) or digest(manifest) != identity:
            raise ValueError("snapshot identity mismatch")
        record = json.loads(manifest)
        if {key: record["source"].get(key) for key in self.scope} != self.scope or record[
            "version"
        ] != "medic.curated-trace.v1":
            raise ValueError("snapshot scope or version mismatch")
        hashes = record["files"]
        if not isinstance(hashes, dict) or not 1 <= len(hashes) < MAX_FILES:
            raise ValueError("snapshot file inventory exceeds limit")
        for name, expected in hashes.items():
            safe_name(name)
            if (
                name == "manifest.json"
                or not isinstance(expected, str)
                or not re.fullmatch(r"[0-9a-f]{64}", expected)
            ):
                raise ValueError("invalid snapshot file identity")
        total = len(manifest)
        destination = directory / identity
        destination.mkdir(mode=0o700)
        for name, expected in sorted(hashes.items()):
            remaining = min(MAX_BYTES, budget) - total
            if remaining < 0:
                raise ValueError("materialization exceeds byte limit")
            content = self.get(f"snapshots/{identity}/{name}", remaining)
            total += len(content)
            if digest(content) != expected:
                raise ValueError("snapshot object hash mismatch")
            path = destination / name
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            with path.open("xb") as stream:
                stream.write(content)
        (destination / "manifest.json").write_bytes(manifest)
        return total

    def index(self):
        """Index source fingerprints without reading unselected payloads."""
        self.bind()
        result = {}
        for identity, manifest in self.manifests():
            record = json.loads(manifest)
            source = record.get("source", {})
            if {key: source.get(key) for key in self.scope} != self.scope or record.get(
                "version"
            ) != "medic.curated-trace.v1":
                raise ValueError("snapshot scope or version mismatch")
            key = (
                source.get("experiment"),
                source.get("trace_id"),
                record.get("source_trace_hash"),
            )
            result.setdefault(key, []).append(identity)
        return result

    def verify(self, identity, trace):
        """Read back every preserved object immediately before the expiry gate."""
        from trace_expiry import verify_snapshot

        self.bind()
        manifest = self.get(f"snapshots/{identity}/manifest.json", 1024 * 1024)
        with tempfile.TemporaryDirectory(prefix="mlflow-curated-") as temporary:
            self.download(identity, manifest, Path(temporary))
            return verify_snapshot(Path(temporary) / identity, self.scope, trace)
