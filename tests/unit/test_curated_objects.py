# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

import io
from unittest.mock import Mock

import boto3
import pytest
from botocore.exceptions import ClientError

import trace_expiry as expiry
from curated_objects import S3Evidence
from expiry_config import parse_expiry, require_separate_archive
from tests.unit.test_expiry import NOW, events, policy, preserve, settings  # noqa: F401

URI = "s3://mlflow/curated/certification"


class ObjectClient:
    def __init__(self, path):
        self.objects = {
            "curated/certification/" + p.relative_to(path).as_posix(): p.read_bytes()
            for p in path.rglob("*")
            if p.is_file()
        }

    def get_object(self, **kwargs):
        assert kwargs["Bucket"] == "mlflow"
        key = kwargs["Key"]
        if key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        value = self.objects[key]
        return {"Body": io.BytesIO(value), "ContentLength": len(value)}

    def list_objects_v2(self, **kwargs):
        assert (
            kwargs["Bucket"] == "mlflow"
            and kwargs["Delimiter"] == "/"
            and kwargs["MaxKeys"] <= 1000
        )
        prefix = kwargs["Prefix"]
        paths = {
            prefix + key.removeprefix(prefix).split("/")[0] + "/"
            for key in self.objects
            if key.startswith(prefix)
        }
        return {"CommonPrefixes": [{"Prefix": p} for p in sorted(paths)], "IsTruncated": False}


def remote_scenario(scenario, monkeypatch):
    store, chosen, trace_id, snapshot, root = scenario
    client = ObjectClient(root / chosen["store"])
    monkeypatch.setattr(boto3, "client", lambda *a, **k: client)
    chosen["store"] = URI
    return client


def run_remote(scenario, **patch):
    store, chosen, trace_id, snapshot, root = scenario
    config = settings(chosen["experiments"][0], **patch)
    expiry.process_policy(store, chosen, config, "s3-policy", lambda: None, root, NOW)
    return events(root / "policies" / expiry.digest(URI.encode()))


def test_s3_preserved_trace_expires_and_objects_remain(scenario, monkeypatch):
    client = remote_scenario(scenario, monkeypatch)
    before = client.objects.copy()
    assert run_remote(scenario)[-1]["event"] == "would-delete"
    assert expiry.presence(scenario[0], scenario[2]) == "row_present"
    result = run_remote(scenario, dry_run=False)
    assert result[-1]["outcome"] == "row_absent"
    assert result[-1]["evidence_store"] == URI
    assert client.objects == before
    assert scenario[3].is_dir()


@pytest.mark.parametrize(
    "mutation", ["missing", "corrupt", "scope", "manifest", "archive-overlap"]
)
def test_object_preservation_gate_refuses_deletion(scenario, monkeypatch, mutation):
    if mutation == "archive-overlap":
        from mlflow.tracing.constant import TraceTagKey

        scenario[0].set_trace_tag(
            scenario[2], TraceTagKey.ARCHIVE_LOCATION, URI + "/snapshots/misconfigured"
        )
        preserve(scenario[4], scenario[1], scenario[0].get_trace(scenario[2]).to_dict())
    client = remote_scenario(scenario, monkeypatch)
    prefix = "curated/certification/snapshots/" + scenario[3].name + "/"
    if mutation == "missing":
        del client.objects[prefix + "trace.json"]
    elif mutation == "corrupt":
        client.objects[prefix + "trace.json"] += b"changed"
    elif mutation == "scope":
        client.objects["curated/certification/scope.json"] = b"{}"
    elif mutation == "manifest":
        client.objects[prefix + "manifest.json"] += b" "
    delete = Mock(side_effect=AssertionError("must not delete"))
    monkeypatch.setattr(scenario[0], "delete_traces", delete)
    if mutation in {"scope", "manifest"}:
        with pytest.raises(ValueError):
            run_remote(scenario, dry_run=False)
    else:
        assert run_remote(scenario, dry_run=False)[-1]["event"] == "skipped"
    delete.assert_not_called()


def test_s3_reader_scope_checked_in_index_and_at_gate(scenario, monkeypatch):
    client = remote_scenario(scenario, monkeypatch)
    scope = {k: scenario[1][k] for k in expiry.SCOPE_KEYS}
    reader = S3Evidence(URI, scope)
    assert reader.index()
    client.objects["curated/certification/scope.json"] = b"{}"
    with pytest.raises(ValueError, match="scope"):
        reader.verify(scenario[3].name, scenario[0].get_trace(scenario[2]).to_dict())


@pytest.mark.parametrize(
    "location",
    [
        "s3://mlflow/curated",
        "s3://mlflow/curated/certification",
        "s3://mlflow/%63urated/team",
        "s3://mlflow/x/../curated/team",
        "s3://mlflow",
    ],
)
def test_curated_namespace_cannot_be_native_archive(location):
    with pytest.raises(ValueError):
        require_separate_archive(location)
    require_separate_archive("s3://mlflow/trace-archive")


def test_config_accepts_scoped_s3_and_rejects_overlap():
    import json

    config = settings("1")
    config["policies"][0]["store"] = URI
    assert parse_expiry(json.dumps(config))["policies"][0]["store"] == URI
    config["policies"].append({**policy("2"), "store": URI + "/nested"})
    with pytest.raises(ValueError, match="separate store"):
        parse_expiry(json.dumps(config))


@pytest.mark.parametrize(
    "location",
    [
        "s3://mlflow/curated/other",
        "s3://mlflow/curated/certification/..",
        "s3://mlflow/curated/certification?secret=x",
        None,
    ],
)
def test_config_refuses_invalid_s3_destination(location):
    import json

    config = settings("1")
    config["policies"][0]["store"] = location
    with pytest.raises(ValueError):
        parse_expiry(json.dumps(config))


def test_audit_directory_entries_are_durable_before_deletion(scenario, monkeypatch):
    remote_scenario(scenario, monkeypatch)
    synced = []
    original_sync = expiry.sync_directory
    original_delete = scenario[0].delete_traces
    root = scenario[4]
    destination = root / "policies" / expiry.digest(URI.encode())

    def sync(path):
        synced.append(path)
        original_sync(path)

    def delete(**kwargs):
        assert synced[:3] == [destination, destination.parent, root]
        return original_delete(**kwargs)

    monkeypatch.setattr(expiry, "sync_directory", sync)
    monkeypatch.setattr(scenario[0], "delete_traces", delete)
    assert run_remote(scenario, dry_run=False)[-1]["outcome"] == "row_absent"


def test_audit_parent_sync_failure_prevents_source_deletion(scenario, monkeypatch):
    remote_scenario(scenario, monkeypatch)
    original_sync = expiry.sync_directory
    delete = Mock(side_effect=AssertionError("must not delete"))

    def sync(path):
        if path == scenario[4]:
            raise OSError("audit parent cannot be synced")
        original_sync(path)

    monkeypatch.setattr(expiry, "sync_directory", sync)
    monkeypatch.setattr(scenario[0], "delete_traces", delete)
    with pytest.raises(OSError, match="audit parent"):
        run_remote(scenario, dry_run=False)
    delete.assert_not_called()


def test_large_manifest_inventory_respects_total_budget(tmp_path, monkeypatch):
    import curated_objects as objects

    content = objects.encoded(
        {"files": {f"package/payloads/{n:064x}": "a" * 64 for n in range(7500)}}
    )
    assert len(content) > 1024 * 1024
    identity = objects.digest(content)
    client = ObjectClient(tmp_path)
    client.objects[f"curated/certification/snapshots/{identity}/manifest.json"] = content
    reader = S3Evidence(URI, {"tenant": "certification"}, client=client)
    assert reader.manifests() == [(identity, content)]
    monkeypatch.setattr(objects, "MAX_TOTAL", len(content) - 1)
    with pytest.raises(ValueError, match="read limit"):
        reader.manifests()
