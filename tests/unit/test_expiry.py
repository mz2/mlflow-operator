# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

import json
from unittest.mock import Mock

import pytest

import trace_expiry as expiry
from expiry_config import parse_expiry

NOW = 90 * 86400000


def policy(experiment):
    return {
        "tenant": "certification",
        "workspace": "team",
        "experiments": [experiment],
        "tracking_uri": "https://mlflow.example.test",
        "store": "certification",
        "retention_days": 30,
    }


def settings(experiment, **patch):
    return {
        "enabled": True,
        "dry_run": True,
        "interval_seconds": 300,
        "max_traces_per_pass": 10,
        "policies": [policy(experiment)],
        **patch,
    }


def preserve(root, selected, trace):
    scope = {k: selected[k] for k in expiry.SCOPE_KEYS}
    destination = root / selected["store"]
    destination.mkdir(exist_ok=True)
    (destination / "scope.json").write_bytes(expiry.encoded(scope))
    source = {
        **scope,
        "experiment": trace["info"]["trace_location"]["mlflow_experiment"]["experiment_id"],
        "trace_id": trace["info"]["trace_id"],
    }
    files = {
        "trace.json": expiry.encoded(trace),
        "package/manifest.json": b"{}",
        "package/evidence.yaml": b"fixture: evidence",
    }
    record = {
        "version": "medic.curated-trace.v1",
        "source": source,
        "source_trace_hash": expiry.digest(expiry.encoded(trace)),
        "files": {name: expiry.digest(content) for name, content in files.items()},
    }
    snapshot = destination / "snapshots" / expiry.digest(expiry.encoded(record))
    snapshot.mkdir(parents=True, exist_ok=True)
    for name, content in {**files, "manifest.json": expiry.encoded(record)}.items():
        path = snapshot / name
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(content)
    return snapshot


def run(scenario, **patch):
    store, chosen, trace_id, snapshot, root = scenario
    config = settings(chosen["experiments"][0], **patch)
    expiry.process_policy(store, chosen, config, "policy-hash", lambda: None, root, NOW)
    return events(root / chosen["store"])


def events(root):
    audit = expiry.Audit(root)
    try:
        return [
            json.loads(row[0])
            for row in audit.db.execute("SELECT payload FROM events ORDER BY id")
        ]
    finally:
        audit.close()


def test_configuration_disabled_and_dry_run_default():
    assert parse_expiry("") is None
    config = settings("1")
    config.pop("dry_run")
    assert parse_expiry(json.dumps(config))["dry_run"] is True


@pytest.mark.parametrize(
    "patch",
    [
        {"enabled": 1},
        {"dry_run": "false"},
        {"policies": []},
        {"max_traces_per_pass": 1001},
        {"unknown": True},
    ],
)
def test_invalid_policy(patch):
    with pytest.raises(ValueError):
        parse_expiry(json.dumps(settings("1", **patch)))


@pytest.mark.parametrize(
    "patch",
    [
        {"workspace": "*"},
        {"store": "../other"},
        {"experiments": ["*"]},
        {"retention_days": 0},
        {"tracking_uri": "https://user:secret@mlflow.test"},
    ],
)
def test_invalid_scope(patch):
    config = settings("1")
    config["policies"][0].update(patch)
    with pytest.raises(ValueError):
        parse_expiry(json.dumps(config))


def test_dry_run_preserves_source_and_records_gate(scenario):
    result = run(scenario)
    assert result[-1]["event"] == "would-delete"
    assert expiry.presence(scenario[0], scenario[2]) == "row_present"
    assert result[-1]["snapshot_id"] == scenario[3].name


def test_permanent_expiry_keeps_independent_snapshot(scenario):
    before = {
        p.relative_to(scenario[3]): p.read_bytes() for p in scenario[3].rglob("*") if p.is_file()
    }
    result = run(scenario, dry_run=False)
    assert [row["event"] for row in result] == ["intent", "result"]
    assert result[-1]["outcome"] == "row_absent"
    assert result[-1]["reported_deleted"] == 1
    assert expiry.presence(scenario[0], scenario[2]) == "row_absent"
    assert {
        p.relative_to(scenario[3]): p.read_bytes() for p in scenario[3].rglob("*") if p.is_file()
    } == before


@pytest.mark.parametrize(
    "mutation", ["missing", "corrupt", "symlink", "source-changed", "old-format"]
)
def test_preservation_failures_never_delete(scenario, mutation):
    store, chosen, trace_id, snapshot, root = scenario
    if mutation == "missing":
        (snapshot / "trace.json").unlink()
    elif mutation == "corrupt":
        (snapshot / "package/evidence.yaml").write_text("changed")
    elif mutation == "symlink":
        (snapshot / "trace.json").rename(root / "linked")
        (snapshot / "trace.json").symlink_to(root / "linked")
    elif mutation == "source-changed":
        store.set_trace_tag(trace_id, "reviewed", "later")
    else:
        record = expiry.read_json(snapshot / "manifest.json")
        record.pop("source_trace_hash")
        (snapshot / "manifest.json").write_bytes(expiry.encoded(record))
        snapshot.rename(snapshot.parent / expiry.digest(expiry.encoded(record)))
    result = run(scenario, dry_run=False)
    assert result[-1]["event"] == "skipped"
    assert expiry.presence(store, trace_id) == "row_present"


def test_workspace_mismatch_refused(scenario):
    scenario[1]["workspace"] = "other"
    with pytest.raises(ValueError, match="scope mismatch"):
        run(scenario, dry_run=False)
    assert expiry.presence(scenario[0], scenario[2]) == "row_present"


def test_matching_marker_cannot_bypass_experiment_workspace(scenario):
    store, chosen, trace_id, snapshot, root = scenario
    chosen["workspace"] = "other"
    destination = root / chosen["store"]
    # Use an empty, correctly bound other-workspace store. The native store and
    # explicit experiment ownership check must still refuse the source experiment.
    import shutil

    shutil.rmtree(destination)
    destination.mkdir()
    (destination / "scope.json").write_bytes(
        expiry.encoded({k: chosen[k] for k in expiry.SCOPE_KEYS})
    )
    (destination / "snapshots").mkdir()
    with pytest.raises(Exception):
        run(scenario, dry_run=False)
    assert expiry.presence(store, trace_id) == "row_present"


@pytest.mark.parametrize("experiment_hold", [False, True])
def test_holds_apply_even_when_tag_value_is_false(scenario, experiment_hold):
    store, chosen, trace_id, snapshot, root = scenario
    if experiment_hold:
        from mlflow.entities import ExperimentTag

        store.set_experiment_tag(
            chosen["experiments"][0], ExperimentTag("retention.keep", "false")
        )
    else:
        store.set_trace_tag(trace_id, "retention.keep", "false")
    result = run(scenario, dry_run=False)
    assert result[-1]["event"] in {"skipped", "experiment-held"}
    assert expiry.presence(store, trace_id) == "row_present"


def test_age_is_completion_time_and_terminal_state():
    from mlflow.entities import TraceState

    info = Mock(state=TraceState.OK, request_time=1, execution_duration=1000, tags={})
    assert not expiry.eligible(info, 1000)
    assert expiry.eligible(info, 1001)
    info.state = TraceState.IN_PROGRESS
    assert not expiry.eligible(info, 1001)
    info.state = TraceState.OK
    info.execution_duration = None
    assert not expiry.eligible(info, 1001)


def test_partial_delete_is_audited_as_present(scenario, monkeypatch):
    monkeypatch.setattr(scenario[0], "delete_traces", lambda **_: 0)
    result = run(scenario, dry_run=False)
    assert result[-1]["outcome"] == "row_present"
    assert result[-1]["reported_deleted"] == 0


def test_exception_after_delete_is_verified(scenario, monkeypatch):
    original = scenario[0].delete_traces

    def lost_response(**kwargs):
        original(**kwargs)
        raise OSError("private upstream error")

    monkeypatch.setattr(scenario[0], "delete_traces", lost_response)
    result = run(scenario, dry_run=False)
    assert result[-1]["outcome"] == "row_absent"
    assert result[-1]["error_type"] == "OSError"
    assert "private upstream error" not in json.dumps(result)


def test_audit_failure_prevents_delete(scenario, monkeypatch):
    original = expiry.Audit.record

    def fail(self, event, **fields):
        if event == "intent":
            raise OSError("disk full")
        return original(self, event, **fields)

    monkeypatch.setattr(expiry.Audit, "record", fail)
    with pytest.raises(OSError):
        run(scenario, dry_run=False)
    assert expiry.presence(scenario[0], scenario[2]) == "row_present"


def test_interrupted_result_reconciles_without_second_delete(scenario, monkeypatch):
    original = expiry.Audit.record

    def crash(self, event, **fields):
        if event == "result":
            raise OSError("interrupted")
        return original(self, event, **fields)

    monkeypatch.setattr(expiry.Audit, "record", crash)
    with pytest.raises(OSError):
        run(scenario, dry_run=False)
    monkeypatch.setattr(expiry.Audit, "record", original)
    monkeypatch.setattr(scenario[0], "delete_traces", Mock(side_effect=AssertionError))
    result = run(scenario, dry_run=False)
    assert result[-1]["event"] == "recovered"
    assert result[-1]["outcome"] == "row_absent"
    scenario[0].delete_traces.assert_not_called()


def test_overlap_is_refused(scenario):
    with expiry.exclusive(scenario[4] / scenario[1]["store"] / ".lock"):
        with pytest.raises(BlockingIOError):
            run(scenario, dry_run=False)
    assert expiry.presence(scenario[0], scenario[2]) == "row_present"


def test_native_archived_trace_expiry(scenario):
    store, chosen, trace_id, snapshot, root = scenario
    assert (
        store.archive_traces(
            resolved_trace_archival_location=(root / "archive").as_uri(),
            broader_retention="30d",
            max_traces_per_pass=1,
        )
        == 1
    )
    # Archival changes source storage tags. Recurate that exact source version.
    preserve(root, chosen, store.get_trace(trace_id).to_dict())
    result = run(scenario, dry_run=False)
    assert result[-1]["outcome"] == "row_absent"
    assert not list((root / "archive").rglob("traces.pb"))


def test_bounded_pages_reach_preserved_trace_after_unpreserved(scenario, make_trace):
    store, chosen, trace_id, snapshot, root = scenario
    later = make_trace(store, chosen["experiments"][0], 11, 2000)
    preserve(root, chosen, store.get_trace(later).to_dict())
    # A held first trace must not starve later eligible traces.
    store.set_trace_tag(trace_id, "retention.keep", "true")
    run(scenario, dry_run=False, max_traces_per_pass=1)
    assert expiry.presence(store, later) == "row_present"
    run(scenario, dry_run=False, max_traces_per_pass=1)
    assert expiry.presence(store, later) == "row_absent"


def test_unknown_verification_stays_pending_and_blocks_new_work(scenario, monkeypatch):
    monkeypatch.setattr(expiry, "presence", lambda *_: "verification_unknown")
    result = run(scenario, dry_run=False)
    assert result[-1]["outcome"] == "verification_unknown"
    delete = Mock(side_effect=AssertionError)
    monkeypatch.setattr(scenario[0], "delete_traces", delete)
    result = run(scenario, dry_run=False)
    assert result[-1]["event"] == "recovered"
    assert result[-1]["outcome"] == "verification_unknown"
    delete.assert_not_called()


def test_lost_ownership_prevents_delete(scenario):
    store, chosen, trace_id, snapshot, root = scenario
    guard = Mock(side_effect=RuntimeError("lost ownership"))
    with pytest.raises(RuntimeError):
        expiry.process_policy(
            store,
            chosen,
            settings(chosen["experiments"][0], dry_run=False),
            "hash",
            guard,
            root,
            NOW,
        )
    assert expiry.presence(store, trace_id) == "row_present"


def test_volume_must_be_a_mount(tmp_path):
    with pytest.raises(ValueError, match="mount"):
        expiry.check_volume(tmp_path)


def test_overlapping_policy_refused():
    config = settings("1")
    config["policies"].append({**policy("1"), "store": "another"})
    with pytest.raises(ValueError, match="overlap"):
        parse_expiry(json.dumps(config))


def test_http_span_alias_matches_native_source(scenario):
    import shutil

    store, chosen, trace_id, snapshot, root = scenario
    value = store.get_trace(trace_id).to_dict()
    native_hash = expiry.digest(expiry.encoded(value))
    wire_id = "tr-" + trace_id.rsplit("/", 1)[1]
    for span in value["data"]["spans"]:
        span["attributes"]["mlflow.traceRequestId"] = json.dumps(wire_id)
    wire_hash = expiry.digest(expiry.encoded(value))
    assert native_hash != wire_hash
    assert wire_hash in expiry.source_hashes(store.get_trace(trace_id).to_dict())
    shutil.rmtree(snapshot)
    retained = preserve(root, chosen, value)
    result = run(scenario, dry_run=False)
    assert result[-1]["outcome"] == "row_absent"
    assert result[-1]["snapshot_id"] == retained.name


def test_trace_hash_alias_does_not_ignore_content_or_foreign_identity(scenario):
    import copy

    value = scenario[0].get_trace(scenario[2]).to_dict()
    expected = expiry.source_hashes(value)
    changed = copy.deepcopy(value)
    changed["data"]["spans"][0]["name"] = "different evidence"
    assert not expected & expiry.source_hashes(changed)
    changed = copy.deepcopy(value)
    changed["data"]["spans"][0]["attributes"]["mlflow.traceRequestId"] = '"tr-foreign"'
    assert expiry.source_hashes(changed) == {expiry.digest(expiry.encoded(changed))}
    assert not expected & expiry.source_hashes(changed)
    changed["info"]["trace_id"] = "legacy-id"
    assert expiry.source_hashes(changed) == {expiry.digest(expiry.encoded(changed))}


def test_native_archival_cleans_upload_when_expiry_deletes_before_finalization(
    scenario, monkeypatch
):
    store, chosen, trace_id, snapshot, root = scenario
    original = store._finalize_archived_trace
    preserved = {
        str(path.relative_to(snapshot)): path.read_bytes()
        for path in snapshot.rglob("*")
        if path.is_file()
    }

    def finalize(**kwargs):
        assert list((root / "archive").rglob("traces.pb"))
        result = run(scenario, dry_run=False)
        assert result[-1]["outcome"] == "row_absent"
        return original(**kwargs)

    monkeypatch.setattr(store, "_finalize_archived_trace", finalize)
    assert (
        store.archive_traces(
            resolved_trace_archival_location=(root / "archive").as_uri(),
            broader_retention="30d",
            max_traces_per_pass=1,
        )
        == 0
    )
    assert not list((root / "archive").rglob("traces.pb"))
    assert {
        str(path.relative_to(snapshot)): path.read_bytes()
        for path in snapshot.rglob("*")
        if path.is_file()
    } == preserved
