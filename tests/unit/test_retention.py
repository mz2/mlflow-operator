# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

import json
from unittest.mock import Mock

import pytest

from maintenance_config import parse_policy
from retention import DAY_MS, HOLD_TAG, preview


def policy(**overrides):
    settings = {"experiments": ["1"], "trace_days": 180, "run_days": 180, **overrides}
    return json.dumps({"workspaces": {"team": settings}})


@pytest.mark.parametrize(
    "raw",
    [
        "{}",
        "null",
        "[]",
        '{"dry_run":false}',
        policy(experiments=[]),
        policy(experiments=["*"]),
        policy(experiments=[1]),
        policy(experiments=["1", "1"]),
        policy(trace_days=True),
        policy(run_days=0),
        policy(trace_days=None, run_days=None),
        policy(recovery_days=-1),
        policy(unrecognized=True),
        json.dumps(
            {"batch_size": 1001, "workspaces": {"team": {"experiments": ["1"], "run_days": 1}}}
        ),
    ],
)
def test_invalid_policy_is_rejected(raw):
    with pytest.raises(ValueError):
        parse_policy(raw)


def test_default_is_disabled_and_scope_is_explicit():
    assert parse_policy("").scopes == ()
    parsed = parse_policy(policy())
    assert parsed.scopes[0].workspace == "team"
    assert parsed.scopes[0].experiments == ("1",)
    assert parsed.scopes[0].recovery_days == 30


@pytest.fixture
def stores(tracking_store):
    from mlflow.store.model_registry.sqlalchemy_workspace_store import (
        WorkspaceAwareSqlAlchemyStore as RegistryStore,
    )

    return tracking_store, RegistryStore(tracking_store.db_uri)


def make_run(store, experiment_id, end, status="FINISHED", tags=()):
    run = store.create_run(experiment_id, "test", end - 100, list(tags), "routine")
    from mlflow.entities import RunStatus

    store.update_run_info(run.info.run_id, RunStatus.from_string(status), end, None)
    return run.info.run_id


def test_preview_boundaries_holds_and_no_mutation(stores):
    from mlflow.entities import RunTag
    from mlflow.utils.workspace_context import ServerWorkspaceContext

    store, registry = stores
    now = 200 * DAY_MS
    with ServerWorkspaceContext("team"):
        experiment_id = store.create_experiment("routine")
        old = make_run(store, experiment_id, 20 * DAY_MS)
        fresh = make_run(store, experiment_id, 20 * DAY_MS + 1)
        held = make_run(store, experiment_id, 10 * DAY_MS, tags=[RunTag(HOLD_TAG, "false")])
        active = make_run(store, experiment_id, 1, status="RUNNING")
        parsed = parse_policy(policy(experiments=[experiment_id], trace_days=None))
        result = preview(parsed, store, registry, now)
        assert result["errors"] == []
        objects = {row["id"]: row for row in result["objects"]}
        assert set(objects) == {old, held}
        assert objects[held]["protected"] is True
        assert objects[old]["stage"] == "soft-deletion"
        for run_id in (old, fresh, held, active):
            assert store.get_run(run_id).info.lifecycle_stage == "active"


def test_workspace_mismatch_never_falls_back(stores):
    from mlflow.utils.workspace_context import ServerWorkspaceContext

    store, registry = stores
    with ServerWorkspaceContext("other"):
        experiment_id = store.create_experiment("private")
        make_run(store, experiment_id, 1)
    result = preview(
        parse_policy(policy(experiments=[experiment_id])), store, registry, 200 * DAY_MS
    )
    assert result["objects"] == []
    assert result["errors"][0]["experiment_id"] == experiment_id


def test_preview_is_a_bounded_sample(stores):
    from mlflow.utils.workspace_context import ServerWorkspaceContext

    store, registry = stores
    with ServerWorkspaceContext("team"):
        experiment_id = store.create_experiment("routine")
        for end in (1, 2, 3):
            make_run(store, experiment_id, end)
    raw = json.loads(policy(experiments=[experiment_id], trace_days=None))
    raw["batch_size"] = 2
    result = preview(parse_policy(json.dumps(raw)), store, registry, 200 * DAY_MS)
    assert len(result["objects"]) == 2
    assert result["incomplete"] is True


def test_recovery_age_uses_deletion_time(stores):
    from mlflow.store.tracking.dbmodels.models import SqlRun
    from mlflow.utils.workspace_context import ServerWorkspaceContext

    store, registry = stores
    with ServerWorkspaceContext("team"):
        experiment_id = store.create_experiment("routine")
        run_id = make_run(store, experiment_id, 1)
        store.delete_run(run_id)
        with store.ManagedSessionMaker(read_only=False) as session:
            row = session.query(SqlRun).filter_by(run_uuid=run_id).one()
            row.deleted_time = 199 * DAY_MS
        parsed = parse_policy(policy(experiments=[experiment_id], trace_days=None))
        assert preview(parsed, store, registry, 200 * DAY_MS)["objects"] == []
        result = preview(parsed, store, registry, 229 * DAY_MS)
        assert result["objects"][0]["stage"] == "garbage-collection"
        assert store.get_run(run_id).info.lifecycle_stage == "deleted"


def test_error_messages_do_not_include_connection_details(stores):
    store, registry = stores
    store.get_experiment = Mock(side_effect=RuntimeError("postgresql://secret@host/db"))
    result = preview(parse_policy(policy()), store, registry, 200 * DAY_MS)
    assert "secret" not in json.dumps(result)


def test_trace_preview_respects_expiry_boundary(stores, make_trace):
    from mlflow.utils.workspace_context import ServerWorkspaceContext

    store, registry = stores
    with ServerWorkspaceContext("team"):
        experiment_id = store.create_experiment("traces")
        trace_id = make_trace(store, experiment_id, 1, 20 * DAY_MS)
        make_trace(store, experiment_id, 2, 20 * DAY_MS + 1)
        parsed = parse_policy(policy(experiments=[experiment_id], run_days=None))
        result = preview(parsed, store, registry, 200 * DAY_MS)
        assert result["errors"] == []
        assert [x["id"] for x in result["objects"]] == [trace_id]
        assert store.get_trace(trace_id).data.spans[0].name == "retained evidence"


def test_model_reference_protects_run_and_experiment_hold_excludes(stores):
    from mlflow.entities import ExperimentTag
    from mlflow.utils.workspace_context import ServerWorkspaceContext

    store, registry = stores
    with ServerWorkspaceContext("team"):
        experiment_id = store.create_experiment("model-source")
        run_id = make_run(store, experiment_id, 1)
        registry.create_registered_model("kept-model")
        registry.create_model_version("kept-model", source="s3://artifacts/model", run_id=run_id)
        parsed = parse_policy(policy(experiments=[experiment_id], trace_days=None))
        result = preview(parsed, store, registry, 200 * DAY_MS)
        assert result["errors"] == []
        assert result["objects"][0]["protected"] is True
        store.set_experiment_tag(experiment_id, ExperimentTag(HOLD_TAG, ""))
        assert preview(parsed, store, registry, 200 * DAY_MS)["objects"] == []
