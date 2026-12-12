# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Read-only expiry previews for explicitly scoped MLflow experiments."""

from maintenance_config import Policy

DAY_MS = 86_400_000
HOLD_TAG = "retention.keep"


def preview(policy: Policy, store, registry, now_ms: int) -> dict:
    """Sample expired objects within their configured workspaces and experiments."""
    from mlflow.utils.workspace_context import ServerWorkspaceContext

    results = []
    examined = 0
    incomplete = False
    errors = []
    for scope in policy.scopes:
        with ServerWorkspaceContext(scope.workspace):
            for experiment_id in scope.experiments:
                if examined >= policy.batch_size:
                    incomplete = True
                    break
                try:
                    experiment = store.get_experiment(experiment_id)
                    if HOLD_TAG in experiment.tags or experiment.lifecycle_stage != "active":
                        continue
                    for item in _candidates(
                        store, scope, experiment_id, now_ms, policy.batch_size
                    ):
                        if examined >= policy.batch_size:
                            incomplete = True
                            break
                        examined += 1
                        kind, obj, stage, eligible_at = item
                        held = HOLD_TAG in (obj.tags if kind == "trace" else obj.data.tags)
                        object_id = obj.trace_id if kind == "trace" else obj.info.run_id
                        if kind == "run" and not held:
                            held = bool(
                                registry.search_model_versions(
                                    filter_string=f"run_id = '{object_id}'", max_results=1
                                )
                            ) or bool(
                                store.search_logged_models(
                                    experiment_ids=[experiment_id],
                                    filter_string=f"source_run_id = '{object_id}'",
                                    max_results=1,
                                )
                            )
                        results.append(
                            {
                                "workspace": scope.workspace,
                                "experiment_id": experiment_id,
                                "kind": kind,
                                "id": object_id,
                                "stage": stage,
                                "eligible_at_ms": eligible_at,
                                "protected": held,
                            }
                        )
                except Exception as error:
                    # Exceptions may embed connection URLs or user data. Record only the type.
                    errors.append(
                        {
                            "workspace": scope.workspace,
                            "experiment_id": experiment_id,
                            "error_type": type(error).__name__,
                        }
                    )
    return {
        "mode": "preview",
        "examined": examined,
        "incomplete": incomplete,
        "objects": results,
        "errors": errors,
    }


def _candidates(store, scope, experiment_id, now_ms, limit):
    if scope.trace_days is not None:
        cutoff = now_ms - scope.trace_days * DAY_MS
        traces, _ = store.search_traces(
            experiment_ids=[experiment_id],
            filter_string=f"status IN ('OK', 'ERROR') AND end_time <= {cutoff}",
            max_results=limit + 1,
            order_by=["timestamp_ms ASC"],
        )
        for trace in traces:
            yield "trace", trace, "permanent-deletion", (
                trace.request_time + trace.execution_duration + scope.trace_days * DAY_MS
            )
    if scope.run_days is not None:
        # RunInfo omits deleted_time. Preserve the store's workspace filter and bound the read.
        from mlflow.store.tracking.dbmodels.models import SqlRun
        from sqlalchemy import and_, or_

        with store.ManagedSessionMaker() as session:
            rows = (
                store._get_query(session, SqlRun)
                .filter(
                    SqlRun.experiment_id == int(experiment_id),
                    SqlRun.status.in_(["FINISHED", "FAILED", "KILLED"]),
                    SqlRun.end_time <= now_ms - scope.run_days * DAY_MS,
                    or_(
                        SqlRun.lifecycle_stage == "active",
                        and_(
                            SqlRun.lifecycle_stage == "deleted",
                            SqlRun.deleted_time <= now_ms - scope.recovery_days * DAY_MS,
                        ),
                    ),
                )
                .order_by(SqlRun.end_time, SqlRun.run_uuid)
                .limit(limit + 1)
                .all()
            )
            snapshots = [(row.to_mlflow_entity(), row.deleted_time) for row in rows]
        for run, deleted_time in snapshots:
            if run.info.lifecycle_stage == "active":
                yield "run", run, "soft-deletion", run.info.end_time + scope.run_days * DAY_MS
            elif deleted_time is not None:
                eligible_at = deleted_time + scope.recovery_days * DAY_MS
                if eligible_at <= now_ms:
                    yield "run", run, "garbage-collection", eligible_at
