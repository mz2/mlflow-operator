# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Run native archival and read-only retention previews beside the tracking server."""

import argparse
import json
import os
import signal
import threading
import time
from importlib.metadata import version
from pathlib import Path

from maintenance_config import Policy, parse_archival, parse_policy, policy_hash
from retention import preview

# One connection owns this lock for the process lifetime, including sleep. A
# per-pass lock permits replicas to run successive passes in the same interval.
LOCK_ID = 6871269035183
SUPPORTED_MLFLOW = "3.15.1"


def emit(event, **fields):
    print(json.dumps({"event": event, "time_ms": int(time.time() * 1000), **fields}), flush=True)


def load_settings(archival_path: str, preview_path: str) -> tuple[dict | None, Policy, str]:
    archival_raw = Path(archival_path).read_text()
    preview_raw = Path(preview_path).read_text()
    archival = parse_archival(archival_raw)
    policy = parse_policy(preview_raw)
    if version("mlflow") != SUPPORTED_MLFLOW:
        raise ValueError("Maintenance requires the tested MLflow version " + SUPPORTED_MLFLOW)
    if archival:
        from mlflow.tracing.trace_archival_config import load_trace_archival_server_config

        load_trace_archival_server_config(archival_path)
    return archival, policy, policy_hash(archival_raw + "\n" + preview_raw)


def initialize_stores():
    from mlflow.server.handlers import _get_model_registry_store, _get_tracking_store
    from mlflow.server.workspace_helpers import _get_workspace_store

    uri = os.environ["MLFLOW_BACKEND_STORE_URI"]
    store = _get_tracking_store(uri, os.environ.get("MLFLOW_DEFAULT_ARTIFACT_ROOT"))
    if not store.supports_workspaces:
        raise ValueError("Maintenance requires a workspace-aware tracking store")
    _get_workspace_store(tracking_uri=uri)
    registry = _get_model_registry_store(uri)
    return store, registry


def serve(archival_path: str, preview_path: str, stop: threading.Event) -> None:
    from sqlalchemy import create_engine, text

    archival, policy, digest = load_settings(archival_path, preview_path)
    if not policy.scopes and not (archival and archival["trace_archival"]["enabled"]):
        return
    uri = os.environ["MLFLOW_BACKEND_STORE_URI"]
    engine = create_engine(uri)
    interval = policy.interval_seconds
    if archival and archival["trace_archival"]["enabled"]:
        interval = min(interval, archival["trace_archival"].get("interval_seconds", 300))
    try:
        if engine.dialect.name != "postgresql":
            raise ValueError("Scheduled maintenance requires PostgreSQL")
        with engine.connect() as connection:
            while not stop.is_set():
                acquired = connection.execute(
                    text("SELECT pg_try_advisory_lock(:lock_id)"), {"lock_id": LOCK_ID}
                ).scalar()
                connection.commit()
                if acquired:
                    break
                stop.wait(interval)
            if stop.is_set():
                return
            emit("maintenance-owner", policy_hash=digest)
            store, registry = initialize_stores()
            next_preview = 0.0
            while not stop.is_set():
                # Never reconnect after losing the session that owns the lock.
                connection.execute(text("SELECT 1"))
                connection.commit()
                if archival and archival["trace_archival"]["enabled"]:
                    from mlflow.tracing.trace_archival_service import run_trace_archival_scheduler

                    count = run_trace_archival_scheduler()
                    # Native archival logs per-workspace failures and retries later.
                    emit("archival-poll", reported_archived=count, policy_hash=digest)
                if policy.scopes and time.monotonic() >= next_preview:
                    result = preview(policy, store, registry, int(time.time() * 1000))
                    emit("retention-preview", policy_hash=digest, **result)
                    next_preview = time.monotonic() + policy.interval_seconds
                stop.wait(interval)
    finally:
        engine.dispose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archival-config", required=True)
    parser.add_argument("--preview-config", required=True)
    parser.add_argument(
        "--check", action="store_true", help="Validate settings without opening stores"
    )
    args = parser.parse_args()
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    try:
        if args.check:
            load_settings(args.archival_config, args.preview_config)
        else:
            serve(args.archival_config, args.preview_config, stop)
    except Exception as error:
        # Database errors can include credentials.
        emit("maintenance-failed", error_type=type(error).__name__)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
