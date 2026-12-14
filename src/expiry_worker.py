# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Run gated permanent trace expiry beside the tracking server."""

import argparse
import json
import os
import signal
import threading
import time
from contextlib import ExitStack
from importlib.metadata import version
from pathlib import Path

from expiry_config import parse_expiry, policy_hash

# One connection owns this lock for the process lifetime, including sleep. A
# per-pass lock permits replicas to run successive passes in the same interval.
# Application-owned advisory-lock key shared by MLflow expiry workers.
LOCK_ID = 6871269035183
SUPPORTED_MLFLOW = "3.15.1"


def emit(event, **fields):
    print(json.dumps({"event": event, "time_ms": int(time.time() * 1000), **fields}), flush=True)


def initialize_stores():
    from mlflow.server.handlers import _get_tracking_store
    from mlflow.server.workspace_helpers import _get_workspace_store

    uri = os.environ["MLFLOW_BACKEND_STORE_URI"]
    store = _get_tracking_store(uri, os.environ.get("MLFLOW_DEFAULT_ARTIFACT_ROOT"))
    if not store.supports_workspaces:
        raise ValueError("Expiry requires a workspace-aware tracking store")
    _get_workspace_store(tracking_uri=uri)
    return store


def load_expiry(path):
    if path is None:
        return None, ""
    raw = Path(path).read_text()
    settings = parse_expiry(raw)
    if settings and settings["enabled"]:
        if version("mlflow") != SUPPORTED_MLFLOW:
            raise ValueError("Expiry requires the tested MLflow version " + SUPPORTED_MLFLOW)
        from trace_expiry import check_volume

        check_volume()
    return settings, policy_hash(raw)


def serve(expiry_path: str, stop: threading.Event) -> None:
    from sqlalchemy import create_engine, text

    expiry, expiry_digest = load_expiry(expiry_path)
    if not expiry or not expiry["enabled"]:
        return
    uri = os.environ["MLFLOW_BACKEND_STORE_URI"]
    engine = create_engine(uri)
    interval = expiry["interval_seconds"]
    try:
        if engine.dialect.name != "postgresql":
            raise ValueError("Scheduled expiry requires PostgreSQL")
        with ExitStack() as stack:
            from trace_expiry import VOLUME, exclusive

            stack.enter_context(exclusive(VOLUME / ".expiry-lock"))
            connection = stack.enter_context(engine.connect())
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
            emit("expiry-owner", policy_hash=expiry_digest)
            store = initialize_stores()
            policy_position = 0

            def guard():
                if stop.is_set() or connection.invalidated is True:
                    raise RuntimeError("expiry ownership ended")
                connection.execute(text("SELECT 1"))
                connection.commit()

            while not stop.is_set():
                # Never reconnect after losing the session that owns the lock.
                if connection.invalidated is True:
                    raise RuntimeError("expiry lock connection was lost")
                connection.execute(text("SELECT 1"))
                connection.commit()
                from trace_expiry import process_policy

                # One policy per pass bounds total work and rotates scopes.
                policy = expiry["policies"][policy_position % len(expiry["policies"])]
                process_policy(store, policy, expiry, expiry_digest, guard)
                policy_position += 1
                emit("expiry-poll", dry_run=expiry["dry_run"], policy_hash=expiry_digest)
                stop.wait(interval)
    finally:
        engine.dispose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expiry-config", required=True)
    parser.add_argument(
        "--check", action="store_true", help="Validate settings without opening stores"
    )
    args = parser.parse_args()
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    try:
        if args.check:
            load_expiry(args.expiry_config)
        else:
            serve(args.expiry_config, stop)
    except Exception as error:
        # Database errors can include credentials.
        emit("expiry-failed", error_type=type(error).__name__)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
