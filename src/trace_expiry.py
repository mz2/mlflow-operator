# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Expire exact trace IDs only while independent curated evidence verifies."""

import fcntl
import hashlib
import json
import os
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

VOLUME = Path("/var/lib/mlflow-expiry")
MAX_BYTES = 64 * 1024 * 1024
MAX_FILES = 10000
SCOPE_KEYS = ("tenant", "workspace", "tracking_uri", "experiments")


def encoded(value):
    return (
        json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, indent=2) + "\n"
    ).encode()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def safe(path):
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise ValueError("curated storage must not contain symlinks")
    return path


def read_json(path):
    if safe(path).stat().st_size > MAX_BYTES:
        raise ValueError("curated metadata exceeds limit")
    return json.loads(path.read_bytes())


def check_volume(root=VOLUME):
    if not safe(root).is_dir() or not os.path.ismount(root):
        raise ValueError("expiry requires the persistent expiry state mount")


@contextmanager
def exclusive(path):
    """The state volume must provide POSIX locks across maintenance restarts."""
    with safe(path).open("a") as lock:
        os.chmod(path, 0o600)
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def sync_directory(path):
    """Persist directory entries before relying on audit files beneath them."""
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Audit:
    """Durable intent precedes each irreversible call. Evidence is never removed."""

    def __init__(self, root):
        path = root / ".expiry.sqlite3"
        for suffix in ("", "-journal", "-wal", "-shm"):
            safe(Path(str(path) + suffix))
        self.db = sqlite3.connect(path)
        os.chmod(path, 0o600)
        self.db.execute("PRAGMA journal_mode=DELETE")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS pending (trace_id TEXT PRIMARY KEY, payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        """
        )
        # Persist creation of the database directory entry before any deletion.
        sync_directory(root)

    def close(self):
        self.db.close()

    def record(self, event, *, pending=False, resolved=False, **fields):
        payload = encoded({"event": event, "time_ms": int(time.time() * 1000), **fields}).decode()
        with self.db:
            self.db.execute("INSERT INTO events(payload) VALUES (?)", (payload,))
            if pending:
                self.db.execute("INSERT INTO pending VALUES (?, ?)", (fields["trace_id"], payload))
            if resolved:
                self.db.execute("DELETE FROM pending WHERE trace_id=?", (fields["trace_id"],))

    def unfinished(self, limit):
        return [
            json.loads(row[0])
            for row in self.db.execute(
                "SELECT payload FROM pending ORDER BY trace_id LIMIT ?", (limit,)
            )
        ]

    def get(self, key):
        row = self.db.execute("SELECT value FROM state WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else None

    def put(self, key, value):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO state VALUES (?, ?)", (key, json.dumps(value)))


def snapshots(root, scope):
    """Index bounded manifests only. Full file checks happen at the deletion gate."""
    if read_json(root / "scope.json") != scope:
        raise ValueError("curated store scope mismatch")
    directory = safe(root / "snapshots")
    result = {}
    for number, path in enumerate(sorted(directory.iterdir())):
        if number >= MAX_FILES:
            raise ValueError("curated snapshot inventory exceeds limit")
        record = read_json(path / "manifest.json")
        source = record.get("source", {})
        if (
            {key: source.get(key) for key in SCOPE_KEYS} != scope
            or record.get("version") != "medic.curated-trace.v1"
            or path.name != digest(encoded(record))
        ):
            raise ValueError("invalid curated snapshot identity")
        key = (source.get("experiment"), source.get("trace_id"), record.get("source_trace_hash"))
        result.setdefault(key, []).append(path)
    return result


def source_hashes(trace):
    """Accept MLflow's equivalent native and HTTP span trace-ID spellings."""
    import copy
    import re

    result = {digest(encoded(trace))}
    native_id = trace.get("info", {}).get("trace_id", "")
    match = re.fullmatch(r"trace:/[0-9]+/([0-9a-f]{32})", native_id)
    if match:
        wire = copy.deepcopy(trace)
        native_value = json.dumps(native_id)
        wire_value = json.dumps("tr-" + match.group(1))
        for span in wire.get("data", {}).get("spans", []):
            attrs = span.get("attributes", {})
            if attrs.get("mlflow.traceRequestId") == native_value:
                attrs["mlflow.traceRequestId"] = wire_value
        result.add(digest(encoded(wire)))
    return result


def verify_snapshot(path, scope, trace):
    record = read_json(path / "manifest.json")
    source = record["source"]
    if (
        path.name != digest(encoded(record))
        or record["version"] != "medic.curated-trace.v1"
        or {key: source.get(key) for key in SCOPE_KEYS} != scope
        or record.get("source_trace_hash") not in source_hashes(trace)
    ):
        raise ValueError("snapshot source or fingerprint mismatch")
    info = trace["info"]
    experiment = str(info["trace_location"]["mlflow_experiment"]["experiment_id"])
    if (
        source["trace_id"] != info["trace_id"]
        or source["experiment"] != experiment
        or experiment not in scope["experiments"]
    ):
        raise ValueError("snapshot trace identity mismatch")
    hashes, total = {}, 0
    for file in sorted(path.rglob("*")):
        safe(file)
        if file.is_dir():
            continue
        if not file.is_file():
            raise ValueError("snapshot contains a nonregular file")
        total += file.stat().st_size
        if total > MAX_BYTES or len(hashes) >= MAX_FILES:
            raise ValueError("snapshot exceeds limit")
        name = file.relative_to(path).as_posix()
        if name != "manifest.json":
            hashes[name] = digest(file.read_bytes())
    if (
        hashes != record["files"]
        or not {"trace.json", "package/manifest.json", "package/evidence.yaml"} <= hashes.keys()
    ):
        raise ValueError("snapshot files changed or are incomplete")
    retained = read_json(path / "trace.json")
    if (
        retained["info"]["trace_id"] != source["trace_id"]
        or retained["info"]["state"] not in {"OK", "ERROR"}
        or not retained.get("data", {}).get("spans")
    ):
        raise ValueError("retained trace is incomplete")
    return path.name


def eligible(info, cutoff):
    from mlflow.entities import TraceState

    return (
        info.state in (TraceState.OK, TraceState.ERROR)
        and type(info.request_time) is int
        and info.request_time >= 0
        and type(info.execution_duration) is int
        and info.execution_duration >= 0
        and info.request_time + info.execution_duration <= cutoff
        and "retention.keep" not in info.tags
    )


def presence(store, trace_id):
    from mlflow.exceptions import MlflowException

    try:
        store.get_trace_info(trace_id)
        return "row_present"
    except MlflowException as error:
        return (
            "row_absent"
            if error.error_code == "RESOURCE_DOES_NOT_EXIST"
            else "verification_unknown"
        )
    except Exception:
        return "verification_unknown"


def process_policy(store, policy, settings, policy_hash, guard, root=VOLUME, now_ms=None):
    """One bounded page for one experiment. A persisted cursor rotates experiments."""
    from mlflow.utils.workspace_context import ServerWorkspaceContext

    scope = {key: policy[key] for key in SCOPE_KEYS}
    remote = None
    if policy["store"].startswith("s3:"):
        from curated_objects import S3Evidence

        remote = S3Evidence(policy["store"], scope)
        destination = safe(root / "policies" / digest(policy["store"].encode()))
        destination.mkdir(parents=True, exist_ok=True, mode=0o700)
        for directory in (destination, destination.parent, root):
            sync_directory(directory)
    else:
        # Explicit local fixtures and offline preservation use the same verifier.
        destination = safe(root / policy["store"])
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    cutoff = now_ms - policy["retention_days"] * 86400000
    limit = settings["max_traces_per_pass"]
    with exclusive(destination / ".lock"), ServerWorkspaceContext(policy["workspace"]):
        if not store.supports_workspaces:
            raise ValueError("expiry requires workspace isolation")
        index = remote.index() if remote else snapshots(destination, scope)
        audit = Audit(destination)
        try:
            # Reconcile a bounded set before considering new deletion. Unknown
            # outcomes stay pending and stop new work until source reads recover.
            unfinished = audit.unfinished(limit)
            for intent in unfinished:
                guard()
                if intent["experiment"] not in scope["experiments"]:
                    raise ValueError("pending deletion belongs to another policy")
                experiment = store.get_experiment(intent["experiment"])
                if experiment.workspace != policy["workspace"]:
                    raise ValueError("pending deletion workspace mismatch")
                outcome = presence(store, intent["trace_id"])
                audit.record(
                    "recovered",
                    trace_id=intent["trace_id"],
                    intent=intent,
                    outcome=outcome,
                    resolved=outcome != "verification_unknown",
                )
            if unfinished:
                return
            position = (audit.get("experiment-position") or 0) % len(policy["experiments"])
            experiment_id = policy["experiments"][position]
            experiment = store.get_experiment(experiment_id)
            if experiment.workspace != policy["workspace"]:
                raise ValueError("experiment workspace mismatch")
            context = {
                "scope": scope,
                "evidence_store": policy["store"],
                "experiment": experiment_id,
                "policy_hash": policy_hash,
                "cutoff_ms": cutoff,
                "dry_run": settings["dry_run"],
            }
            if "retention.keep" in experiment.tags:
                audit.record("experiment-held", **context)
                audit.put("experiment-position", position + 1)
                return
            cursor_key = "page:" + policy_hash + ":" + experiment_id
            guard()
            infos, token = store.search_traces(
                locations=[experiment_id],
                max_results=limit,
                page_token=audit.get(cursor_key),
                order_by=["timestamp_ms ASC"],
            )
            if len(infos) > limit:
                raise ValueError("source exceeded inventory limit")
            removed = False
            for info in infos:
                guard()
                trace_id = info.trace_id
                if str(info.experiment_id) != experiment_id:
                    raise ValueError("source returned another experiment")
                if not eligible(info, cutoff):
                    audit.record(
                        "skipped", trace_id=trace_id, reason="age-state-or-hold", **context
                    )
                    continue
                # Fresh full read checks that spans and metadata still match the
                # independent copy. Unsupported legacy artifact traces stay intact.
                try:
                    from mlflow.tracing.constant import SpansLocation, TraceTagKey

                    current = store.get_trace_info(trace_id)
                    if not eligible(current, cutoff) or current.tags.get(
                        TraceTagKey.SPANS_LOCATION
                    ) not in {
                        SpansLocation.TRACKING_STORE.value,
                        SpansLocation.ARCHIVE_REPO.value,
                    }:
                        raise ValueError("trace cannot expire")
                    from expiry_config import require_separate_archive

                    require_separate_archive(current.tags.get(TraceTagKey.ARCHIVE_LOCATION, ""))
                    trace = store.get_trace(trace_id, allow_partial=False).to_dict()
                    if not trace.get("data", {}).get("spans"):
                        raise ValueError("source spans are incomplete")
                    choices = [
                        path
                        for fingerprint in sorted(source_hashes(trace))
                        for path in index.get((experiment_id, trace_id, fingerprint), [])
                    ]
                    if not choices:
                        raise ValueError("no matching preserved source")
                    snapshot_id = (
                        remote.verify(choices[0], trace)
                        if remote
                        else verify_snapshot(choices[0], scope, trace)
                    )
                    if "retention.keep" in store.get_experiment(experiment_id).tags:
                        raise ValueError("experiment now held")
                except Exception:
                    audit.record(
                        "skipped",
                        trace_id=trace_id,
                        reason="preservation-or-source-check",
                        **context,
                    )
                    continue
                if settings["dry_run"]:
                    audit.record(
                        "would-delete", trace_id=trace_id, snapshot_id=snapshot_id, **context
                    )
                    continue
                guard()
                audit.record(
                    "intent", pending=True, trace_id=trace_id, snapshot_id=snapshot_id, **context
                )
                count, error_type = None, None
                try:
                    count = store.delete_traces(experiment_id=experiment_id, trace_ids=[trace_id])
                except Exception as error:
                    error_type = type(error).__name__
                outcome = presence(store, trace_id)
                audit.record(
                    "result",
                    trace_id=trace_id,
                    snapshot_id=snapshot_id,
                    outcome=outcome,
                    reported_deleted=count,
                    error_type=error_type,
                    resolved=outcome != "verification_unknown",
                    **context,
                )
                removed |= outcome == "row_absent"
                guard()
                if outcome == "verification_unknown":
                    return
            # Native tokens are offsets. Reset after a deletion, and wrap after
            # the last page, so mutations cannot permanently strand skipped rows.
            if isinstance(token, bytes):
                token = token.decode()
            audit.put(cursor_key, None if removed else token)
            audit.put("experiment-position", position + 1)
        finally:
            audit.close()
