# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Configuration shared by the charm and its maintenance process."""

import hashlib
import json
import re
from dataclasses import dataclass


@dataclass(frozen=True)
class Scope:
    workspace: str
    experiments: tuple[str, ...]
    trace_days: int | None
    run_days: int | None
    recovery_days: int


@dataclass(frozen=True)
class Policy:
    interval_seconds: int
    batch_size: int
    scopes: tuple[Scope, ...]


def _mapping(value, allowed, name):
    if not isinstance(value, dict) or set(value) - set(allowed):
        raise ValueError(f"Invalid {name} fields")
    return value


def _integer(value, name, maximum=36500, minimum=1):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"{name} must be an integer from {minimum} to {maximum}")
    return value


def parse_policy(raw: str) -> Policy:
    """Parse an explicitly scoped expiry-preview policy."""
    if not raw or not raw.strip():
        return Policy(3600, 100, ())
    try:
        data = json.loads(raw)
    except (ValueError, TypeError) as error:
        raise ValueError("retention_preview must be JSON") from error
    _mapping(data, ("interval_seconds", "batch_size", "workspaces"), "retention_preview")
    interval = _integer(data.get("interval_seconds", 3600), "interval_seconds", 86400, 60)
    batch = _integer(data.get("batch_size", 100), "batch_size", 1000)
    workspaces = data.get("workspaces")
    if not isinstance(workspaces, dict) or not 1 <= len(workspaces) <= 100:
        raise ValueError("workspaces must name from 1 to 100 workspaces")
    scopes = []
    for workspace, settings in sorted(workspaces.items()):
        if not isinstance(workspace, str) or not re.fullmatch(
            r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", workspace
        ):
            raise ValueError("Invalid workspace name")
        _mapping(settings, ("experiments", "trace_days", "run_days", "recovery_days"), "workspace")
        experiments = settings.get("experiments")
        if (
            not isinstance(experiments, list)
            or not 1 <= len(experiments) <= 1000
            or any(not isinstance(x, str) or not re.fullmatch(r"[0-9]+", x) for x in experiments)
            or len(set(experiments)) != len(experiments)
        ):
            raise ValueError("experiments must be unique explicit numeric ID strings")
        ages = [settings.get(key) for key in ("trace_days", "run_days")]
        if all(age is None for age in ages):
            raise ValueError("Each workspace needs trace_days or run_days")
        for age in ages:
            if age is not None:
                _integer(age, "retention days")
        recovery = _integer(settings.get("recovery_days", 30), "recovery_days")
        scopes.append(Scope(workspace, tuple(sorted(experiments)), *ages, recovery))
    if sum(len(scope.experiments) for scope in scopes) > 1000:
        raise ValueError("A preview may name at most 1000 experiments")
    return Policy(interval, batch, tuple(scopes))


def parse_archival(raw: str) -> dict | None:
    """Validate native archival settings without importing MLflow in the charm."""
    if not raw or not raw.strip():
        return None
    import yaml

    try:
        data = yaml.safe_load(raw)
    except yaml.YAMLError as error:
        raise ValueError("trace_archival_config must be YAML") from error
    _mapping(data, ("trace_archival",), "archival configuration")
    settings = _mapping(
        data.get("trace_archival"),
        (
            "enabled",
            "location",
            "retention",
            "interval_seconds",
            "max_traces_per_pass",
            "long_retention_allowlist",
        ),
        "trace_archival",
    )
    if type(settings.get("enabled")) is not bool:
        raise ValueError("trace_archival.enabled must be a boolean")
    # S3 credentials come from the charm's storage relation.
    location = settings.get("location")
    if not isinstance(location, str) or not re.fullmatch(r"s3://[^\s?#@]+", location):
        raise ValueError("trace_archival.location must be an S3 URI")
    retention = settings.get("retention")
    if not isinstance(retention, str) or not re.fullmatch(r"[1-9][0-9]*[dhms]", retention):
        raise ValueError("trace_archival.retention must be a positive duration such as 30d")
    _integer(settings.get("interval_seconds", 300), "archival interval_seconds", 86400)
    _integer(settings.get("max_traces_per_pass"), "max_traces_per_pass", 1000)
    allowlist = settings.get("long_retention_allowlist", [])
    if not isinstance(allowlist, list) or any(
        not isinstance(x, (str, int)) or isinstance(x, bool) or not re.fullmatch(r"[0-9]+", str(x))
        for x in allowlist
    ):
        raise ValueError("long_retention_allowlist must contain experiment IDs")
    return data


def policy_hash(raw: str) -> str:
    return hashlib.sha256(raw.encode()).hexdigest()
