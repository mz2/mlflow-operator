# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Configuration shared by the charm and its expiry worker."""

import hashlib
import re


def _mapping(value, allowed, name):
    if not isinstance(value, dict) or set(value) - set(allowed):
        raise ValueError(f"Invalid {name} fields")
    return value


def _integer(value, name, maximum=36500, minimum=1):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"{name} must be an integer from {minimum} to {maximum}")
    return value


def policy_hash(raw: str) -> str:
    return hashlib.sha256(raw.encode()).hexdigest()


def object_store_parts(uri, tenant):
    """Require a reserved tenant prefix outside native artifact paths."""
    from urllib.parse import urlsplit

    parsed = urlsplit(uri)
    prefix = parsed.path.removeprefix("/")
    if (
        parsed.scheme != "s3"
        or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", parsed.netloc)
        or parsed.query
        or parsed.fragment
        or prefix.split("/")[:2] != ["curated", tenant]
        or any(
            not re.fullmatch(r"[a-zA-Z0-9_.-]+", p) or p in {".", ".."} for p in prefix.split("/")
        )
    ):
        raise ValueError(
            "expiry store must be s3://bucket/curated/tenant with an optional store name"
        )
    return parsed.netloc, prefix


def require_separate_archive(uri):
    """Refuse archives that can point into the reserved curated namespace."""
    from posixpath import normpath
    from urllib.parse import unquote, urlsplit

    parsed = urlsplit(uri)
    path = normpath(unquote(parsed.path)).strip("/")
    if parsed.scheme == "s3" and path.split("/")[0] in {"curated", ".", ""}:
        raise ValueError("archive location must be outside the curated object namespace")


def parse_expiry(raw: str) -> dict | None:
    """Require explicit scopes and limits. Configuration never supplies credentials."""
    if not raw or not raw.strip():
        return None
    import json
    from urllib.parse import urlsplit

    try:
        data = json.loads(raw)
    except ValueError as error:
        raise ValueError("trace_expiry_config must be JSON") from error
    _mapping(
        data,
        ("enabled", "dry_run", "interval_seconds", "max_traces_per_pass", "policies"),
        "expiry",
    )
    if type(data.get("enabled")) is not bool or type(data.get("dry_run", True)) is not bool:
        raise ValueError("expiry enabled and dry_run must be booleans")
    data = {"dry_run": True, "interval_seconds": 300, **data}
    _integer(data["interval_seconds"], "expiry interval_seconds", 86400)
    _integer(data.get("max_traces_per_pass"), "expiry max_traces_per_pass", 1000)
    policies = data.get("policies")
    if not isinstance(policies, list) or not 1 <= len(policies) <= 100:
        raise ValueError("expiry requires explicit policies")
    seen, stores = set(), set()
    for policy in policies:
        _mapping(
            policy,
            ("tenant", "workspace", "tracking_uri", "experiments", "store", "retention_days"),
            "expiry policy",
        )
        for field in ("tenant", "workspace"):
            if not isinstance(policy.get(field), str) or not re.fullmatch(
                r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,99}", policy[field]
            ):
                raise ValueError("expiry requires simple tenant and workspace names")
        location = policy.get("store")
        if not isinstance(location, str):
            raise ValueError("expiry requires an evidence store")
        if location.startswith("s3:"):
            object_store_parts(location, policy["tenant"])
        elif not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,99}", location):
            raise ValueError("invalid offline store name")
        _integer(policy.get("retention_days"), "retention_days")
        uri = policy.get("tracking_uri", "")
        if not isinstance(uri, str):
            raise ValueError("expiry tracking_uri must be a string")
        parsed = urlsplit(uri)
        if (
            parsed.scheme not in {"https", "http"}
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
            or any(x.isspace() for x in uri)
            or (
                parsed.scheme == "http"
                and parsed.hostname not in {"localhost", "127.0.0.1", "::1"}
            )
        ):
            raise ValueError(
                "expiry tracking_uri must be HTTPS or loopback HTTP without credentials"
            )
        policy["tracking_uri"] = uri.rstrip("/")
        experiments = policy.get("experiments")
        if (
            not isinstance(experiments, list)
            or not 1 <= len(experiments) <= 100
            or any(not isinstance(x, str) or not re.fullmatch(r"[0-9]+", x) for x in experiments)
            or len(experiments) != len(set(experiments))
        ):
            raise ValueError("expiry requires unique explicit experiment IDs")
        if any(
            location == other
            or location.startswith(other + "/")
            or other.startswith(location + "/")
            for other in stores
        ):
            raise ValueError("each expiry policy requires a separate store")
        stores.add(policy["store"])
        for experiment in experiments:
            identity = (policy["workspace"], experiment)
            if identity in seen:
                raise ValueError("expiry policies must not overlap")
            seen.add(identity)
        policy["experiments"] = sorted(experiments)
    return data
