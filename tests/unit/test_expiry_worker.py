# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

import json
from pathlib import Path
from unittest.mock import Mock

import pytest
from sqlalchemy.exc import OperationalError

import expiry_worker as worker
import trace_expiry


@pytest.fixture
def settings(tmp_path, monkeypatch):
    path = tmp_path / "expiry.json"
    path.write_text(
        json.dumps(
            {
                "enabled": True,
                "max_traces_per_pass": 3,
                "interval_seconds": 17,
                "policies": [
                    {
                        "tenant": "certification",
                        "workspace": "team",
                        "experiments": ["1"],
                        "tracking_uri": "https://mlflow.example.test",
                        "store": "certification",
                        "retention_days": 90,
                    }
                ],
            }
        )
    )
    monkeypatch.setattr(trace_expiry, "VOLUME", tmp_path)
    monkeypatch.setattr(trace_expiry, "check_volume", lambda: None)
    return str(path)


@pytest.fixture
def engine(monkeypatch):
    import sqlalchemy

    engine = Mock()
    engine.dialect.name = "postgresql"
    connection = Mock(invalidated=False)
    engine.connect.return_value.__enter__ = Mock(return_value=connection)
    engine.connect.return_value.__exit__ = Mock(return_value=False)
    connection.execute.return_value.scalar.return_value = True
    monkeypatch.setattr(sqlalchemy, "create_engine", lambda _: engine)
    monkeypatch.setenv("MLFLOW_BACKEND_STORE_URI", "postgresql://test")
    monkeypatch.setattr(worker, "initialize_stores", Mock)
    return engine, connection


def test_configuration_check_does_not_open_stores(settings, monkeypatch):
    monkeypatch.setattr(worker, "initialize_stores", Mock(side_effect=AssertionError))
    config, digest = worker.load_expiry(settings)
    assert config["dry_run"] is True
    assert len(digest) == 64
    monkeypatch.setattr(worker, "version", lambda _: "3.16.0")
    with pytest.raises(ValueError, match="tested MLflow version"):
        worker.load_expiry(settings)


def test_owner_holds_one_lock_across_polls_without_scheduling_archival(
    settings, engine, monkeypatch
):
    from mlflow.tracing import trace_archival_service

    engine, connection = engine
    archival = Mock(side_effect=AssertionError("archival belongs to the MLflow server"))
    monkeypatch.setattr(trace_archival_service, "run_trace_archival_scheduler", archival)
    work = Mock()
    monkeypatch.setattr(trace_expiry, "process_policy", work)
    stop = Mock()
    stop.is_set.side_effect = [False, False, False, False, True]
    worker.serve(settings, stop)
    statements = [str(call.args[0]) for call in connection.execute.call_args_list]
    assert sum("pg_try_advisory_lock" in sql for sql in statements) == 1
    assert statements.count("SELECT 1") == 2
    assert [call.args[0] for call in stop.wait.call_args_list] == [17, 17]
    assert work.call_count == 2
    archival.assert_not_called()
    engine.dispose.assert_called_once()


def test_lost_lock_connection_stops_before_work(settings, engine, monkeypatch):
    engine, connection = engine
    acquired = Mock()
    acquired.scalar.return_value = True
    connection.execute.side_effect = [acquired, OperationalError("SELECT 1", {}, Exception())]
    work = Mock()
    monkeypatch.setattr(trace_expiry, "process_policy", work)
    stop = Mock()
    stop.is_set.return_value = False
    with pytest.raises(OperationalError):
        worker.serve(settings, stop)
    work.assert_not_called()
    engine.dispose.assert_called_once()


def test_non_owner_does_no_work(settings, engine, monkeypatch):
    engine, connection = engine
    connection.execute.return_value.scalar.return_value = False
    work = Mock()
    monkeypatch.setattr(worker, "initialize_stores", work)
    stop = Mock()
    stop.is_set.side_effect = [False, True, True]
    worker.serve(settings, stop)
    work.assert_not_called()


def test_disabled_expiry_does_not_connect(settings, monkeypatch):
    import sqlalchemy

    Path(settings).write_text("")
    connect = Mock(side_effect=AssertionError)
    monkeypatch.setattr(sqlalchemy, "create_engine", connect)
    worker.serve(settings, Mock())
    connect.assert_not_called()


def test_expiry_holds_volume_lock_and_checks_ownership(settings, tmp_path, engine, monkeypatch):
    import threading

    store = Mock()
    monkeypatch.setattr(worker, "initialize_stores", lambda: store)
    stop = threading.Event()
    waits = []

    def wait(interval):
        waits.append(interval)
        stop.set()

    monkeypatch.setattr(stop, "wait", wait)
    calls = []

    def work(found_store, policy, config, digest, guard):
        guard()
        assert found_store is store
        assert config["dry_run"] is True
        with pytest.raises(BlockingIOError):
            with trace_expiry.exclusive(tmp_path / ".expiry-lock"):
                pass
        calls.append(policy["workspace"])

    monkeypatch.setattr(trace_expiry, "process_policy", work)
    worker.serve(settings, stop)
    assert calls == ["team"]
    assert waits == [17]


def test_enabled_expiry_checks_persistent_mount(settings, monkeypatch):
    check = Mock(side_effect=ValueError("not mounted"))
    monkeypatch.setattr(trace_expiry, "check_volume", check)
    with pytest.raises(ValueError, match="mounted"):
        worker.load_expiry(settings)
    check.assert_called_once()
    Path(settings).write_text("")
    assert worker.load_expiry(settings)[0] is None
