"""Cron persistence and dispatch tests for host-network outages."""

from __future__ import annotations

import threading
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from cron.jobs import (
    _hermes_now,
    create_job,
    defer_due_jobs_for_network_outage,
    get_due_jobs,
    get_job,
    load_jobs,
    save_jobs,
)


@pytest.fixture()
def tmp_cron_dir(tmp_path, monkeypatch):
    monkeypatch.setattr("cron.jobs.CRON_DIR", tmp_path / "cron")
    monkeypatch.setattr("cron.jobs.JOBS_FILE", tmp_path / "cron" / "jobs.json")
    monkeypatch.setattr("cron.jobs.OUTPUT_DIR", tmp_path / "cron" / "output")
    return tmp_path


def test_outage_policy_skips_recurring_pauses_oneshot_and_retains_idempotent(
    tmp_cron_dir,
):
    recurring = create_job(prompt="recurring side effect", schedule="every 5m")
    oneshot = create_job(prompt="one side effect", schedule="30m")
    idempotent = create_job(prompt="safe catch-up", schedule="every 5m")

    past = (_hermes_now() - timedelta(minutes=1)).isoformat()
    jobs = load_jobs()
    for job in jobs:
        job["next_run_at"] = past
        if job["id"] == idempotent["id"]:
            job["idempotent"] = True
    save_jobs(jobs)

    due_ids = [job["id"] for job in get_due_jobs()]
    result = defer_due_jobs_for_network_outage(due_ids, "network outage incident 7")

    assert result == {"advanced": 1, "paused": 1, "retained_idempotent": 1}

    rec = get_job(recurring["id"])
    assert rec is not None
    assert rec["state"] == "scheduled"
    assert rec["next_run_at"] > past
    assert rec["last_skip_reason"] == "network outage incident 7"

    once = get_job(oneshot["id"])
    assert once is not None
    assert once["state"] == "paused"
    assert once["paused_reason"] == "network outage incident 7"
    assert once["last_run_at"] is None

    retained = get_job(idempotent["id"])
    assert retained is not None
    assert retained["state"] == "scheduled"
    assert retained["next_run_at"] == past

    remaining_due_ids = {job["id"] for job in get_due_jobs()}
    assert idempotent["id"] in remaining_due_ids
    assert recurring["id"] not in remaining_due_ids
    assert oneshot["id"] not in remaining_due_ids


def test_builtin_provider_defers_instead_of_dispatching_when_network_is_down():
    from cron.scheduler_provider import InProcessCronScheduler

    stop = threading.Event()
    deferred = []

    def fake_defer(reason):
        deferred.append(reason)
        stop.set()
        return {"advanced": 1, "paused": 0, "retained_idempotent": 0}

    decision = SimpleNamespace(
        available=False,
        reason="dns:gaierror",
        incident=3,
        outage_notice=False,
        recovery_notice=False,
    )
    provider = InProcessCronScheduler()

    with (
        patch("cron.scheduler_provider._network_decision", return_value=decision),
        patch(
            "cron.scheduler_provider._defer_current_store_for_network",
            side_effect=fake_defer,
        ),
        patch.object(provider, "recover_interrupted", return_value=0),
        patch("cron.scheduler.tick") as cron_tick,
        patch("cron.jobs.record_ticker_heartbeat"),
        patch("cron.jobs.clear_ticker_error"),
        patch("cron.jobs.record_ticker_error"),
    ):
        provider.start(stop, interval=0)

    assert deferred == ["network outage incident 3: dns:gaierror"]
    cron_tick.assert_not_called()
