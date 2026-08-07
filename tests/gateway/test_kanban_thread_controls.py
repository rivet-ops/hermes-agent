"""Thread-scoped Kanban controls used by gateway /status and /stop."""

import pytest

from gateway.config import Platform
from gateway.session import SessionSource
from gateway.slash_commands import GatewaySlashCommandsMixin


@pytest.fixture
def thread_job(monkeypatch, tmp_path):
    hermes_home = tmp_path / ".hermes"
    hermes_home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))
    monkeypatch.setenv("HERMES_KANBAN_BOARD", "thread-controls")

    from hermes_cli import kanban_db as kb

    # Register the board in the same manifest-backed path production uses.
    kb.create_board("thread-controls")
    conn = kb.connect(board="thread-controls")
    try:
        specialist_id = kb.create_task(
            conn,
            title="Private Sherlock investigation",
            body="Return bounded evidence.",
            assignee="sherlock",
            initial_status="running",
        )
        synthesis_id = kb.create_task(
            conn,
            title="Rivet synthesis",
            body="Synthesize the parent result.",
            assignee="rivet-lean",
            parents=(specialist_id,),
            initial_status="running",
        )
        other_id = kb.create_task(
            conn,
            title="Other thread synthesis",
            body="Must remain active.",
            assignee="rivet-lean",
            initial_status="running",
        )
        kb.add_notify_sub(
            conn,
            task_id=synthesis_id,
            platform="buzz",
            chat_id="council",
            thread_id="thread-a",
            notifier_profile="rivet-lean",
        )
        kb.add_notify_sub(
            conn,
            task_id=other_id,
            platform="buzz",
            chat_id="council",
            thread_id="thread-b",
            notifier_profile="rivet-lean",
        )
    finally:
        conn.close()

    return {
        "board": "thread-controls",
        "specialist_id": specialist_id,
        "synthesis_id": synthesis_id,
        "other_id": other_id,
    }


def _source(thread_id):
    return SessionSource(
        platform=Platform("buzz"),
        chat_id="council",
        chat_type="group",
        thread_id=thread_id,
    )


@pytest.mark.asyncio
async def test_thread_task_lookup_is_exact(thread_job):
    mixin = GatewaySlashCommandsMixin()

    jobs = await mixin._kanban_tasks_for_source(_source("thread-a"), active_only=True)
    assert [job["id"] for job in jobs] == [thread_job["synthesis_id"]]
    assert jobs[0]["board"] == thread_job["board"]
    assert jobs[0]["assignee"] == "rivet-lean"

    assert await mixin._kanban_tasks_for_source(
        _source("unknown-thread"),
        active_only=True,
    ) == []


@pytest.mark.asyncio
async def test_stop_cancels_synthesis_and_private_parents_only(thread_job):
    mixin = GatewaySlashCommandsMixin()

    result = await mixin._cancel_current_thread_kanban_job(_source("thread-a"))

    assert result is not None
    assert result["task_id"] == thread_job["synthesis_id"]
    assert result["cancelled_task_ids"] == [
        thread_job["synthesis_id"],
        thread_job["specialist_id"],
    ]

    from hermes_cli import kanban_db as kb

    conn = kb.connect(board=thread_job["board"])
    try:
        synthesis = kb.get_task(conn, thread_job["synthesis_id"])
        specialist = kb.get_task(conn, thread_job["specialist_id"])
        other = kb.get_task(conn, thread_job["other_id"])
        assert synthesis is not None and synthesis.status == "archived"
        assert specialist is not None and specialist.status == "archived"
        assert other is not None and other.status != "archived"
    finally:
        conn.close()

    assert await mixin._kanban_tasks_for_source(
        _source("thread-a"),
        active_only=True,
    ) == []
