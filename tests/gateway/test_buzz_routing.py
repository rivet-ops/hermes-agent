"""Deterministic Buzz room-routing tests."""

from pathlib import Path

from plugins.platforms.buzz.routing import RoomRouter, ThreadOwnerStore


COUNCIL = "council"
TRADING = "trading"


def _policies():
    members = {
        "rivet": ["Rivet"],
        "gordon": ["Gordon"],
        "sherlock": ["Sherlock"],
        "watson": ["Watson"],
        "mycroft": ["Mycroft"],
    }
    return {
        COUNCIL: {
            "lead": "rivet",
            "members": members,
            "team_aliases": ["Council", "Council of Elrond"],
        },
        TRADING: {
            "lead": "gordon",
            "members": members,
            "team_aliases": ["Trading Floor", "trading team"],
        },
    }


def _router(tmp_path: Path, identity: str, ttl_seconds: int = 3600) -> RoomRouter:
    return RoomRouter(
        identity=identity,
        room_policies=_policies(),
        store=ThreadOwnerStore(tmp_path / "routing.sqlite3", ttl_seconds=ttl_seconds),
    )


def test_council_ordinary_message_routes_only_rivet(tmp_path):
    rivet = _router(tmp_path, "rivet")
    sherlock = _router(tmp_path, "sherlock")
    first = rivet.route(channel_id=COUNCIL, event_id="e1", content="Can we review this?")
    second = sherlock.route(channel_id=COUNCIL, event_id="e1", content="Can we review this?")
    assert first.should_dispatch is True
    assert first.owners == ("rivet",)
    assert first.reason == "room_lead"
    assert second.should_dispatch is False
    assert second.reason == "suppressed_room_lead"


def test_council_direct_specialist_suppresses_lead(tmp_path):
    rivet = _router(tmp_path, "rivet")
    sherlock = _router(tmp_path, "sherlock")
    lead = rivet.route(channel_id=COUNCIL, event_id="e2", content="@Sherlock investigate")
    specialist = sherlock.route(channel_id=COUNCIL, event_id="e2", content="@Sherlock investigate")
    assert lead.should_dispatch is False
    assert lead.owners == ("sherlock",)
    assert specialist.should_dispatch is True
    assert specialist.reason == "explicit_target"


def test_explicit_two_target_message_routes_only_two_targets(tmp_path):
    rivet = _router(tmp_path, "rivet")
    sherlock = _router(tmp_path, "sherlock")
    watson = _router(tmp_path, "watson")
    text = "@Rivet and @Sherlock, compare notes"
    assert rivet.route(channel_id=COUNCIL, event_id="e3", content=text).should_dispatch
    assert sherlock.route(channel_id=COUNCIL, event_id="e3", content=text).should_dispatch
    watson_decision = watson.route(channel_id=COUNCIL, event_id="e3", content=text)
    assert not watson_decision.should_dispatch
    assert watson_decision.owners == ("rivet", "sherlock")


def test_team_label_routes_to_room_lead_not_fanout(tmp_path):
    rivet = _router(tmp_path, "rivet")
    mycroft = _router(tmp_path, "mycroft")
    lead = rivet.route(
        channel_id=COUNCIL,
        event_id="e4",
        content="Council of Elrond, assess the failure",
    )
    specialist = mycroft.route(
        channel_id=COUNCIL,
        event_id="e4",
        content="Council of Elrond, assess the failure",
    )
    assert lead.should_dispatch
    assert lead.reason == "team_label_to_lead"
    assert not specialist.should_dispatch
    assert specialist.reason == "suppressed_team_label_to_lead"


def test_trading_ordinary_message_routes_only_gordon(tmp_path):
    gordon = _router(tmp_path, "gordon")
    watson = _router(tmp_path, "watson")
    assert gordon.route(channel_id=TRADING, event_id="t1", content="Review this setup").should_dispatch
    suppressed = watson.route(channel_id=TRADING, event_id="t1", content="Review this setup")
    assert not suppressed.should_dispatch
    assert suppressed.owners == ("gordon",)


def test_thread_reply_inherits_owner_across_store_instances(tmp_path):
    sherlock = _router(tmp_path, "sherlock")
    root = sherlock.route(
        channel_id=COUNCIL,
        event_id="root",
        content="@Sherlock investigate",
    )
    assert root.should_dispatch

    # New router/store instance simulates another process or a gateway restart.
    restarted = _router(tmp_path, "sherlock")
    follow_up = restarted.route(
        channel_id=COUNCIL,
        event_id="reply-1",
        content="What did you find?",
        parent_id="root",
    )
    rivet = _router(tmp_path, "rivet").route(
        channel_id=COUNCIL,
        event_id="reply-1",
        content="What did you find?",
        parent_id="root",
    )
    assert follow_up.should_dispatch
    assert follow_up.reason == "thread_owner"
    assert follow_up.thread_id == "root"
    assert not rivet.should_dispatch
    assert rivet.reason == "suppressed_thread_owner"


def test_explicit_mention_transfers_thread_owner(tmp_path):
    sherlock = _router(tmp_path, "sherlock")
    sherlock.route(channel_id=COUNCIL, event_id="root", content="@Sherlock investigate")
    transfer = _router(tmp_path, "watson").route(
        channel_id=COUNCIL,
        event_id="reply-transfer",
        content="@Watson take implementation from here",
        parent_id="root",
    )
    follow_up = _router(tmp_path, "watson").route(
        channel_id=COUNCIL,
        event_id="reply-2",
        content="Continue",
        parent_id="reply-transfer",
    )
    assert transfer.should_dispatch
    assert transfer.owners == ("watson",)
    assert follow_up.should_dispatch
    assert follow_up.reason == "thread_owner"
    assert follow_up.root_id == "root"


def test_new_clears_thread_owner_for_follow_up(tmp_path):
    sherlock = _router(tmp_path, "sherlock")
    sherlock.route(channel_id=COUNCIL, event_id="root", content="@Sherlock investigate")
    reset = sherlock.route(
        channel_id=COUNCIL,
        event_id="reset",
        content="/new",
        parent_id="root",
    )
    assert reset.should_dispatch
    next_decision = _router(tmp_path, "rivet").route(
        channel_id=COUNCIL,
        event_id="after-reset",
        content="Fresh topic",
        parent_id="reset",
    )
    assert next_decision.should_dispatch
    assert next_decision.reason == "room_lead"


def test_expired_owner_falls_back_to_lead(tmp_path):
    store = ThreadOwnerStore(tmp_path / "routing.sqlite3", ttl_seconds=60)
    sherlock = RoomRouter(identity="sherlock", room_policies=_policies(), store=store)
    sherlock.route(
        channel_id=COUNCIL,
        event_id="old-root",
        content="@Sherlock investigate",
        now=100.0,
    )
    rivet = RoomRouter(identity="rivet", room_policies=_policies(), store=store)
    decision = rivet.route(
        channel_id=COUNCIL,
        event_id="late-reply",
        content="Anyone there?",
        parent_id="old-root",
        now=1000.0,
    )
    assert decision.should_dispatch
    assert decision.reason == "room_lead"


def test_routing_decision_is_persisted_for_audit(tmp_path):
    router = _router(tmp_path, "mycroft")
    decision = router.route(channel_id=COUNCIL, event_id="audit", content="Ordinary request")
    assert not decision.should_dispatch
    with router.store._connect() as conn:
        row = conn.execute(
            "SELECT should_dispatch, reason, owners_json FROM routing_decisions "
            "WHERE event_id = ? AND identity = ?",
            ("audit", "mycroft"),
        ).fetchone()
    assert row == (0, "suppressed_room_lead", '["rivet"]')
