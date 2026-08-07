"""Deterministic room routing and durable thread ownership for Buzz.

This module is intentionally transport-only: it chooses which configured
Hermes profile owns an inbound room event. It does not ask a model to route,
and it does not perform specialist delegation.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import re
import sqlite3
import time
from typing import Any, Iterable, Mapping, Optional


_DEFAULT_TTL_SECONDS = 7 * 24 * 60 * 60


@dataclass(frozen=True)
class RouteDecision:
    """One deterministic disposition for one profile and one Buzz event."""

    should_dispatch: bool
    reason: str
    owners: tuple[str, ...]
    root_id: str
    thread_id: str
    parent_id: Optional[str] = None


@dataclass(frozen=True)
class ThreadOwner:
    owners: tuple[str, ...]
    root_id: str
    updated_at: float


def _alias_pattern(alias: str) -> re.Pattern[str]:
    words = [re.escape(part) for part in alias.strip().split() if part]
    body = r"\s+".join(words)
    return re.compile(rf"(?<![\w])@?{body}(?![\w])", re.IGNORECASE)


def _normalise_policy(raw: Mapping[str, Any]) -> dict[str, Any]:
    lead = str(raw.get("lead") or "").strip().lower()
    members_raw = raw.get("members") or {}
    members: dict[str, tuple[str, ...]] = {}
    if isinstance(members_raw, Mapping):
        for member, aliases_raw in members_raw.items():
            member_id = str(member).strip().lower()
            if not member_id:
                continue
            if isinstance(aliases_raw, str):
                aliases = [aliases_raw]
            elif isinstance(aliases_raw, Iterable):
                aliases = [str(value) for value in aliases_raw if str(value).strip()]
            else:
                aliases = []
            members[member_id] = tuple(dict.fromkeys([member_id, *aliases]))
    team_raw = raw.get("team_aliases") or []
    if isinstance(team_raw, str):
        team_aliases = [team_raw]
    elif isinstance(team_raw, Iterable):
        team_aliases = [str(value) for value in team_raw if str(value).strip()]
    else:
        team_aliases = []
    return {
        "lead": lead,
        "members": members,
        "team_aliases": tuple(dict.fromkeys(team_aliases)),
    }


class ThreadOwnerStore:
    """Small process-safe SQLite ledger shared by the Buzz profile gateways."""

    def __init__(self, path: str | Path, ttl_seconds: int = _DEFAULT_TTL_SECONDS):
        self.path = Path(path).expanduser()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.ttl_seconds = max(60, int(ttl_seconds))
        self._initialise()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.path), timeout=5.0)
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def _initialise(self) -> None:
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS thread_owners (
                    event_id TEXT PRIMARY KEY,
                    channel_id TEXT NOT NULL,
                    root_id TEXT NOT NULL,
                    owners_json TEXT NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_thread_owners_root "
                "ON thread_owners(channel_id, root_id)"
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS routing_decisions (
                    event_id TEXT NOT NULL,
                    channel_id TEXT NOT NULL,
                    identity TEXT NOT NULL,
                    should_dispatch INTEGER NOT NULL,
                    reason TEXT NOT NULL,
                    owners_json TEXT NOT NULL,
                    root_id TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (event_id, identity)
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_routing_decisions_created "
                "ON routing_decisions(created_at)"
            )

    def record_owner(
        self,
        *,
        event_id: str,
        channel_id: str,
        root_id: str,
        owners: Iterable[str],
        now: Optional[float] = None,
    ) -> None:
        timestamp = float(time.time() if now is None else now)
        owners_json = json.dumps(sorted(set(owners)), separators=(",", ":"))
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO thread_owners(event_id, channel_id, root_id, owners_json, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(event_id) DO UPDATE SET
                    channel_id=excluded.channel_id,
                    root_id=excluded.root_id,
                    owners_json=excluded.owners_json,
                    updated_at=excluded.updated_at
                """,
                (event_id, channel_id, root_id, owners_json, timestamp),
            )

    def resolve(self, event_id: Optional[str], *, now: Optional[float] = None) -> Optional[ThreadOwner]:
        if not event_id:
            return None
        timestamp = float(time.time() if now is None else now)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT owners_json, root_id, updated_at FROM thread_owners WHERE event_id = ?",
                (event_id,),
            ).fetchone()
        if row is None:
            return None
        owners_json, root_id, updated_at = row
        if timestamp - float(updated_at) > self.ttl_seconds:
            self.clear_root(str(root_id))
            return None
        try:
            values = json.loads(owners_json)
        except (TypeError, ValueError):
            return None
        owners = tuple(sorted(str(value) for value in values if str(value).strip()))
        return ThreadOwner(owners=owners, root_id=str(root_id), updated_at=float(updated_at))

    def clear_root(self, root_id: str) -> None:
        if not root_id:
            return
        with self._connect() as conn:
            conn.execute("DELETE FROM thread_owners WHERE root_id = ?", (root_id,))

    def record_decision(
        self,
        *,
        event_id: str,
        channel_id: str,
        identity: str,
        decision: RouteDecision,
        now: Optional[float] = None,
    ) -> None:
        timestamp = float(time.time() if now is None else now)
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO routing_decisions(
                    event_id, channel_id, identity, should_dispatch, reason,
                    owners_json, root_id, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_id, identity) DO UPDATE SET
                    should_dispatch=excluded.should_dispatch,
                    reason=excluded.reason,
                    owners_json=excluded.owners_json,
                    root_id=excluded.root_id,
                    created_at=excluded.created_at
                """,
                (
                    event_id,
                    channel_id,
                    identity,
                    int(decision.should_dispatch),
                    decision.reason,
                    json.dumps(decision.owners, separators=(",", ":")),
                    decision.root_id,
                    timestamp,
                ),
            )
            cutoff = timestamp - self.ttl_seconds
            conn.execute("DELETE FROM routing_decisions WHERE created_at < ?", (cutoff,))


class RoomRouter:
    """Resolve a policy room event to an exact set of profile owners."""

    def __init__(
        self,
        *,
        identity: str,
        room_policies: Mapping[str, Mapping[str, Any]],
        store: ThreadOwnerStore,
    ):
        self.identity = identity.strip().lower()
        self.store = store
        self.policies = {
            str(channel_id): _normalise_policy(raw)
            for channel_id, raw in room_policies.items()
            if isinstance(raw, Mapping)
        }

    def has_policy(self, channel_id: str) -> bool:
        return str(channel_id) in self.policies

    @staticmethod
    def _matches(content: str, aliases: Iterable[str]) -> bool:
        return any(_alias_pattern(alias).search(content) for alias in aliases if alias.strip())

    def _explicit_targets(self, policy: Mapping[str, Any], content: str) -> tuple[str, ...]:
        targets = [
            member
            for member, aliases in policy["members"].items()
            if self._matches(content, aliases)
        ]
        return tuple(sorted(set(targets)))

    def route(
        self,
        *,
        channel_id: str,
        event_id: str,
        content: str,
        parent_id: Optional[str] = None,
        tagged_root_id: Optional[str] = None,
        now: Optional[float] = None,
    ) -> RouteDecision:
        policy = self.policies[str(channel_id)]
        explicit = self._explicit_targets(policy, content)
        inherited = self.store.resolve(parent_id, now=now)
        root_id = (
            str(tagged_root_id)
            if tagged_root_id
            else inherited.root_id
            if inherited is not None
            else str(parent_id)
            if parent_id
            else str(event_id)
        )

        if explicit:
            owners = explicit
            reason = "explicit_target"
        elif self._matches(content, policy["team_aliases"]):
            owners = (policy["lead"],) if policy["lead"] else ()
            reason = "team_label_to_lead"
        elif inherited is not None and inherited.owners:
            owners = inherited.owners
            reason = "thread_owner"
        else:
            owners = (policy["lead"],) if policy["lead"] else ()
            reason = "room_lead"

        should_dispatch = self.identity in owners
        if not should_dispatch:
            reason = f"suppressed_{reason}"
        decision = RouteDecision(
            should_dispatch=should_dispatch,
            reason=reason,
            owners=tuple(sorted(set(owners))),
            root_id=root_id,
            thread_id=root_id,
            parent_id=parent_id,
        )

        command = content.lstrip().lower()
        if command.startswith("/new") or command.startswith("/reset"):
            self.store.clear_root(root_id)
        else:
            self.store.record_owner(
                event_id=event_id,
                channel_id=str(channel_id),
                root_id=root_id,
                owners=decision.owners,
                now=now,
            )
        self.store.record_decision(
            event_id=event_id,
            channel_id=str(channel_id),
            identity=self.identity,
            decision=decision,
            now=now,
        )
        return decision
