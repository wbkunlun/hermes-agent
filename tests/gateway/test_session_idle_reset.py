"""FORK(idle_reset): ``gateway.idle_reset_minutes`` — idle conversations reset on the next inbound.

Upstream removed time-triggered conversation rotation (1d5d059410, "time never does"); the
fork restores an opt-in idle reset behind ``GatewayConfig.idle_reset_minutes`` (production
seeds 1440 via docker/fork-defaults.py). Covers:

- after the idle window, the first ``get_or_create_session`` starts a FRESH session and the
  prior row is ended with ``end_reason="idle"`` (a BOUNDARY reason, never auto-reopened);
- within the window the conversation continues unchanged;
- default (0 = off) never resets, even after weeks of idleness (the upstream invariant
  ``test_session_time_persistence`` must keep passing untouched);
- mid-turn markers, resume-pending and background processes keep the lane pinned;
- explicit suspension still wins over the idle verdict;
- the successor entry carries ``prev_session_id`` / ``was_auto_reset`` so the model note +
  continuity hint + user notice fire exactly once;
- ``build_channel_continuity_note`` emits for EVERY platform on an idle reset;
- the auto-reset user notice goes out for idle resets (fork copy, once) and the suspended
  copy is unchanged.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from gateway.config import GatewayConfig, Platform
from gateway.session import (
    SessionEntry,
    SessionSource,
    SessionStore,
    build_channel_continuity_note,
)
from tests.fixtures.storage_read import session_row


@pytest.fixture()
def _isolated_db(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    return tmp_path


def _source(platform=Platform.TELEGRAM, chat_id="idle-1"):
    return SessionSource(platform=platform, chat_id=chat_id, chat_type="dm", user_id="u1")


def _store(tmp_path, idle_minutes=0, has_active_processes_fn=None):
    config = GatewayConfig()
    config.idle_reset_minutes = idle_minutes
    return SessionStore(
        sessions_dir=tmp_path / "sessions", config=config,
        has_active_processes_fn=has_active_processes_fn,
    )


def _make_idle(store, source, *, minutes=5):
    """Create a session and age its user-activity clock past the window."""
    entry = store.get_or_create_session(source)
    entry.updated_at = datetime.now() - timedelta(minutes=minutes)
    store._save()
    return entry


class TestIdleResetRouting:
    def test_idle_lane_resets_after_window(self, _isolated_db, tmp_path):
        store = _store(tmp_path, idle_minutes=1)
        source = _source()
        old = _make_idle(store, source)

        fresh = store.get_or_create_session(source)

        assert fresh.session_id != old.session_id
        assert fresh.was_auto_reset is True
        assert fresh.auto_reset_reason == "idle"
        assert fresh.prev_session_id == old.session_id
        assert session_row(store.persistence, old.session_id)["end_reason"] == "idle"

    def test_within_window_conversation_continues(self, _isolated_db, tmp_path):
        store = _store(tmp_path, idle_minutes=1440)  # 24h window
        source = _source()
        old = store.get_or_create_session(source)
        old.updated_at = datetime.now() - timedelta(minutes=10)
        store._save()

        again = store.get_or_create_session(source)

        assert again.session_id == old.session_id
        assert session_row(store.persistence, old.session_id)["end_reason"] is None

    def test_default_off_never_resets(self, _isolated_db, tmp_path):
        store = _store(tmp_path)  # idle_reset_minutes=0 (default)
        source = _source()
        old = _make_idle(store, source, minutes=21 * 24 * 60)

        again = store.get_or_create_session(source)

        assert again.session_id == old.session_id
        assert session_row(store.persistence, old.session_id)["end_reason"] is None

    def test_active_turn_blocks_reset(self, _isolated_db, tmp_path):
        store = _store(tmp_path, idle_minutes=1)
        source = _source()
        old = _make_idle(store, source)
        old.active_turn_token = "tok"
        store._save()

        again = store.get_or_create_session(source)

        assert again.session_id == old.session_id

    def test_resume_pending_blocks_reset(self, _isolated_db, tmp_path):
        store = _store(tmp_path, idle_minutes=1)
        source = _source()
        old = _make_idle(store, source)
        old.resume_pending = True
        store._save()

        again = store.get_or_create_session(source)

        assert again.session_id == old.session_id

    def test_background_processes_block_reset(self, _isolated_db, tmp_path):
        store = _store(tmp_path, idle_minutes=1, has_active_processes_fn=lambda key: True)
        source = _source()
        old = _make_idle(store, source)

        again = store.get_or_create_session(source)

        assert again.session_id == old.session_id

    def test_explicit_suspension_wins_over_idle(self, _isolated_db, tmp_path):
        store = _store(tmp_path, idle_minutes=1)
        source = _source()
        old = _make_idle(store, source)
        old.suspended = True
        store._save()

        fresh = store.get_or_create_session(source)

        assert fresh.session_id != old.session_id
        assert fresh.auto_reset_reason == "suspended"
        assert session_row(store.persistence, old.session_id)["end_reason"] == "suspended"


# ---------------------------------------------------------------------------
# Continuity note: idle resets emit on EVERY platform
# ---------------------------------------------------------------------------

def _reset_entry(platform, reason):
    return SessionEntry(
        session_key="k",
        session_id="20260101_010000_def",
        created_at=datetime.now(),
        updated_at=datetime.now(),
        platform=platform,
        was_auto_reset=True,
        auto_reset_reason=reason,
        reset_had_activity=True,
        prev_session_id="20260101_000000_abc",
    )


class TestIdleContinuityNote:
    @pytest.mark.parametrize("platform", [Platform.WECOM, Platform.TELEGRAM, Platform.WHATSAPP, Platform.SLACK])
    def test_idle_note_emits_for_every_platform(self, platform):
        entry = _reset_entry(platform, "idle")
        source = SessionSource(platform=platform, chat_id="C1", chat_type="dm", user_id="U1")
        note = build_channel_continuity_note(entry, source)
        assert note is not None
        assert "session_search" in note
        assert entry.prev_session_id in note

    def test_suspended_note_still_gated_to_slack_discord(self):
        # Upstream behavior for the historical auto-reset surfaces is untouched.
        entry = _reset_entry(Platform.TELEGRAM, "suspended")
        source = SessionSource(platform=Platform.TELEGRAM, chat_id="C1", chat_type="dm", user_id="U1")
        assert build_channel_continuity_note(entry, source) is None

    def test_idle_note_needs_activity_and_prev(self):
        entry = _reset_entry(Platform.WECOM, "idle")
        entry.reset_had_activity = False
        source = SessionSource(platform=Platform.WECOM, chat_id="C1", chat_type="dm", user_id="U1")
        assert build_channel_continuity_note(entry, source) is None
        entry = _reset_entry(Platform.WECOM, "idle")
        entry.prev_session_id = None
        assert build_channel_continuity_note(entry, source) is None


# ---------------------------------------------------------------------------
# User-visible notice: idle reset tells the chat (fork copy), exactly once
# ---------------------------------------------------------------------------

class _FakeAdapter:
    def __init__(self):
        self.sent = []

    async def send(self, chat_id, text, metadata=None):
        self.sent.append((chat_id, text, metadata))


def _notice_entry(reason):
    now = datetime.now()
    return SessionEntry(
        session_key="agent:main:telegram:dm:idle-1",
        session_id="20260101_010000_def",
        created_at=now,
        updated_at=now,
        platform=Platform.TELEGRAM,
        was_auto_reset=True,
        auto_reset_reason=reason,
        reset_had_activity=True,
        prev_session_id="20260101_000000_abc",
    )


def _notice_runner(adapter):
    # Bare-runner shape (same trick the ingress-hook tests use): only the collaborators
    # _hmwa_deliver_auto_reset_notice touches are provided.
    return SimpleNamespace(
        _delivery_adapter_for=lambda source: adapter,
        _thread_metadata_for_source=lambda source: {"thread_id": None},
        _reset_notice_session_info=lambda source: None,
    )


class TestIdleResetNotice:
    def test_idle_notice_sent_once(self, _isolated_db):
        from gateway.run import GatewayRunner, _AUTO_RESET_CONTEXT_NOTES

        adapter = _FakeAdapter()
        runner = _notice_runner(adapter)
        entry = _notice_entry("idle")
        source = _source()
        notes = []

        asyncio.run(GatewayRunner._hmwa_deliver_auto_reset_notice(runner, entry, source, notes))

        # Model note: the idle entry plus the continuity pointer, consumed exactly once.
        assert len(notes) == 1
        assert _AUTO_RESET_CONTEXT_NOTES["idle"] in notes[0]
        assert entry.prev_session_id in notes[0]
        # User notice: the fork copy went out once, then the reason was cleared.
        assert len(adapter.sent) == 1
        chat_id, text, _metadata = adapter.sent[0]
        assert chat_id == source.chat_id
        assert "闲置" in text
        assert entry.auto_reset_reason is None

    def test_suspended_notice_path_unchanged(self, _isolated_db):
        from agent.i18n import t
        from gateway.run import GatewayRunner, _AUTO_RESET_CONTEXT_NOTES

        adapter = _FakeAdapter()
        runner = _notice_runner(adapter)
        entry = _notice_entry("suspended")
        source = _source()
        notes = []

        asyncio.run(GatewayRunner._hmwa_deliver_auto_reset_notice(runner, entry, source, notes))

        assert len(adapter.sent) == 1
        assert adapter.sent[0][1] == t("gateway.session.auto_reset_notice")
        assert _AUTO_RESET_CONTEXT_NOTES["suspended"] in notes[0]
        assert entry.auto_reset_reason is None
