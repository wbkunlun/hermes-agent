"""Regression: a socket-only plugin platform must bind through the default table.

Background: the digital-employee platform (a credential-less HTTP plugin adapter) reached the
gateway through the primary handler but ``session_ingress_context._binding`` raised
``AuthorityRefusal('not_found')`` on every message when the strict ``owner == profile`` +
uniqueness lookup refused — e.g. a stale profile-map mirror of the same instance breaks the
``sum(item is adapter ...) == 1`` guard. The module's own connector comment documents the intent
("binds by platform + owning profile rather than being refused as not_found"), but the guard sat
above that fallback.

The fix: when the strict lookup fails and the DEFAULT table (candidates[0], the None-owned
registry the primary handler serves) holds a credential-less instance, bind there instead of
refusing. Credential-bearing platforms keep the strict guard, a platform with no default-table
registration stays refused (ambiguous owner), and every refusal now logs the registry hits so a
production recurrence is one line, not a bare traceback.
"""
import weakref
from pathlib import Path

import pytest

from gateway.config import GatewayConfig, Platform
from gateway.platforms.event import MessageEvent, MessageType
from gateway.run import GatewayRunner
from gateway.run_runtime import initialize_gateway_runtime
from gateway.runtime_ownership import process_ownership
from gateway.session import SessionSource
from gateway.session_ingress_context import (
    capture_provenance, native_callback, register_transport_home)

from persistence.core.errors import AuthorityRefusal
from persistence_assembly import close_stores_under

DE = Platform("digital_employee")


class _FakeAdapter:
    """Weakref-able stand-in for a live platform adapter (SimpleNamespace cannot weakref)."""


def _reserve_homes(tmp_path, monkeypatch, names=("guest",)):
    root = tmp_path / ".hermes"
    root.mkdir(mode=0o700)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(root))
    homes = [("default", root)]
    for name in names:
        home = root / "profiles" / name
        home.mkdir(parents=True, mode=0o700)
        (home / "config.yaml").write_text("{}")
        homes.append((name, home))
    return root, homes


def _runner(root, homes):
    config = GatewayConfig()
    config.multiplex_profiles = True
    config._runtime_profile_homes = tuple(homes)
    config.profile_routes = []
    return GatewayRunner(config)


async def _capture(tmp_path, monkeypatch, *, mirror_into_profile=None, adapter_token=None):
    """Admit one digital-employee message the way the primary handler does.

    ``mirror_into_profile`` simulates the stale profile-map mirror: the SAME adapter instance
    additionally registered under a named profile's map (which breaks the uniqueness guard).
    """
    root, homes = _reserve_homes(tmp_path, monkeypatch)
    runner = _runner(root, homes)
    process_ownership.reserve([home for _, home in homes])
    try:
        await initialize_gateway_runtime(runner)
        register_transport_home(runner, None, root)
        adapter = _FakeAdapter()
        if adapter_token:
            adapter.token = adapter_token
        runner.adapters = {DE: adapter}
        if mirror_into_profile:
            runner._profile_adapters = {mirror_into_profile: {DE: adapter}}

        source = SessionSource(
            platform=DE, chat_id="conv-1", chat_type="dm",
            user_id="u1", user_name="u1")
        source._transport_adapter_ref = weakref.ref(adapter)

        event = MessageEvent(
            text="hello", message_type=MessageType.TEXT, source=source, message_id="probe-msg")
        with native_callback(runner, event, root, None):
            try:
                provenance = capture_provenance(runner, event)
            except AuthorityRefusal as exc:
                return exc.reason
        return provenance
    finally:
        for authority in list(getattr(runner, "session_authorities", []) or []):
            close_stores_under(authority.persistence.scope.profile_dir)
        for _, home in homes:
            process_ownership.release(home)


@pytest.mark.asyncio
async def test_clean_default_registration_still_binds(tmp_path, monkeypatch):
    """Baseline: a single default-table registration binds as before (no behaviour change)."""
    provenance = await _capture(tmp_path, monkeypatch)
    assert isinstance(provenance, dict)
    assert provenance["platform"] == "digital_employee"
    assert provenance["transport_home"] == str(Path(provenance["transport_home"]))


@pytest.mark.asyncio
async def test_stale_profile_mirror_breaking_uniqueness_now_binds(tmp_path, monkeypatch):
    """The fix: same instance mirrored into a profile map — bound via the default table, not refused."""
    provenance = await _capture(tmp_path, monkeypatch, mirror_into_profile="guest")
    assert isinstance(provenance, dict), "socket-only platform must not be refused as not_found"
    assert provenance["platform"] == "digital_employee"
    assert provenance["connector"].startswith("adapter:digital_employee")


@pytest.mark.asyncio
async def test_manifest_name_member_registration_binds_via_name_normalization(tmp_path, monkeypatch):
    """DPMS 569964 现场形态：装配循环以 manifest 名（kebab）的 Platform 成员入主表，而
    source.platform 是目录名（snake）成员——同一插件的两个 Platform 键。归一双查必须命中。"""
    root, homes = _reserve_homes(tmp_path, monkeypatch)
    runner = _runner(root, homes)
    process_ownership.reserve([home for _, home in homes])
    try:
        await initialize_gateway_runtime(runner)
        register_transport_home(runner, None, root)
        adapter = _FakeAdapter()
        # 生产现场：装配 mint 了 kebab 伪成员当主表键（独立于 snake 成员）
        kebab_member = Platform._add_pseudo_member("digital-employee")
        runner.adapters = {kebab_member: adapter}

        source = SessionSource(
            platform=DE, chat_id="conv-1", chat_type="dm", user_id="u1", user_name="u1")
        source._transport_adapter_ref = weakref.ref(adapter)
        event = MessageEvent(
            text="hello", message_type=MessageType.TEXT, source=source, message_id="probe-msg")
        with native_callback(runner, event, root, None):
            provenance = capture_provenance(runner, event)
        assert isinstance(provenance, dict), "name-normalized binding must not be refused"
        assert provenance["platform"] == "digital_employee"
    finally:
        for authority in list(getattr(runner, "session_authorities", []) or []):
            close_stores_under(authority.persistence.scope.profile_dir)
        for _, home in homes:
            process_ownership.release(home)


@pytest.mark.asyncio
async def test_credential_platform_keeps_the_strict_guard(tmp_path, monkeypatch):
    """A credential-bearing platform keeps owner==profile + uniqueness — no fallback."""
    code = await _capture(tmp_path, monkeypatch, mirror_into_profile="guest",
                          adapter_token="tok-123")
    assert code == "not_found"


@pytest.mark.asyncio
async def test_no_default_registration_stays_refused(tmp_path, monkeypatch):
    """Named-profile-only registration with no default-table slot stays refused (ambiguous)."""
    root, homes = _reserve_homes(tmp_path, monkeypatch)
    runner = _runner(root, homes)
    process_ownership.reserve([home for _, home in homes])
    try:
        await initialize_gateway_runtime(runner)
        register_transport_home(runner, None, root)
        adapter = _FakeAdapter()
        runner.adapters = {}
        runner._profile_adapters = {"guest": {DE: adapter}}

        source = SessionSource(
            platform=DE, chat_id="conv-1", chat_type="dm", user_id="u1", user_name="u1")
        source._transport_adapter_ref = weakref.ref(adapter)
        event = MessageEvent(
            text="hello", message_type=MessageType.TEXT, source=source, message_id="probe-msg")
        with native_callback(runner, event, root, None):
            with pytest.raises(AuthorityRefusal) as excinfo:
                capture_provenance(runner, event)
        assert excinfo.value.reason == "not_found"
    finally:
        for authority in list(getattr(runner, "session_authorities", []) or []):
            close_stores_under(authority.persistence.scope.profile_dir)
        for _, home in homes:
            process_ownership.release(home)
