"""A platform plugin deny-listed in ``plugins.disabled`` while ``platforms.<name>.enabled`` is true
loads nowhere: the gate must warn (not DEBUG-skip), the adapter-unavailable status must name the
deny (not point at "plugin, dependencies, and credentials"), and ``platforms_denied_while_enabled``
must let doctor report it. Incident hm-dc96d95a-ced: three hours lost to an invisible contradiction.
"""

from __future__ import annotations

import logging

import pytest

from hermes_cli.config import load_config, save_config
from hermes_cli.plugins_discovery import (
    collect_directory_manifests,
    gate_manifest,
    platforms_denied_while_enabled,
)
from gateway.config import Platform
from gateway.run_adapters_recovery import _adapter_unavailable_message


@pytest.fixture
def home(tmp_path, monkeypatch):
    hermes_home = tmp_path / "hermes-home"
    (hermes_home / "plugins").mkdir(parents=True)
    (hermes_home / "config.yaml").write_text("plugins:\n  enabled: []\n  disabled: []\n", encoding="utf-8")
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))
    return hermes_home


def _wecom_manifest():
    return next(m for m in collect_directory_manifests() if m.name == "wecom-platform")


def _deny_wecom(home, enabled=None):
    """Write ``plugins.disabled: [platforms/wecom]`` plus (when given) the ``platforms.wecom`` section."""
    cfg = load_config()
    cfg["plugins"]["disabled"] = ["platforms/wecom"]
    if enabled is not None:
        cfg["platforms"] = {"wecom": {"enabled": enabled}}
    save_config(cfg)


def test_denied_enabled_platform_warns_with_the_deny_named(home):
    """``plugins.disabled`` vs ``platforms.wecom.enabled: true``: the gate keeps the deny (placeholder)
    but must fail loud at WARNING with both config keys in the message (#131974, incident hm-dc96d95a-ced).
    Platform plugins defer past the plugins.enabled allow-list, so the IN_BOTH_LISTS branch never sees this."""
    _deny_wecom(home, enabled=True)
    gate = gate_manifest(_wecom_manifest(), {"platforms/wecom"}, set())
    assert gate.action == "placeholder"
    assert gate.error is not None and "platforms.<name>.enabled is true" in gate.error
    assert gate.log[0] == logging.WARNING
    assert "plugins.disabled" in gate.log[1] and "enabled" in gate.log[1]


@pytest.mark.parametrize("enabled", [pytest.param(None, id="platforms-section-absent"),
                                     pytest.param(False, id="explicitly-disabled")])
def test_denied_platform_without_enabled_config_stays_a_quiet_debug_skip(home, enabled):
    """A plain deny with no contradicting ``platforms.<name>.enabled: true`` keeps the original
    behavior: DEBUG skip, generic error — an intentional off is nobody's incident."""
    _deny_wecom(home, enabled=enabled)
    gate = gate_manifest(_wecom_manifest(), {"platforms/wecom"}, set())
    assert gate.action == "placeholder"
    assert gate.error == "disabled via config"
    assert gate.log[0] == logging.DEBUG


def test_adapter_unavailable_message_names_the_deny_when_the_platform_is_contradicted(home):
    """The status text shared by startup and the reconnect watchers must point at plugins.disabled
    when the platform is deny-listed-and-enabled (the old "check the plugin, dependencies, and
    credentials" hint sent the operator the wrong way for hours)."""
    _deny_wecom(home, enabled=True)
    message = _adapter_unavailable_message(Platform.WECOM)
    assert "plugins.disabled" in message and "platforms.wecom.enabled" in message
    assert "Retrying in the background" in message  # the trailing retry note survives the branch


def test_adapter_unavailable_message_keeps_the_generic_hint_without_a_deny(home):
    """No deny entry: the message must not claim a plugins.disabled conflict."""
    _deny_wecom(home, enabled=True)
    cfg = load_config()
    cfg["plugins"]["disabled"] = []
    save_config(cfg)
    message = _adapter_unavailable_message(Platform.WECOM)
    assert "plugins.disabled" not in message
    assert "check the plugin, dependencies, and credentials" in message


def test_platforms_denied_while_enabled_lists_the_contradiction_for_doctor(home):
    """The doctor helper reports the platform leaf name under the contradiction and nothing on a clean
    config — judged by the loader's own discovery, so a deny spelling the gate also accepts (bare leaf)
    must be caught too."""
    assert platforms_denied_while_enabled() == []
    _deny_wecom(home, enabled=True)
    assert platforms_denied_while_enabled() == ["wecom"]
