"""Bundled plugin enable/disable is a pure selection change: no venv rebuild, no network.

Incident (docs/incident-20261215-hm-dc96d95a-ced-wecom-disconnect.md): in an offline pod,
``hermes plugins enable wecom-platform`` drove pm into a full venv rebuild — uv fetched
``tomli-w`` from files.pythonhosted.org, the egress policy refused it, and the command died
after retries. A bundled platform plugin installs no packages and its code already ships in
the application tree, so enabling it must never depend on the network:

- a bundled metadata-only member's tree must not stamp the venv (``_member_inputs`` prunes
  it), so an image upgrade that touches bundled plugin sources does not turn the next
  selection change into a download;
- when a selection-only change still fails to build (offline, cold uv cache), the operator
  gets the honest hand-edit guidance — config untouched, failure re-raised, nothing faked.

Runs the real ``pm.install.sync_venv`` transaction and the real ``hermes_cli.plugins_cmd``
commands against a fake core tree + temp HERMES_HOME (the ``admission_env`` convention from
``tests/pm/test_plugin_survival_contract.py``), with the lazy-install policy disabled
(``HERMES_DISABLE_LAZY_INSTALLS=1`` — the image's offline policy face).
"""

from __future__ import annotations

import importlib
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

CORE_PYPROJECT = (
    "[project]\n"
    'name = "fake-core"\n'
    'version = "0.1.0"\n'
    'requires-python = ">=3.11"\n'
    "dependencies = []\n"
)


def _write_bundled_platform(core: Path) -> Path:
    """The shipped tree's ``plugins/platforms/wecom`` — manifest-only, installs nothing."""
    bundled = core / "plugins" / "platforms" / "wecom"
    bundled.mkdir(parents=True)
    (bundled / "plugin.yaml").write_text("name: wecom-platform\nversion: '1.0'\n", encoding="utf-8")
    (bundled / "__init__.py").write_text("def register(ctx):\n    pass\n", encoding="utf-8")
    return bundled


@pytest.fixture
def offline_env(tmp_path, monkeypatch):
    """Fake core repo + temp HERMES_HOME so the REAL pm transaction (lock, receipts, config
    publication) runs entirely under tmp — production paths, temp homes, no worker process."""
    core = tmp_path / "core"
    core.mkdir()
    (core / "pyproject.toml").write_text(CORE_PYPROJECT, encoding="utf-8")
    # the venv package's stamp digest reads core/uv.lock — produce a real one (no deps: offline)
    subprocess.run([shutil.which("uv"), "lock"], cwd=core, check=True, capture_output=True, text=True,
                   timeout=120)
    bundled = _write_bundled_platform(core)

    home = tmp_path / "hermes-home"
    (home / "plugins").mkdir(parents=True)
    (home / "config.yaml").write_text("plugins:\n  enabled: []\n  disabled: []\n", encoding="utf-8")

    import pm.paths
    import pm.workspace as ws

    ensure = importlib.import_module("pm.install")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_BUNDLED_PLUGINS", str(core / "plugins"))
    monkeypatch.setenv("HERMES_DISABLE_LAZY_INSTALLS", "1")
    monkeypatch.setenv("HERMES_RUNTIME_DIR", str(tmp_path / "tools"))
    monkeypatch.setattr(pm.paths, "repo_root", lambda: core)
    monkeypatch.setattr(ws.paths, "repo_root", lambda: core)

    def in_process_sync(*args, project_root=None, **kwargs):
        assert project_root is None or Path(project_root).resolve() == core.resolve()
        return ensure.sync_venv(*args, **kwargs)

    monkeypatch.setattr("pm.client.sync_venv", in_process_sync)
    monkeypatch.setattr("pm._uv._toolchain", lambda **kwargs: (Path(shutil.which("uv")), Path(sys.executable)))
    return tmp_path, home, core, bundled


def _refuse_apply(monkeypatch):
    """Any venv rebuild (the only path that reaches uv/network for the selection) is a test failure."""
    from pm.packages import Venv

    def no_apply(self, *args, **kwargs):
        raise AssertionError("bundled plugin selection must not rebuild the venv (package.apply ran)")

    monkeypatch.setattr(Venv, "apply", no_apply)


def _drift_recorded_stamp(core: Path) -> None:
    """Rewrite the recorded venv stamp: simulates the pre-fix drift between what an image
    recorded and what the next selection computes, so the sync must attempt a rebuild."""
    import json

    from pm import paths

    facts_file = paths.runtime_facts_path()
    fact = json.loads(facts_file.read_text(encoding="utf-8-sig"))
    fact["packages"]["venv"]["stamp"] = "0" * 64
    facts_file.write_text(json.dumps(fact), encoding="utf-8")


def test_enable_bundled_platform_is_a_pure_selection_change(offline_env, monkeypatch):
    """Clean home + offline policy face: `plugins enable wecom-platform` succeeds, writes the
    selection, and never rebuilds the venv (apply == network) nor engages the worker transport."""
    _tmp_path, _home, _core, _bundled = offline_env
    from hermes_cli import plugins_cmd
    from hermes_cli.config import load_config

    ensure = importlib.import_module("pm.install")
    ensure.sync_venv(explicit=True)  # the image's initial recorded generation
    _refuse_apply(monkeypatch)
    import pm.client as pm_client

    def no_worker(*args, **kwargs):
        raise AssertionError("worker transport engaged for a bundled selection change")

    monkeypatch.setattr(pm_client, "_request", no_worker)

    plugins_cmd.cmd_enable("wecom-platform")

    plugins = load_config().get("plugins") or {}
    enabled, disabled = set(plugins.get("enabled") or ()), set(plugins.get("disabled") or ())
    assert "platforms/wecom" in enabled
    assert "platforms/wecom" not in disabled


def test_selection_only_sync_publishes_without_rebuild(offline_env, monkeypatch):
    """The recorded initial stamp meets the bundled enable at `current`: pm publishes the config
    change (receipt says so) without ever building (``_runtime_state_matches`` chain)."""
    _tmp_path, home, _core, _bundled = offline_env
    from pm import receipt
    from pm.plugin_inputs import Selection

    ensure = importlib.import_module("pm.install")
    ensure.sync_venv(explicit=True)  # 镜像初装记录：bundled 树在盘上、不在成员里
    _refuse_apply(monkeypatch)

    selection = Selection({"home": str(home), "enabled": ["platforms/wecom"], "disabled": []})
    ensure.sync_venv(explicit=True, plugins=selection)

    latest = receipt.latest()
    assert latest is not None and latest.get("outcome") == "ok"
    assert latest.get("venv_rebuild") == {"ok": False, "reason": "already in sync"}
    config = (home / "config.yaml").read_text(encoding="utf-8")
    assert "platforms/wecom" in config


def test_bundled_tree_never_drifts_the_stamp_user_tree_still_does(offline_env):
    """Stamp pure-function contract: a bundled metadata-only member is pruned from the stamp
    (its tree can change with an image upgrade without moving the stamp); a user-installed
    tree (home/plugins) still counts — it may declare third-party deps and must rebuild."""
    _tmp_path, home, core, bundled = offline_env
    from pm.packages import Venv
    from pm.plugin_inputs import Members

    ensure = importlib.import_module("pm.install")
    user = home / "plugins" / "zzuser"
    user.mkdir(parents=True)
    (user / "plugin.yaml").write_text("name: zzuser\nversion: '1.0'\npython_dependencies: ['zz-dep==1.0']\n",
                                      encoding="utf-8")

    venv = Venv(core)
    base = venv.expected_stamp(["all"], plugin_dirs=[])

    # A bundled member passed as a member input (as a build/eviction caller might) does not move it.
    inputs = ensure._member_inputs(Members([bundled]))
    assert venv.expected_stamp(["all"], **inputs) == base
    # …and a bundled tree content change (image upgrade) moves it no more than enabling it did.
    (bundled / "adapter.py").write_text("# drifted image upgrade\n", encoding="utf-8")
    assert venv.expected_stamp(["all"], **ensure._member_inputs(Members([bundled]))) == base

    # A user-installed tree still stamps the environment, so its changes still force a rebuild.
    with_user = venv.expected_stamp(["all"], **ensure._member_inputs(Members([user])))
    assert with_user != base
    (user / "plugin.yaml").write_text("name: zzuser\nversion: '1.0'\npython_dependencies: ['zz-dep==2.0']\n",
                                      encoding="utf-8")
    assert venv.expected_stamp(["all"], **ensure._member_inputs(Members([user]))) != with_user


def test_offline_selection_failure_advises_hand_edit_and_refuses(offline_env, monkeypatch, capsys):
    """A selection-only change whose build died on the network re-raises honestly: config stays
    untouched, the receipt records the warning, and stderr carries the hand-edit guidance."""
    _tmp_path, home, core, _bundled = offline_env
    from pm import receipt
    from pm.package import InstallError
    from pm.packages import Venv
    from pm.plugin_inputs import Selection

    ensure = importlib.import_module("pm.install")
    ensure.sync_venv(explicit=True)
    _drift_recorded_stamp(core)  # the pre-fix world: a recorded stamp the new selection cannot meet

    def dead_apply(self, extras, **kwargs):
        raise InstallError("venv", "tunnel error: fetch of tomli-w==1.2.0 from files.pythonhosted.org "
                           "refused by egress policy", "retry once network is available")

    monkeypatch.setattr(Venv, "apply", dead_apply)
    selection = Selection({"home": str(home), "enabled": ["platforms/wecom"], "disabled": []})
    with pytest.raises(InstallError):
        ensure.sync_venv(explicit=True, plugins=selection)

    err = capsys.readouterr().err
    assert "config.yaml" in err and "atomic_roundtrip_yaml_update" in err
    latest = receipt.latest()
    assert any("selection" in warning.get("message", "") for warning in latest.get("warnings", []))
    # Honest fallback: nothing was published.
    assert "platforms/wecom" not in (home / "config.yaml").read_text(encoding="utf-8")


def test_guidance_stays_silent_for_non_network_build_failures(offline_env, capsys):
    """The offline advice is for download-refusal failures only; a plain resolver failure keeps
    its own message (no second, misleading hint)."""
    _tmp_path, home, _core, _bundled = offline_env
    from pm import receipt
    from pm.package import InstallError
    from pm.plugin_inputs import Selection

    ensure = importlib.import_module("pm.install")
    ensure.sync_venv(explicit=True)
    capsys.readouterr()  # drop the initial sync's progress chatter

    failure = InstallError("venv", "no version of example-dep satisfies the pinned set", "check pins")
    ensure._advise_offline_selection_publication(
        Selection({"home": str(home), "enabled": ["platforms/wecom"], "disabled": []}), None, failure)

    assert "atomic_roundtrip_yaml_update" not in capsys.readouterr().err
    latest = receipt.latest()
    assert not any("selection" in warning.get("message", "") for warning in latest.get("warnings", []))
