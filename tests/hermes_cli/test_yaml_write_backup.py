"""Rewrites through the utils round-trip writer roll a ``pre-write`` backup of config.yaml first."""
from pathlib import Path

import pytest

from hermes_cli.config_backups import list_config_backups
from utils.files import atomic_roundtrip_yaml_update


@pytest.fixture
def home(tmp_path: Path, monkeypatch) -> Path:
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    return tmp_path


def _stamps(monkeypatch, count: int) -> None:
    stamps = iter(f"2026010100{c:04d}" for c in range(count))
    monkeypatch.setattr("hermes_cli.config_backups.time.strftime", lambda _fmt: next(stamps))


def test_first_changing_write_backs_up_previous_bytes(home: Path, monkeypatch):
    _stamps(monkeypatch, 10)
    cfg = home / "config.yaml"
    cfg.write_text("model: a\n")

    atomic_roundtrip_yaml_update(cfg, "platforms.wecom.enabled", True)

    backups = list_config_backups(cfg, "pre-write")
    assert len(backups) == 1
    assert backups[0].read_text() == "model: a\n"


def test_idempotent_rewrite_archives_nothing(home: Path, monkeypatch):
    _stamps(monkeypatch, 10)
    cfg = home / "config.yaml"
    cfg.write_text("model: a\n")
    atomic_roundtrip_yaml_update(cfg, "platforms.wecom.enabled", True)
    assert len(list_config_backups(cfg, "pre-write")) == 1

    atomic_roundtrip_yaml_update(cfg, "platforms.wecom.enabled", True)

    assert len(list_config_backups(cfg, "pre-write")) == 1


def test_ring_rotates_to_backup_config_keep_cap(home: Path, monkeypatch):
    _stamps(monkeypatch, 20)
    cfg = home / "config.yaml"
    cfg.write_text("model: a\n")
    for i in range(6):
        atomic_roundtrip_yaml_update(cfg, "model.default", f"m{i}")

    kept = list_config_backups(cfg, "pre-write")
    assert len(kept) == 5  # backup_config's default keep
    assert "m4" in kept[0].read_text() and "m5" not in kept[0].read_text()  # newest = bytes before the last write
    assert "m5" in cfg.read_text()
