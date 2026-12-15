"""Gateway startup logs a config.yaml content fingerprint (compare against ``pre-write`` backups)."""
import hashlib
import logging
import re
from types import SimpleNamespace

from gateway.run_startup import GatewayStartupMixin


def _runner() -> GatewayStartupMixin:
    runner = object.__new__(GatewayStartupMixin)
    runner.config = SimpleNamespace(multiplex_profiles=False)
    return runner


def test_startup_logs_config_fingerprint(tmp_path, monkeypatch, caplog):
    home = tmp_path / "home"
    home.mkdir()
    content = b"model: a\n"
    (home / "config.yaml").write_bytes(content)
    monkeypatch.setenv("HERMES_HOME", str(home))

    with caplog.at_level(logging.INFO, logger="gateway.run"):
        _runner()._start_log_config_fingerprint()

    expected = hashlib.sha256(content).hexdigest()[:8]
    line = next(r.getMessage() for r in caplog.records if "Config fingerprint:" in r.getMessage())
    assert re.search(rf"Config fingerprint: {expected} ", line), line
    assert str(home / "config.yaml") in line  # the fingerprint only has archaeology value with its home


def test_missing_config_logs_unavailable(tmp_path, monkeypatch, caplog):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "absent-home"))

    with caplog.at_level(logging.INFO, logger="gateway.run"):
        _runner()._start_log_config_fingerprint()

    assert any("Config fingerprint: unavailable" in r.getMessage() for r in caplog.records)


def test_empty_config_logs_unavailable(tmp_path, monkeypatch, caplog):
    (tmp_path / "config.yaml").write_bytes(b"")
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))

    with caplog.at_level(logging.INFO, logger="gateway.run"):
        _runner()._start_log_config_fingerprint()

    assert any("Config fingerprint: unavailable" in r.getMessage() for r in caplog.records)
