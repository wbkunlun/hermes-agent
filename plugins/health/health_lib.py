"""Health logic for the (fork, wehermes) health plugin.

Pure, side-effect-free state + diagnostics: the passive model-signal counters
fed by plugin hooks, status derivations from them, read-only probes over the
gateway's file contract (``gateway_state.json``, ``state/gateway.heartbeat``)
and the shared readiness/memory rollups. No sockets, no threads, no relative
imports — the HTTP surface (``server.py``) and hook wiring (``__init__.py``)
live in siblings. Everything degrades to ``unknown``/``ok`` instead of raising:
a health endpoint that 500s on a missing file is worse than one that reports
honestly.
"""

from __future__ import annotations

import json
import os
import threading
import time
from collections import deque
from datetime import datetime, UTC
from pathlib import Path
from typing import Any, Optional

# Freshness budget for the 30s loop heartbeat; mirrors gateway/memory_status
# (writer cadence 30s, 150s tolerates a briefly stalled loop without letting a
# long-dead gateway's last sample pose as current).
LOOP_HEARTBEAT_TTL_S = 150.0
_CONNECTED_STATES = {"connected", "running", "ok"}
_TRUTHY = {"1", "true", "yes", "y", "on"}
# Remediation wording per platform key (anything unknown is labeled by its key).
_PLATFORM_LABELS = {
    "wecom": "WeCom 智能机器人",
    "wework": "WeWork",
    "digital_employee": "企微数字员工",
    "digital-employee": "企微数字员工",
}


def env_flag(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in _TRUTHY


def env_float(name: str, default: float) -> float:
    try:
        return max(1.0, float(os.environ.get(name, "") or default))
    except (TypeError, ValueError):
        return default


def env_int(name: str, default: int) -> int:
    try:
        return max(1, int(os.environ.get(name, "") or default))
    except (TypeError, ValueError):
        return default


def utc_now_iso(now_epoch: Optional[float] = None) -> Optional[str]:
    if now_epoch is None:
        return None
    return datetime.fromtimestamp(now_epoch, tz=UTC).isoformat()


def _iso_to_epoch(value: Any) -> Optional[float]:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.timestamp()


class HealthCounters:
    """Thread-safe passive model-signal state fed by plugin hooks.

    All timestamps are epoch seconds; every mutator accepts ``ts`` so tests can
    drive deterministic timelines. The in-flight slot is a single global pair
    (start + model) — with concurrent agents the first completion clears it,
    which is acceptable imprecision for this deployment (stale in-flight is a
    degraded hint, never a down verdict). ``snapshot()`` returns a copy with
    ISO display strings added.
    """

    def __init__(self, *, window_s: float = 900.0, max_events: int = 200) -> None:
        self._window_s = float(window_s)
        self._events: deque = deque(maxlen=int(max_events))  # (ts, kind) kind: success|error
        self._lock = threading.Lock()
        self._last_success: Optional[float] = None
        self._last_error: Optional[float] = None
        self._last_inbound: Optional[float] = None
        self._last_tool: Optional[float] = None
        self._consecutive = 0
        self._last_error_info: Optional[dict[str, Any]] = None
        self._in_flight_since: Optional[float] = None
        self._in_flight_model: Optional[str] = None

    # -- mutators (hook threads) --------------------------------------------------
    def on_pre(self, *, session_id: str = "", provider: str = "", model: str = "",
               ts: Optional[float] = None) -> None:
        when = time.time() if ts is None else ts
        with self._lock:
            self._in_flight_since = when
            self._in_flight_model = model or None

    def on_success(self, *, session_id: str = "", provider: str = "", model: str = "",
                   api_duration: Optional[float] = None, ts: Optional[float] = None) -> None:
        when = time.time() if ts is None else ts
        with self._lock:
            self._prune(when)
            self._events.append((when, "success"))
            self._last_success = when
            self._consecutive = 0
            self._in_flight_since = None
            self._in_flight_model = None

    def on_error(self, *, session_id: str = "", provider: str = "", model: str = "",
                 reason: Optional[str] = None, status_code: Optional[int] = None,
                 retryable: Optional[bool] = None, error_type: str = "",
                 ts: Optional[float] = None) -> None:
        when = time.time() if ts is None else ts
        with self._lock:
            self._prune(when)
            self._events.append((when, "error"))
            self._last_error = when
            self._consecutive += 1
            self._last_error_info = {
                "reason": reason or "", "status_code": status_code, "retryable": retryable,
                "error_type": error_type, "provider": provider, "model": model,
                "at": utc_now_iso(when)}
            self._in_flight_since = None
            self._in_flight_model = None

    def on_inbound(self, *, ts: Optional[float] = None) -> None:
        when = time.time() if ts is None else ts
        with self._lock:
            self._last_inbound = when

    def on_tool(self, *, session_id: str = "", ts: Optional[float] = None) -> None:
        when = time.time() if ts is None else ts
        with self._lock:
            self._last_tool = when

    def _prune(self, now: float) -> None:
        horizon = now - self._window_s
        while self._events and self._events[0][0] < horizon:
            self._events.popleft()

    # -- reader (health thread) ---------------------------------------------------
    def snapshot(self, *, now: Optional[float] = None) -> dict[str, Any]:
        now = time.time() if now is None else now
        with self._lock:
            self._prune(now)
            events = list(self._events)
            last_success, last_error = self._last_success, self._last_error
            last_inbound, last_tool = self._last_inbound, self._last_tool
            consecutive = self._consecutive
            last_error_info = dict(self._last_error_info) if self._last_error_info else None
            in_flight_since, in_flight_model = self._in_flight_since, self._in_flight_model
        in_flight_age = max(0.0, now - in_flight_since) if in_flight_since is not None else None
        return {
            "last_success_ts": last_success, "last_success_at": utc_now_iso(last_success),
            "last_error_ts": last_error, "last_error_at": utc_now_iso(last_error),
            "last_inbound_ts": last_inbound, "last_inbound_at": utc_now_iso(last_inbound),
            "last_tool_ts": last_tool, "last_tool_at": utc_now_iso(last_tool),
            "consecutive_errors": consecutive, "last_error": last_error_info,
            "window_s": int(self._window_s),
            "calls": sum(1 for _, kind in events if kind == "success"),
            "errors": sum(1 for _, kind in events if kind == "error"),
            "in_flight": in_flight_since is not None,
            "in_flight_age_s": round(in_flight_age, 1) if in_flight_age is not None else None,
            "in_flight_model": in_flight_model,
        }


# ---------------------------------------------------------------------------
# Status derivations from a HealthCounters snapshot
# ---------------------------------------------------------------------------

def model_check(snapshot: dict[str, Any], *, now_epoch: Optional[float] = None,
                consecutive_down: int = 3, inflight_stale_s: float = 600.0,
                idle_stale_s: Optional[float] = None) -> dict[str, Any]:
    """Passive model health. ``down`` needs ``consecutive_down`` failures with no
    interleaved success (the streak counter resets on success, so the streak
    alone proves it). ``degraded`` covers error/success mixes (≈ serving via
    fallback) and a call stuck in flight past ``inflight_stale_s`` (default
    tolerates long-thinking reasoning models). An idle window is ``no_data`` —
    silence is not sickness; the same principle demotes a ``down`` streak to
    ``degraded`` (stale verdict) once no traffic crossed ``idle_stale_s``
    (default = the snapshot window) since the last failure."""
    out: dict[str, Any] = {
        "status": "ok",
        "last_success_at": snapshot.get("last_success_at"),
        "last_error_at": snapshot.get("last_error_at"),
        "consecutive_errors": int(snapshot.get("consecutive_errors") or 0),
        "last_error": snapshot.get("last_error"),
        "window_s": int(snapshot.get("window_s") or 0),
        "calls": int(snapshot.get("calls") or 0),
        "errors": int(snapshot.get("errors") or 0),
        "in_flight": bool(snapshot.get("in_flight")),
        "in_flight_age_s": snapshot.get("in_flight_age_s"),
        "in_flight_model": snapshot.get("in_flight_model"),
    }
    streak = out["consecutive_errors"]
    if out["in_flight"] and out["in_flight_age_s"] is not None and out["in_flight_age_s"] > inflight_stale_s:
        out["status"] = "degraded"
        out["detail"] = f"call in flight {int(out['in_flight_age_s'])}s without completing"
        out["remediation"] = "模型调用长时间无返回：查代理出口/provider 状态；持续超时可在 WeCom 发 /stop 重置会话"
        return out
    if streak >= consecutive_down:
        now = time.time() if now_epoch is None else now_epoch
        last_error_ts = snapshot.get("last_error_ts")
        idle_stale = (float(snapshot.get("window_s") or 0) if idle_stale_s is None
                      else float(idle_stale_s))
        if (out["calls"] == 0 and out["errors"] == 0 and last_error_ts is not None
                and (now - float(last_error_ts)) > idle_stale):
            out["status"] = "degraded"
            out["detail"] = (f"{streak} consecutive failures earlier; no traffic for "
                             f"{int((now - float(last_error_ts)) // 60)} min (stale verdict)")
            out["remediation"] = "此前模型连续失败但已长时间无流量：发一条消息探测恢复情况"
            return out
        reason = (out["last_error"] or {}).get("reason") or ""
        out["status"] = "down"
        out["detail"] = f"{streak} consecutive API failures"
        if reason in {"auth", "billing"}:
            out["remediation"] = "模型认证/额度失败：检查 provider API key 是否失效或账户欠费"
        elif reason in {"rate_limit", "upstream_rate_limit"}:
            out["remediation"] = "模型持续限流：等限额重置或配置 fallback provider"
        else:
            out["remediation"] = "模型连续失败：查 provider 状态与网络出口；恢复无望时重启容器"
        return out
    has_traffic = out["calls"] or out["errors"] or out["in_flight"] or out["last_success_at"]
    if not has_traffic:
        out["status"] = "no_data"
        out["detail"] = "no API calls in the window (idle)"
        return out
    if streak > 0 or out["errors"] > 0:
        out["status"] = "degraded"
        out["detail"] = ("errors in window with successes (likely serving via fallback)"
                         if out["calls"] else "errors in window")
        out["remediation"] = "存在 API 错误但仍有成功（可能在走 fallback）：检查主 provider 状态/限额"
    return out


def stuck_check(snapshot: dict[str, Any], *, now_epoch: Optional[float] = None,
                stuck_minutes: float = 10.0) -> dict[str, Any]:
    """Global silent-stall detector: inbound seen, nothing progressed since,
    nothing in flight. Mirrors gateway/session_stall semantics (pending inbound
    + no progress) without replicating session-key derivation. Per-session
    precision is traded for key-format independence."""
    now = time.time() if now_epoch is None else now_epoch
    last_inbound = snapshot.get("last_inbound_ts")
    out: dict[str, Any] = {"status": "ok"}
    if last_inbound is None:
        out["detail"] = "no inbound yet"
        return out
    candidates = [snapshot.get("last_success_ts"), snapshot.get("last_tool_ts")]
    last_progress = max((t for t in candidates if t is not None), default=None)
    unanswered_s = max(0.0, now - float(last_inbound))
    out["last_inbound_at"] = snapshot.get("last_inbound_at")
    out["unanswered_min"] = round(unanswered_s / 60.0, 1)
    if snapshot.get("in_flight"):
        out["detail"] = "call in progress (model check covers stale calls)"
        return out
    if last_progress is not None and last_progress >= float(last_inbound):
        out["detail"] = "progress after last inbound"
        return out
    if unanswered_s > stuck_minutes * 60.0:
        out["status"] = "degraded"
        out["detail"] = f"inbound unanswered for {int(unanswered_s // 60)} min with no work in flight"
        out["remediation"] = "有消息进来但无任何进展：在 WeCom 发 /stop 或 /new 重置会话；无效则重启容器"
    else:
        out["detail"] = "recent inbound still within grace window"
    return out


# ---------------------------------------------------------------------------
# Read-only probes over the gateway file contract
# ---------------------------------------------------------------------------

def _read_gateway_state(home: Path) -> Optional[dict[str, Any]]:
    from gateway.status import read_runtime_status
    record = read_runtime_status(Path(home) / "gateway_state.json")
    return record if isinstance(record, dict) else None


def probe_process(home: Path) -> dict[str, Any]:
    """Liveness by construction: an HTTP response proves this process serves.
    The state file adds ownership — a dead writer means a stale file, a live
    foreign PID means two gateways share one HERMES_HOME."""
    out: dict[str, Any] = {"status": "ok", "pid": os.getpid()}
    try:
        record = _read_gateway_state(home)
    except Exception as exc:
        out["file"] = "unreadable"
        out["detail"] = f"gateway_state.json read failed: {type(exc).__name__}"
        return out
    if record is None:
        out["file"] = "missing"
        out["detail"] = "gateway_state.json not written yet (still starting)"
        return out
    out["gateway_state"] = record.get("gateway_state")
    file_pid = record.get("pid")
    out["file_pid"] = file_pid if isinstance(file_pid, int) else None
    try:
        from gateway.status import runtime_status_pid_is_live
        live = bool(runtime_status_pid_is_live(record))
    except Exception:
        live = True  # cannot judge; the response itself is the liveness proof
    if not live:
        out["status"] = "degraded"
        out["detail"] = "state file describes a dead process (stale from an old gateway?)"
        out["remediation"] = "gateway_state.json 指向已死进程：疑似异常退出残留；重启容器可清理"
        return out
    if isinstance(file_pid, int) and file_pid != os.getpid():
        out["status"] = "degraded"
        out["detail"] = "state file owned by another live gateway"
        out["remediation"] = "另一个 gateway 进程占用同一 HERMES_HOME：检查是否双实例误部署"
    return out


def probe_loop(home: Path, *, now_epoch: Optional[float] = None,
               ttl_s: float = LOOP_HEARTBEAT_TTL_S) -> dict[str, Any]:
    """Main-loop liveness from the unconditionally-written 30s heartbeat file.
    Stale past the TTL means the asyncio loop stopped dispatching — the exact
    'stuck' case this endpoint exists to report while it still can."""
    now = time.time() if now_epoch is None else now_epoch
    try:
        raw = json.loads((Path(home) / "state" / "gateway.heartbeat").read_text(encoding="utf-8-sig"))
        if not isinstance(raw, dict):
            raise ValueError("not an object")
        ts = _iso_to_epoch(raw.get("updated_at"))
    except Exception:
        return {"status": "unknown", "detail": "heartbeat file missing/unreadable (gateway still starting?)"}
    if ts is None:
        return {"status": "unknown", "detail": "heartbeat timestamp unparseable"}
    age = max(0.0, now - ts)
    out: dict[str, Any] = {"status": "ok" if age <= ttl_s else "down",
                           "heartbeat_age_s": round(age, 1), "ttl_s": ttl_s}
    start = raw.get("start_time")
    if isinstance(start, (int, float)) and not isinstance(start, bool):
        out["uptime_s"] = int(max(0.0, now - float(start)))
    if out["status"] == "down":
        out["detail"] = f"loop heartbeat stale ({int(age)}s > {int(ttl_s)}s)"
        out["remediation"] = "主循环卡死：loop watchdog 应已强制退出并重启；若持续出现查 logs 下堆栈转储"
    return out


def probe_platform(home: Path, *, now_epoch: Optional[float] = None, platform: str = "wecom",
                   platform_down_minutes: float = 10.0) -> dict[str, Any]:
    """Chat-platform connection state from gateway_state.json (adapters persist
    state/needs_attention/retrying_since via _mark_* helpers)."""
    now = time.time() if now_epoch is None else now_epoch
    try:
        record = _read_gateway_state(home)
    except Exception:
        return {"status": "unknown", "detail": "gateway state unreadable"}
    platforms = record.get("platforms") if isinstance(record, dict) else None
    entry = platforms.get(platform) if isinstance(platforms, dict) else None
    if not isinstance(entry, dict):
        return {"status": "unknown", "platform": platform,
                "detail": f"platform {platform} not started"}
    label = _PLATFORM_LABELS.get(platform, platform)
    state = str(entry.get("state") or "unknown").lower()
    needs_attention = bool(entry.get("needs_attention"))
    error_code = entry.get("error_code")
    error_message = entry.get("error_message")
    if isinstance(error_message, str) and len(error_message) > 200:
        error_message = error_message[:200] + "…"
    err_suffix = ""
    if error_code is not None or error_message:
        err_suffix = f"; last error: code={error_code}, msg={error_message or ''}"
    out: dict[str, Any] = {"status": "ok", "platform": platform, "state": state,
                           "needs_attention": needs_attention,
                           "retrying_since": entry.get("retrying_since"),
                           "error_code": error_code, "error_message": error_message}
    if state in _CONNECTED_STATES and not needs_attention:
        return out
    if state == "fatal":
        out.update({"status": "down",
                    "detail": f"adapter fatal: code={error_code}, msg={error_message or 'unknown'}",
                    "remediation": f"{label} 适配器致命错误：按 error_message 定位"
                                   f"（凭证失效/协议变更/token 缺失），处理后重启容器"})
        return out
    if needs_attention:
        out.update({"status": "down", "detail": "reconnect loop escalated (needs_attention)" + err_suffix,
                    "remediation": f"{label} 持续重连失败：检查平台凭证与网络出口"})
        return out
    retrying_since = _iso_to_epoch(entry.get("retrying_since"))
    if retrying_since is not None and (now - retrying_since) > platform_down_minutes * 60.0:
        minutes = int((now - retrying_since) // 60)
        out.update({"status": "down", "detail": f"disconnected and retrying for {minutes} min" + err_suffix,
                    "remediation": f"{label} 断连超过阈值：检查平台凭证与网络出口"})
        return out
    out.update({"status": "degraded", "detail": f"state={state} (reconnecting)" + err_suffix,
                "remediation": f"{label} 连接异常重连中；持续断连检查平台凭证与网络"})
    return out


def _entry_is_stale(entry: dict[str, Any], record_start_time: Any) -> bool:
    """A platform entry is a leftover when THIS process did not write it. Every write stamps
    ``writer_start_time`` from the writer's own fingerprint (``gateway/status.py``); the
    fingerprint is opaque (clock ticks on Linux), so only equality is meaningful — never
    ordering. An entry without the field predates the field itself, hence predates us."""
    if "writer_start_time" not in entry:
        return True
    return entry.get("writer_start_time") != record_start_time


def _stale_platform_block(entry: dict[str, Any], now: float) -> dict[str, Any]:
    """Leftover from a previous gateway process: neutral ``unknown``, excluded from any
    remediation — the current config not starting the platform IS the healthy state."""
    written = _iso_to_epoch(entry.get("updated_at"))
    age = f"（上次写入 {max(0, int((now - written) // 86400))} 天前）" if written is not None else ""
    return {"status": "unknown", "state": entry.get("state"),
            "error_code": entry.get("error_code"), "error_message": entry.get("error_message"),
            "detail": f"残留记录：当前进程从未写入该平台{age}；当前配置未启用即无害残留"}


def probe_platforms(home: Path, *, now_epoch: Optional[float] = None,
                    platform_down_minutes: float = 10.0) -> dict[str, Any]:
    """Every started chat platform in gateway_state.json, each probed individually; worst
    status wins. Entries written by a previous gateway process (``_entry_is_stale``) are
    reported as neutral ``unknown`` leftovers so a frozen record cannot page as degraded.
    With no platform entries yet the block falls back to a single wecom probe (which
    reports ``unknown / not started``) so the shape stays stable."""
    try:
        record = _read_gateway_state(home)
    except Exception:
        record = None
    platforms = record.get("platforms") if isinstance(record, dict) else None
    names = sorted(k for k, v in platforms.items() if isinstance(v, dict)) \
        if isinstance(platforms, dict) else []
    if not names:
        return probe_platform(home, now_epoch=now_epoch, platform="wecom",
                              platform_down_minutes=platform_down_minutes)
    record_start_time = record.get("start_time") if isinstance(record, dict) else None
    now = time.time() if now_epoch is None else now_epoch
    entries: dict[str, Any] = {}
    statuses = []
    remediations = []
    for name in names:
        raw = platforms[name]
        if _entry_is_stale(raw, record_start_time):
            entries[name] = _stale_platform_block(raw, now)
            statuses.append("unknown")
            continue
        block = probe_platform(home, now_epoch=now_epoch, platform=name,
                               platform_down_minutes=platform_down_minutes)
        entries[name] = block
        statuses.append(block["status"])
        if block.get("remediation"):
            remediations.append(f"[{name}] {block['remediation']}")
    out: dict[str, Any] = {"status": aggregate(*statuses), "platforms": entries}
    if remediations:
        out["remediation"] = "；".join(remediations)
    return out


# Why the model probe reports what it reports: the alarm text used to be one string for four
# different states (missing file / unreadable / unparsable / no model key), so a corrupt
# config.yaml was announced as "config.yaml 未配置模型" and sent operators to the wrong place.
_MODEL_STATES = {
    "ok": "",
    "config-missing": "config.yaml 未配置模型：设置 MODEL_ID（或 config.yaml 的 model.default）",
    "config-unreadable": "config.yaml 不可读：确认属主为 6001:6000 且容器内可读",
    "config-unparsable": "config.yaml 解析失败：检查 YAML 语法（修复后重启容器）",
    "model-absent": "config.yaml 未配置模型：设置 MODEL_ID（或 config.yaml 的 model.default）",
    "model-unresolved": "config.yaml 的 model.default 是未展开的变量引用：确认引用的变量已注入",
    "model-no-credential": "model.key_env 指向的变量没有值：在 .env（或进程环境）为该变量设置 API key（修复后重启容器）",
}

def _model_section(home: Path) -> tuple[Any, str]:
    """The ``model`` section from the same EFFECTIVE read the runtime performs, plus a state
    name when the read itself failed ("" on success). ``${VAR}`` expansion + model-key
    canonicalization mean the raw file can disagree with the runtime in both directions:
    ``model.name`` / ``model.model`` become ``default`` only on the effective read, and a raw
    read cannot tell a broken file from an unset key. Every failure returns ``(None, state)`` —
    ``_MODEL_STATES`` names WHY; returning no model for a parse error is what used to make a
    corrupt config.yaml read as "未配置模型"."""
    try:
        from hermes_cli.config_effective import load_user_config_effective
        # backup=False: /health is polled every few seconds, and this reader otherwise copies
        # config.yaml into backups/ and sweeps legacy `config.yaml.bak.*` siblings out of the home.
        data = load_user_config_effective(Path(home) / "config.yaml", fail_closed=True, backup=False)
    except (OSError, PermissionError):
        return None, "config-unreadable"
    except Exception:  # health: allow BLE001 -- the parse error IS the finding: classified (not swallowed) into the state /health reports; a traceback log per poll would spam a persistently broken file
        return None, "config-unparsable"
    return (data.get("model") if isinstance(data, dict) else None), ""

def _model_str(model_cfg: Any) -> str:
    if isinstance(model_cfg, str):
        return model_cfg.strip()
    if isinstance(model_cfg, dict):
        return str(model_cfg.get("default") or model_cfg.get("model") or "").strip()
    return ""

def _configured_model(home: Path) -> str:
    """model from config.yaml, mirroring gateway.run._resolve_gateway_model's read; every
    failure returns "" — ``_model_state`` names WHY (see ``_MODEL_STATES``)."""
    model_cfg, _ = _model_section(home)
    return _model_str(model_cfg)

def _key_env_unresolved(model_cfg: Any, home: Path) -> bool:
    """True when the model block declares its credential as an env pointer
    (``model.key_env`` / ``api_key_env``) that resolves to nothing anywhere the runtime could
    see it: the process environment, the home's .env, the active secret scope, external secret
    sources, the managed env. Upstream every custom rung substitutes ``no-key-required`` for
    the empty key, so each request 401s while the model id itself still reads as configured —
    exactly the shape this probe must not call ok. A block with no key_env at all stays False:
    OAuth / keyless / anonymous endpoints are a legal configuration, not an alarm."""
    if not isinstance(model_cfg, dict):
        return False
    key_env = str(model_cfg.get("key_env") or model_cfg.get("api_key_env") or "").strip()
    if not key_env:
        return False
    try:
        from agent.secret_scope import current_secret_scope, load_env_file
        from hermes_cli.env_loader import get_secret_source_values
        from hermes_cli.managed_scope import load_managed_env
        sources: list[Any] = [os.environ, load_env_file(Path(home) / ".env"),
                              get_secret_source_values(home), load_managed_env()]
        bound = current_secret_scope()
        if bound is not None:
            sources.append(bound)
    except Exception:  # health: allow BLE001 -- cannot judge → cannot alarm: a resolver hiccup must degrade to "no finding", never take /health down (module contract: probes never raise)
        return False
    return not any(str(source.get(key_env) or "").strip() for source in sources)

def _model_state(home: Path) -> str:
    """Why ``_configured_model`` came back empty (or not servable), for the remediation text."""
    model_cfg, read_state = _model_section(home)
    if read_state:
        return read_state
    model = _model_str(model_cfg)
    if not model:
        # A model supplied purely by the managed overlay serves without a user file, so the
        # missing-file verdict only applies when the read yielded nothing at all.
        return "config-missing" if not (Path(home) / "config.yaml").exists() else "model-absent"
    if "${" in model:
        return "model-unresolved"
    return "model-no-credential" if _key_env_unresolved(model_cfg, home) else "ok"

def _model_probe(home: Path) -> tuple[str, str]:
    """``(configured model, state)`` — labelled from the same read the runtime performs."""
    model = _configured_model(home)
    if not model:
        return "", _model_state(home)
    if "${" in model:
        return model, "model-unresolved"
    model_cfg, _ = _model_section(home)  # cached by file signature: a cheap second read
    return model, ("model-no-credential" if _key_env_unresolved(model_cfg, home) else "ok")


def _system_remediation(readiness: dict[str, Any]) -> str:
    checks = readiness.get("checks") if isinstance(readiness.get("checks"), dict) else {}

    def bad(name: str) -> bool:
        entry = checks.get(name)
        return isinstance(entry, dict) and entry.get("status") != "ok"

    def detail(name: str) -> str:
        entry = checks.get(name)
        return str(entry.get("detail") or "") if isinstance(entry, dict) else ""

    if bad("disk"):
        return "磁盘水位过高：清理 $HERMES_HOME（sessions/logs）"
    if bad("state_db"):
        return "state.db 不可读/损坏：查磁盘与容器重启历史，必要时按上游修复流程处理"
    model_state = detail("model")
    # A config.yaml that cannot be read/parsed is blamed on the model by every downstream reader
    # (an unparsable file yields no model), so name the real cause before the symptom. The model
    # probe already classified the actual exception, so read that instead of re-deriving it from
    # the config check's free-text detail (which is only a type name).
    if bad("model") and model_state in {"config-unreadable", "config-unparsable"}:
        return _MODEL_STATES[model_state]
    if bad("config"):
        return f"config.yaml 解析失败：检查 YAML 语法（{detail('config') or 'syntax'}）"
    if bad("model"):
        return _MODEL_STATES.get(model_state) or "config.yaml 未配置模型：检查 model 配置"
    return "系统检查异常：查看 /health/detail 的 system.checks 明细"


def _cpu_cores() -> Optional[int]:
    try:
        return max(1, int(os.process_cpu_count()))  # 3.13+
    except AttributeError:
        pass
    try:
        return max(1, len(os.sched_getaffinity(0)))
    except AttributeError:
        pass
    try:
        return max(1, int(os.cpu_count() or 1))
    except Exception:
        return None


def probe_cpu() -> dict[str, Any]:
    """Load-average info block, deliberately status-neutral: inside Docker ``/proc/loadavg``
    is the host's unless lxcfs remounts it, so thresholds here would page on host noise.
    The real 'CPU starved the gateway' signal is the loop heartbeat (probe_loop → down)."""
    try:
        load1, load5, load15 = os.getloadavg()
        cores = _cpu_cores()
        return {"available": True, "loadavg_1m": round(load1, 2), "loadavg_5m": round(load5, 2),
                "loadavg_15m": round(load15, 2), "cores": cores,
                "load1_per_core": round(load1 / cores, 2) if cores else None}
    except Exception:
        return {"available": False}


def probe_system(home: Path, *, runtime_status: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """Shared readiness rollup (state.db ro-probe / config / disk / gateway /
    queues) plus memory pressure from the heartbeat file. Never raises. Multiple
    concurrent problems collect into one '；'-joined remediation instead of
    overwriting each other."""
    out: dict[str, Any] = {"status": "ok"}
    hints: list[str] = []
    try:
        from gateway.readiness import collect_runtime_readiness
        record = runtime_status if runtime_status is not None else _read_gateway_state(home)
        configured_model, model_state = _model_probe(Path(home))
        readiness = collect_runtime_readiness(
            configured_model=configured_model, runtime_status=record or {},
            model_state=model_state)
        out["checks"] = readiness.get("checks", {})
        if readiness.get("status") != "ok":
            out["status"] = "degraded"
            hints.append(_system_remediation(readiness))
    except Exception as exc:
        out.update({"status": "unknown", "detail": f"readiness failed: {type(exc).__name__}"})
        return out
    try:
        from gateway.memory_status import collect_memory_status
        memory = collect_memory_status(Path(home))
        out["memory"] = memory
        if memory.get("pressure") == "critical":
            out["status"] = "degraded"
            hints.append("内存水位 critical：重启容器释放内存")
        elif memory.get("pressure") == "elevated":
            out["detail"] = (f"内存水位 elevated（可用 {memory.get('system_available_mb')} MB / "
                             f"总 {memory.get('system_total_mb')} MB）")
    except Exception:
        out["memory"] = {"pressure": "unknown"}
    if hints:
        out["remediation"] = "；".join(hints)
    out["cpu"] = probe_cpu()
    return out


# ---------------------------------------------------------------------------
# Aggregation + payload assembly
# ---------------------------------------------------------------------------

_AGG_ORDER = {"down": 0, "degraded": 1, "ok": 2, "no_data": 2, "unknown": 2}


def aggregate(*statuses: str) -> str:
    """Worst non-neutral status wins; ok/no_data/unknown are neutral-positive."""
    worst = min(statuses, key=lambda s: _AGG_ORDER.get(s, 2), default="ok")
    return worst if worst in _AGG_ORDER else "ok"


def build_health_detail(snapshot: dict[str, Any], *, home: Path, now_epoch: Optional[float] = None,
                        consecutive_down: int = 3, inflight_stale_s: float = 600.0,
                        stuck_minutes: float = 10.0, platform_down_minutes: float = 10.0,
                        ) -> dict[str, Any]:
    """Full /health/detail payload: every check plus aggregated status and the
    collected Chinese remediation hints. All constituent probes never raise."""
    home = Path(home)
    process = probe_process(home)
    loop = probe_loop(home, now_epoch=now_epoch)
    platform = probe_platforms(home, now_epoch=now_epoch, platform_down_minutes=platform_down_minutes)
    system = probe_system(home)
    model = model_check(snapshot, now_epoch=now_epoch, consecutive_down=consecutive_down,
                        inflight_stale_s=inflight_stale_s)
    stuck = stuck_check(snapshot, now_epoch=now_epoch, stuck_minutes=stuck_minutes)
    status = aggregate(process["status"], loop["status"], platform["status"],
                       system["status"], model["status"], stuck["status"])
    remediation = [block["remediation"] for block in (process, loop, platform, system, model, stuck)
                   if block.get("remediation")]
    detail: dict[str, Any] = {
        "status": status, "checked_at": utc_now_iso(now_epoch if now_epoch is not None else time.time()),
        "process": process, "loop": loop, "platform": platform,
        "model": model, "stuck": stuck, "system": system, "remediation": remediation}
    if isinstance(loop.get("uptime_s"), int):
        detail["uptime_s"] = loop["uptime_s"]
    return detail


def summarize(detail: dict[str, Any]) -> dict[str, Any]:
    """The /health minimal body: what a monitor needs and nothing else."""
    return {"status": detail.get("status"), "checked_at": detail.get("checked_at")}
