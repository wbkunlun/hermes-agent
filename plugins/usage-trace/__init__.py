"""usage-trace — fork plugin (wehermes): continuous agent trace flow to local JSONL.

Appends one JSON line per event to ``$HERMES_HOME/usage-traces/<session_id>.jsonl``:

* ``api_request``        — per LLM API call: model/provider, canonical usage
                           tokens, duration, finish_reason (+ MoA advisor costs)
* ``api_error``          — failed API calls: status_code, retryable, error text
* ``user_prompt``        — once per user turn (deduped by turn_id)
* ``assistant_response`` — assistant text per API call
* ``tool_call``          — per tool call: name, duration, status/exit_code,
                           args/result under the capture mode
* ``approval``           — per approval decision: choice, surface, command
* ``compaction``         — committed history compaction (post_compaction hook):
                           kind/trigger/recovered_tokens/messages_removed; also arms a
                           per-session marker so the NEXT api_request row carries
                           compacted/recovered_tokens (dsh-context alignment)
* ``session_end``        — session finalize marker

Turns are linked via ``turn_id`` + ``api_request_id`` (the local equivalent
of Claude Code's ``prompt.id`` correlation). Content capture modes
(``HERMES_USAGE_TRACE_CAPTURE``): ``metadata`` (sizes only), ``sanitized``
(default — ``agent.redact.redact_sensitive_text(force=True)`` then truncate;
redactor failure degrades that field to metadata), ``full`` (raw, truncated).

Fire-and-forget, mirroring audit-callback: hooks enqueue into a bounded
queue (2000, drop-oldest) and a single daemon writer appends batches to
disk. Hook failures never propagate into the agent loop. Old files are
pruned at writer start past ``HERMES_USAGE_TRACE_RETENTION_DAYS`` (30).

Env:
  HERMES_USAGE_TRACE=0                 master off-switch (default on)
  HERMES_USAGE_TRACE_CAPTURE           metadata|sanitized|full (default sanitized)
  HERMES_USAGE_TRACE_MAX_CHARS         default 12000
  HERMES_USAGE_TRACE_RETENTION_DAYS    default 30 (0 disables pruning)
  HERMES_USAGE_TRACE_DIR               override output directory
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from pathlib import Path
from queue import Empty, Full, Queue
from typing import Any, Optional

logger = logging.getLogger(__name__)

_SCHEMA = "hermes.usage_trace.v1"
_QUEUE_MAX = 2000
_BATCH_MAX = 64
_DEDUP_SET_MAX = 4096
# 工具定义平均字符数估算（OpenAI function schema：name+description+parameters JSON）。
# 真实值随工具而异（几百到数千），这里取典型中位量级；仅用于 ≈ 估算组成占比。
_TOOL_DEF_CHARS_ESTIMATE = 900

# ".." collapses wholesale (path-traversal guard); other unsafe chars flatten.
_SANITIZE_RE = re.compile(r"\.\.|[^A-Za-z0-9._-]")
_USAGE_KEYS = (
    "input_tokens",
    "output_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
    "reasoning_tokens",
    "prompt_tokens",
    "total_tokens",
    "request_count",
)

_queue: Queue[dict[str, Any]] = Queue(maxsize=_QUEUE_MAX)
_dropped = 0
_worker: Optional[threading.Thread] = None
_worker_lock = threading.Lock()
_shutdown_evt = threading.Event()
_atexit_registered = False

_seen_user_turns: set = set()
_seen_lock = threading.Lock()

# pre_api_request → api_request 近似组成字段缓存：key 是 api_request_id，
# post_api_request 消费后删除（有界，防泄漏；崩溃丢最旧无妨，写端本就 fire-and-forget）。
_PRE_API_CACHE_MAX = 512
_pre_api_cache: dict[str, dict[str, Any]] = {}
_pre_api_lock = threading.Lock()

# fork 2026-12-18 (DPMS 569368)：压缩 pending 标记（post_compaction hook 订阅侧写入，
# 下一次 post_api_request 行消费 compacted/recovered_tokens 后清除）。key 是 session_id，
# 值是 recovered_tokens 的 int，或 _COMPACTION_NO_RECOVERY 哨兵（= 压缩发生但回收量未知，
# 仍写 compacted:true）——不能用 None 当「未知」，None 要留作「无 pending」的 pop 判别。
_COMPACTION_NO_RECOVERY = object()
_pending_compaction: dict[str, Any] = {}
_pending_compaction_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

def _enabled() -> bool:
    return os.getenv("HERMES_USAGE_TRACE", "1").strip().lower() not in {
        "0", "false", "off", "no",
    }


def _capture_mode() -> str:
    mode = os.getenv("HERMES_USAGE_TRACE_CAPTURE", "sanitized").strip().lower()
    return mode if mode in {"metadata", "sanitized", "full"} else "sanitized"


def _max_chars() -> int:
    try:
        return max(0, int(os.getenv("HERMES_USAGE_TRACE_MAX_CHARS", "12000")))
    except (TypeError, ValueError):
        return 12000


def _retention_days() -> int:
    try:
        return max(0, int(os.getenv("HERMES_USAGE_TRACE_RETENTION_DAYS", "30")))
    except (TypeError, ValueError):
        return 30


def _trace_dir() -> Path:
    override = os.getenv("HERMES_USAGE_TRACE_DIR", "").strip()
    if override:
        return Path(override)
    from hermes_constants import get_hermes_home
    return get_hermes_home() / "usage-traces"


# ---------------------------------------------------------------------------
# Content capture (three modes)
# ---------------------------------------------------------------------------

_REDACT_WARNED = False


def _sanitize(text: str) -> Optional[str]:
    """Redact secrets; ``None`` means the redactor failed (caller degrades)."""
    global _REDACT_WARNED
    try:
        from agent.redact import redact_sensitive_text
        return redact_sensitive_text(text, force=True)
    except Exception:
        if not _REDACT_WARNED:
            _REDACT_WARNED = True
            logger.warning(
                "usage-trace: redactor unavailable; sanitized fields degrade to metadata"
            )
        return None


def _capture_text(value: Any, *, text_key: str = "text") -> dict[str, Any]:
    """Render a text payload under the active capture mode.

    metadata -> {"chars": N}; sanitized/full add ``text_key`` (when sanitized:
    redacted FIRST, then truncated — a secret straddling the truncation
    boundary must still match the redactor pattern). Redactor failure
    degrades to metadata — never write unredacted content in sanitized mode.
    """
    if value is None:
        return {"chars": 0}
    if isinstance(value, str):
        text = value
    else:
        try:
            text = json.dumps(value, ensure_ascii=False, default=str)
        except Exception:
            text = str(value)
    out: dict[str, Any] = {"chars": len(text)}
    mode = _capture_mode()
    if mode == "metadata":
        return out
    if mode == "sanitized":
        safe = _sanitize(text)
        if safe is None:
            return out
        text = safe
    out[text_key] = text[: _max_chars()]
    return out


def _capture_obj(value: Any) -> dict[str, Any]:
    """Render a structured (dict/list) payload under the active capture mode."""
    if value is None:
        return {"bytes": 0}
    try:
        text = json.dumps(value, ensure_ascii=False, default=str)
    except Exception:
        text = str(value)
    out: dict[str, Any] = {"bytes": len(text.encode("utf-8", "replace"))}
    mode = _capture_mode()
    if mode == "metadata":
        return out
    if mode == "sanitized":
        safe = _sanitize(text)
        if safe is None:
            return out
        text = safe
    out["data"] = text[: _max_chars()]
    return out


# ---------------------------------------------------------------------------
# Session file routing
# ---------------------------------------------------------------------------

def _session_file(session_id: str) -> Path:
    """One JSONL per session; unsafe chars flattened, empty -> no-session."""
    sid = _SANITIZE_RE.sub("_", str(session_id or "").strip())
    return _trace_dir() / f"{sid or 'no-session'}.jsonl"


# ---------------------------------------------------------------------------
# Queue + writer
# ---------------------------------------------------------------------------

def _enqueue(event: dict[str, Any]) -> None:
    """Non-blocking enqueue; bounded queue drops the oldest event on full."""
    global _dropped
    try:
        _queue.put_nowait(event)
        return
    except Full:
        pass
    try:
        _queue.get_nowait()  # drop oldest to make room
    except Empty:
        pass
    try:
        _queue.put_nowait(event)
    except Full:
        _dropped += 1
        if _dropped == 1 or _dropped % 100 == 0:
            logger.warning("usage-trace: queue full; dropped %d events", _dropped)


def _append_lines(path: Path, lines: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def _write_batch(batch: list[dict[str, Any]]) -> None:
    """Group a batch by session file and append. Failures drop + count."""
    global _dropped
    by_file: dict[Path, list[str]] = {}
    for ev in batch:
        line = json.dumps(ev, ensure_ascii=False, default=str)
        by_file.setdefault(_session_file(str(ev.get("session_id") or "")), []).append(line)
    for path, lines in by_file.items():
        try:
            _append_lines(path, lines)
        except OSError as exc:
            _dropped += len(lines)
            if _dropped == 1 or _dropped % 100 == 0:
                logger.warning(
                    "usage-trace: write to %s failed (%s); dropped %d events",
                    path, exc, _dropped,
                )


def _prune_old_files(now: float) -> None:
    """Delete *.jsonl older than the retention window (writer start only)."""
    days = _retention_days()
    if days <= 0:
        return
    cutoff = now - days * 86400.0
    try:
        for p in _trace_dir().glob("*.jsonl"):
            try:
                if p.stat().st_mtime < cutoff:
                    p.unlink()
            except OSError:
                pass
    except OSError:
        pass


def _writer_loop() -> None:
    _prune_old_files(time.time())
    while not _shutdown_evt.is_set():
        try:
            first = _queue.get(timeout=0.5)
        except Empty:
            continue
        batch = [first]
        while len(batch) < _BATCH_MAX:
            try:
                batch.append(_queue.get_nowait())
            except Empty:
                break
        _write_batch(batch)


def _ensure_worker() -> None:
    """Start the single daemon writer on first use (idempotent)."""
    global _worker, _atexit_registered
    if not _enabled():
        return
    if not _atexit_registered:
        _atexit_registered = True
        import atexit
        atexit.register(_flush_at_exit)
    with _worker_lock:
        if _worker is None or not _worker.is_alive():
            _shutdown_evt.clear()
            _worker = threading.Thread(
                target=_writer_loop, name="usage-trace-writer", daemon=True
            )
            _worker.start()


def _drain_now() -> None:
    """Synchronously flush pending events (tests / admin helper)."""
    batch: list[dict[str, Any]] = []
    while True:
        try:
            batch.append(_queue.get_nowait())
        except Empty:
            break
    if batch:
        _write_batch(batch)


def _flush_at_exit() -> None:
    _shutdown_evt.set()
    w = _worker
    if w is not None and w.is_alive():
        w.join(timeout=2.0)
    _drain_now()


# ---------------------------------------------------------------------------
# Hook handlers — observer only, never raise into the agent loop
# ---------------------------------------------------------------------------

def _guard(fn):
    """Wrap a handler: disabled -> no-op; any exception -> debug log."""

    def wrapped(**kw: Any) -> None:
        try:
            if not _enabled():
                return
            fn(**kw)
        except Exception as exc:
            logger.debug("usage-trace: %s handler error (%s)", fn.__name__, exc)

    return wrapped


def _base(
    event: str,
    *,
    session_id: str = "",
    task_id: str = "",
    turn_id: str = "",
    api_request_id: str = "",
) -> dict[str, Any]:
    ev: dict[str, Any] = {
        "ts": round(time.time(), 3),
        "event": event,
        "schema": _SCHEMA,
        "session_id": session_id or "",
    }
    if task_id:
        ev["task_id"] = task_id
    if turn_id:
        ev["turn_id"] = turn_id
    if api_request_id:
        ev["api_request_id"] = api_request_id
    return ev


def _assistant_text(msg: Any) -> str:
    """Extract printable text from an assistant message object."""
    content = getattr(msg, "content", None)
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = [
            p.get("text", "")
            for p in content
            if isinstance(p, dict) and p.get("type") == "text"
        ]
        return "\n".join(x for x in parts if x)
    return ""


def _on_pre_api_request_inner(**kw: Any) -> None:
    """缓存 pre_api_request 的近似组成字段，供 post_api_request 补写（对齐 dsh-context 组成口径的近似）。

    同时按消息分类估算组成字符数（对齐 dsh-context Token Stats 的分类语义）：
    system（系统提示词）/ tools（工具定义，按 tool_count × 900 字符/个估）/ user（用户/系统外消息）/
    assistant（历史回复）/ tool（历史工具结果）。比例按字符数分摊到 approx_input_tokens，
    估算值一律带 ≈ 语义（消费端 UI 标「估算」）。
    """
    api_request_id = str(kw.get("api_request_id") or "")
    if not api_request_id:
        return
    # ---- 分类字符数（轻量：len() 为主，不遍历大对象深层） ----
    system_chars = 0
    sp = kw.get("system_prompt")
    if isinstance(sp, str):
        system_chars = len(sp)
    elif sp is not None:
        try:
            system_chars = len(json.dumps(sp, ensure_ascii=False, default=str))
        except (TypeError, ValueError):
            system_chars = 0
    req = kw.get("request_messages")
    user_chars = assistant_chars = tool_chars = 0
    if isinstance(req, list):
        for m in req:
            if not isinstance(m, dict):
                continue
            role = str(m.get("role") or "")
            content = m.get("content")
            if isinstance(content, str):
                n = len(content)
            elif content is None:
                n = 0
            else:
                try:
                    n = len(json.dumps(content, ensure_ascii=False, default=str))
                except (TypeError, ValueError):
                    n = 0
            # tool_calls 消息的调用参数也是上下文的一部分
            tcs = m.get("tool_calls")
            if isinstance(tcs, list):
                try:
                    n += len(json.dumps(tcs, ensure_ascii=False, default=str))
                except (TypeError, ValueError):
                    pass
            if role == "assistant":
                assistant_chars += n
            elif role == "tool":
                tool_chars += n
            else:
                user_chars += n
    tool_def_chars = int(kw.get("tool_count") or 0) * _TOOL_DEF_CHARS_ESTIMATE
    # fork 2026-12-18 (DPMS 569368)：core 侧引擎估算的 prompt 组成（§3 契约），原样缓存透传。
    # core 已保证「三段任一不可测即 None」，这里不做二次加工。
    _pb = kw.get("prompt_breakdown")
    with _pre_api_lock:
        _pre_api_cache[api_request_id] = {
            "approx_input_tokens": kw.get("approx_input_tokens") or 0,
            "tool_count": kw.get("tool_count") or 0,
            "message_count": kw.get("message_count") or 0,
            "system_chars": system_chars,
            "user_chars": user_chars,
            "assistant_chars": assistant_chars,
            "tool_result_chars": tool_chars,
            "tool_def_chars": tool_def_chars,
            "prompt_breakdown": _pb if isinstance(_pb, dict) else None,
        }
        if len(_pre_api_cache) > _PRE_API_CACHE_MAX:
            # 有界：超限丢弃最旧一半（崩溃丢最旧无妨，写端本就 fire-and-forget）
            for k in list(_pre_api_cache)[: _PRE_API_CACHE_MAX // 2]:
                _pre_api_cache.pop(k, None)

def _on_post_api_request_inner(**kw: Any) -> None:
    usage = kw.get("usage") if isinstance(kw.get("usage"), dict) else {}
    model = kw.get("response_model") or kw.get("model") or ""
    link = dict(
        session_id=str(kw.get("session_id") or ""),
        task_id=str(kw.get("task_id") or ""),
        turn_id=str(kw.get("turn_id") or ""),
        api_request_id=str(kw.get("api_request_id") or ""),
    )
    with _pre_api_lock:
        pre = _pre_api_cache.pop(link["api_request_id"], None) or {}
    ev = _base("api_request", **link)
    ev.update({
        "model": model,
        "provider": kw.get("provider") or "",
        "api_mode": kw.get("api_mode") or "",
        "api_call_count": kw.get("api_call_count", 0),
        "duration_ms": round(float(kw.get("api_duration") or 0.0) * 1000, 1),
        "finish_reason": kw.get("finish_reason") or "",
        "usage": {k: usage.get(k, 0) for k in _USAGE_KEYS},
        "assistant_content_chars": kw.get("assistant_content_chars", 0),
        "assistant_tool_call_count": kw.get("assistant_tool_call_count", 0),
    })
    # 上下文分析字段（上游扩展，全部可选缺省不写；消费端按缺键降级）：
    # ttft_ms = (first_chunk_at − started_at) × 1000，仅流式且首包时间可用时写。
    if kw.get("first_chunk_at") is not None and kw.get("started_at") is not None:
        try:
            ttft = (float(kw["first_chunk_at"]) - float(kw["started_at"])) * 1000
            if ttft >= 0:
                ev["ttft_ms"] = round(ttft, 1)
        except (TypeError, ValueError):
            pass
    # fork 2026-12-18 (DPMS 569368)：流内分段耗时（reasoning/text/toolarg 毫秒，1 位小数）。
    # phase_times 来自流式监控 diag（per-attempt）；段间空窗不计入任何段 →
    # ttft + reasoning + text + toolarg ≤ duration_ms 恒成立。缺段不写键；
    # 非流式 / anthropic / codex wire → phase_times 为 None → 三键全缺（合法降级形态）。
    _pt = kw.get("phase_times")
    if isinstance(_pt, dict) and _pt:
        for _phase, _key in (
            ("reasoning", "reasoning_ms"),
            ("text", "text_ms"),
            ("toolarg", "toolarg_ms"),
        ):
            _b = _pt.get(_phase)
            if isinstance(_b, (list, tuple)) and len(_b) == 2:
                try:
                    _d = (float(_b[1]) - float(_b[0])) * 1000
                    if _d >= 0:
                        ev[_key] = round(_d, 1)
                except (TypeError, ValueError):
                    pass
    # fork 2026-12-18 (DPMS 569368)：需求3 双轨②——本 session 上次压缩后的第一次请求
    # 带精确压缩标记（消费端可去掉「相邻请求骤降>50%」启发式）；pop 一次性消费，
    # recovered_tokens 为 None/0 时只写 compacted 不写 recovered。
    with _pending_compaction_lock:
        _rec = _pending_compaction.pop(link["session_id"], None)
    if _rec is not None:
        ev["compacted"] = True
        if isinstance(_rec, int) and _rec:
            ev["recovered_tokens"] = _rec
    if kw.get("context_length") is not None:
        ev["context_length"] = kw["context_length"]
    if kw.get("message_count"):
        ev["message_count"] = kw["message_count"]
    elif pre.get("message_count"):
        ev["message_count"] = pre["message_count"]
    if pre.get("approx_input_tokens"):
        ev["approx_input_tokens"] = pre["approx_input_tokens"]
    if pre.get("tool_count"):
        ev["tool_count"] = pre["tool_count"]
    # fork 2026-12-18 (DPMS 569368)：prompt_breakdown（system/tools/messages 三段引擎估算，
    # core 侧算好下发）——与既有 input_estimates（≈ 语义）并列保留，消费端按需选用。
    _pb = pre.get("prompt_breakdown")
    if isinstance(_pb, dict) and _pb.get("system_tokens") is not None:
        ev["prompt_breakdown"] = _pb
    # 组成估算（≈ 语义）：按各类字符数占比分摊 approx_input_tokens（dsh-context Token Stats 同款锚定法）。
    # 全为 0（无 pre 或空请求）时不写。input_estimates 是「输入侧」拆分；输出侧走 usage 精确键。
    _chars = {
        "system": pre.get("system_chars") or 0,
        "tools": pre.get("tool_def_chars") or 0,
        "user": pre.get("user_chars") or 0,
        "assistant": pre.get("assistant_chars") or 0,
        "tool": pre.get("tool_result_chars") or 0,
    }
    _total_chars = sum(_chars.values())
    _approx = pre.get("approx_input_tokens") or 0
    if _total_chars > 0 and _approx > 0:
        est = {}
        assigned = 0
        keys = list(_chars)
        for i, k in enumerate(keys):
            if i == len(keys) - 1:
                est[k] = max(0, _approx - assigned)  # 余数归最后一段，保证和 = approx
            else:
                v = round(_approx * _chars[k] / _total_chars)
                est[k] = v
                assigned += v
        ev["input_estimates"] = est
    moa = kw.get("moa_references")
    if isinstance(moa, list) and moa:
        ev["moa"] = [
            {
                "label": r.get("label"),
                "model": r.get("model"),
                "output_tokens": (r.get("usage") or {}).get("output_tokens"),
                "cost_usd": r.get("cost_usd"),
            }
            for r in moa
            if isinstance(r, dict)
        ]
    _ensure_worker()
    _enqueue(ev)

    text = _assistant_text(kw.get("assistant_message"))
    if text:
        rev = _base("assistant_response", **link)
        rev["model"] = model
        rev.update(_capture_text(text))
        _enqueue(rev)


def _on_api_request_error_inner(**kw: Any) -> None:
    ev = _base(
        "api_error",
        session_id=str(kw.get("session_id") or ""),
        task_id=str(kw.get("task_id") or ""),
        turn_id=str(kw.get("turn_id") or ""),
        api_request_id=str(kw.get("api_request_id") or ""),
    )
    ev.update({
        "model": kw.get("response_model") or kw.get("model") or "",
        "provider": kw.get("provider") or "",
        "duration_ms": round(float(kw.get("api_duration") or 0.0) * 1000, 1),
        "status_code": kw.get("status_code"),
        "retry_count": kw.get("retry_count"),
        "retryable": kw.get("retryable"),
    })
    if kw.get("error") is not None:
        ev["error"] = _capture_text(kw.get("error"))
    _ensure_worker()
    _enqueue(ev)


def _on_pre_llm_call_inner(**kw: Any) -> None:
    if kw.get("turn_type") != "user":
        return
    turn_id = str(kw.get("turn_id") or "")
    if not turn_id:
        return  # cannot dedup safely
    with _seen_lock:
        if turn_id in _seen_user_turns:
            return
        _seen_user_turns.add(turn_id)
        if len(_seen_user_turns) > _DEDUP_SET_MAX:
            _seen_user_turns.clear()  # bounded; worst case a duplicate line
    ev = _base(
        "user_prompt",
        session_id=str(kw.get("session_id") or ""),
        task_id=str(kw.get("task_id") or ""),
        turn_id=turn_id,
    )
    ev["platform"] = kw.get("platform") or ""
    ev.update(_capture_text(kw.get("user_message")))
    _ensure_worker()
    _enqueue(ev)


def _on_post_tool_call_inner(**kw: Any) -> None:
    result = kw.get("result")
    status = str(kw.get("status") or "")
    exit_code = None
    if isinstance(result, dict):
        exit_code = result.get("exit_code", result.get("returncode"))
    ev = _base(
        "tool_call",
        session_id=str(kw.get("session_id") or ""),
        task_id=str(kw.get("task_id") or ""),
        turn_id=str(kw.get("turn_id") or ""),
        api_request_id=str(kw.get("api_request_id") or ""),
    )
    ev.update({
        "tool_name": kw.get("tool_name") or "",
        "tool_call_id": kw.get("tool_call_id") or "",
        "duration_ms": kw.get("duration_ms", 0),
        "status": status,
        "exit_code": exit_code,
        "decision": "blocked" if status == "blocked" else "",
        "success": status != "blocked" and kw.get("error_type") is None,
        "args": _capture_obj(kw.get("args")),
        "result": _capture_obj(result),
    })
    _ensure_worker()
    _enqueue(ev)


def _on_post_approval_response_inner(**kw: Any) -> None:
    # approval hooks carry session_key (not session_id); route on it verbatim —
    # _session_file sanitizes unsafe chars either way.
    ev = _base(
        "approval",
        session_id=str(kw.get("session_key") or kw.get("session_id") or ""),
    )
    ev.update({
        "surface": kw.get("surface") or "",
        "choice": kw.get("choice") or "",
        "pattern_key": kw.get("pattern_key") or "",
        "coalesced": bool(kw.get("coalesced")),
    })
    # text_key="command" so the field reads naturally in the approval event
    ev.update(_capture_text(kw.get("command"), text_key="command"))
    _ensure_worker()
    _enqueue(ev)


def _on_session_finalize_inner(**kw: Any) -> None:
    ev = _base("session_end", session_id=str(kw.get("session_id") or ""))
    ev["reason"] = kw.get("reason") or ""
    _ensure_worker()
    _enqueue(ev)


def _on_post_compaction_inner(**kw: Any) -> None:
    """fork 2026-12-18 (DPMS 569368)：压缩事件双轨——① 独立 compaction 事件行（时间戳精确，
    kind/trigger/recovered_tokens/messages_removed；仅 committed 压缩会 fire 本 hook，
    aborted/failed/skipped 由 event_name 门控不产生假标记）；② per-session pending 标记，
    下一次 post_api_request 行带 compacted/recovered_tokens（外部契约与需求文档一致，
    消费端零改动）。session_id 由发布方传 live session（rotate 后也对上）。"""
    session_id = str(kw.get("session_id") or "")
    ev = _base("compaction", session_id=session_id)
    ev["kind"] = str(kw.get("kind") or "")
    ev["trigger"] = str(kw.get("reason") or "")
    before, after = kw.get("before_tokens"), kw.get("after_tokens")
    recovered = None
    if isinstance(before, int) and not isinstance(before, bool) \
            and isinstance(after, int) and not isinstance(after, bool):
        recovered = max(0, before - after)
        ev["recovered_tokens"] = recovered
    _messages_removed = kw.get("messages_removed")
    if isinstance(_messages_removed, int) and not isinstance(_messages_removed, bool):
        ev["messages_removed"] = _messages_removed
    _ensure_worker()
    _enqueue(ev)
    if session_id:
        with _pending_compaction_lock:
            _pending_compaction[session_id] = (
                recovered if recovered is not None else _COMPACTION_NO_RECOVERY
            )
            if len(_pending_compaction) > _PRE_API_CACHE_MAX:
                for k in list(_pending_compaction)[: _PRE_API_CACHE_MAX // 2]:
                    _pending_compaction.pop(k, None)


_on_pre_api_request = _guard(_on_pre_api_request_inner)
_on_post_api_request = _guard(_on_post_api_request_inner)
_on_api_request_error = _guard(_on_api_request_error_inner)
_on_pre_llm_call = _guard(_on_pre_llm_call_inner)
_on_post_tool_call = _guard(_on_post_tool_call_inner)
_on_post_approval_response = _guard(_on_post_approval_response_inner)
_on_session_finalize = _guard(_on_session_finalize_inner)
_on_post_compaction = _guard(_on_post_compaction_inner)


def register(ctx) -> None:
    if not _enabled():
        logger.info("usage-trace: disabled via HERMES_USAGE_TRACE")
        return
    ctx.register_hook("pre_api_request", _on_pre_api_request)
    ctx.register_hook("post_api_request", _on_post_api_request)
    ctx.register_hook("api_request_error", _on_api_request_error)
    ctx.register_hook("pre_llm_call", _on_pre_llm_call)
    ctx.register_hook("post_tool_call", _on_post_tool_call)
    ctx.register_hook("post_approval_response", _on_post_approval_response)
    ctx.register_hook("on_session_finalize", _on_session_finalize)
    ctx.register_hook("on_session_end", _on_session_finalize)
    # fork 2026-12-18 (DPMS 569368)：压缩精确事件（hook 已在 compaction_events 接线，
    # 仅 committed 改写 fire；本插件是首个订阅者）。
    ctx.register_hook("post_compaction", _on_post_compaction)
