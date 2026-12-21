"""Tests for the usage-trace fork plugin (local JSONL agent trace flow).

The plugin lives in a hyphenated directory (``plugins/usage-trace/``) which
is not a valid package name, so we load it via ``importlib`` (like the plugin
loader and test_audit_callback_plugin.py do), fresh per test to isolate the
module-level queue / worker / dedup-set state.
"""

import importlib.util
import json
import time
from pathlib import Path
from queue import Queue

import pytest

_PLUGIN_PATH = (
    Path(__file__).resolve().parents[1]
    / "plugins" / "usage-trace" / "__init__.py"
)


@pytest.fixture
def plugin(monkeypatch, tmp_path):
    """Load the plugin fresh; point output at tmp; keep the real worker off."""
    monkeypatch.setenv("HERMES_USAGE_TRACE", "1")
    monkeypatch.setenv("HERMES_USAGE_TRACE_DIR", str(tmp_path / "traces"))
    monkeypatch.delenv("HERMES_USAGE_TRACE_CAPTURE", raising=False)
    spec = importlib.util.spec_from_file_location("usage_trace_under_test", _PLUGIN_PATH)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    # Tests drive writes synchronously via _drain_now(); never start the thread.
    monkeypatch.setattr(m, "_ensure_worker", lambda: None)
    return m


def _lines(plugin, tmp_path, name):
    """Parse the JSONL file written for session `name` under the test dir."""
    p = tmp_path / "traces" / f"{name}.jsonl"
    assert p.exists(), f"expected {p}"
    return [json.loads(line) for line in p.read_text(encoding="utf-8").splitlines()]


# ---------------------------------------------------------------------------
# Config / capture-mode / path helpers (Task 1)
# ---------------------------------------------------------------------------

class TestCaptureModes:
    def test_metadata_mode_has_no_content(self, plugin, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "metadata")
        out = plugin._capture_text("hello world")
        assert out == {"chars": 11}

    def test_full_mode_returns_truncated_text(self, plugin, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "full")
        monkeypatch.setenv("HERMES_USAGE_TRACE_MAX_CHARS", "5")
        out = plugin._capture_text("abcdefg")
        assert out["chars"] == 7
        assert out["text"] == "abcde"

    def test_sanitized_mode_redacts(self, plugin, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "sanitized")

        def fake_redact(text, force=False):
            return text.replace("SECRET", "[REDACTED]")

        monkeypatch.setattr("agent.redact.redact_sensitive_text", fake_redact)
        out = plugin._capture_text("pw=SECRET;")
        assert out["text"] == "pw=[REDACTED];"
        assert out["chars"] == 10

    def test_sanitized_degrades_to_metadata_when_redactor_fails(self, plugin, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "sanitized")

        def boom(text, force=False):
            raise RuntimeError("redactor broken")

        monkeypatch.setattr("agent.redact.redact_sensitive_text", boom)
        out = plugin._capture_text("pw=SECRET;")
        assert "text" not in out
        assert out == {"chars": 10}

    def test_sanitized_redacts_before_truncation(self, plugin, monkeypatch):
        # A secret straddling the truncation boundary must still be redacted
        # in full before truncation applies.
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "sanitized")
        monkeypatch.setenv("HERMES_USAGE_TRACE_MAX_CHARS", "9")

        def fake_redact(text, force=False):
            return text.replace("SECRET", "[REDACTED]")

        monkeypatch.setattr("agent.redact.redact_sensitive_text", fake_redact)
        out = plugin._capture_text("xxSECRETxx")
        assert out["text"] == "xx[REDACT"  # redacted first, THEN truncated

    def test_capture_obj_json_serializes_dict(self, plugin, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "full")
        out = plugin._capture_obj({"command": "ls"})
        assert out["bytes"] == len('{"command": "ls"}')
        assert json.loads(out["data"]) == {"command": "ls"}

    def test_capture_obj_sanitized_redacts_before_truncation(self, plugin, monkeypatch):
        # Pipeline: json.dumps the dict first ('{"k": "xxSECRETxx"}'), redact
        # the FULL json string ('{"k": "xx[REDACTED]xx"}'), then truncate to
        # 9 chars -> '{"k": "xx'. The prefix can never contain raw secrets.
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "sanitized")
        monkeypatch.setenv("HERMES_USAGE_TRACE_MAX_CHARS", "9")

        def fake_redact(text, force=False):
            return text.replace("SECRET", "[REDACTED]")

        monkeypatch.setattr("agent.redact.redact_sensitive_text", fake_redact)
        out = plugin._capture_obj({"k": "xxSECRETxx"})
        assert out["data"] == '{"k": "xx'  # redacted first, then truncated

    def test_default_mode_is_sanitized(self, plugin):
        assert plugin._capture_mode() == "sanitized"

    def test_invalid_mode_falls_back_to_sanitized(self, plugin, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "bogus")
        assert plugin._capture_mode() == "sanitized"


class TestSessionFile:
    def test_filename_sanitizes_unsafe_chars(self, plugin, tmp_path):
        p = plugin._session_file("abc/../../etc x!")
        assert p.parent == tmp_path / "traces"
        assert "/" not in p.name and p.name == "abc_____etc_x_.jsonl"

    def test_empty_session_lands_in_no_session_bucket(self, plugin):
        assert plugin._session_file("").name == "no-session.jsonl"


class TestMasterSwitch:
    def test_disabled_by_env(self, plugin, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE", "0")
        assert plugin._enabled() is False

    def test_enabled_by_default(self, plugin, monkeypatch):
        monkeypatch.delenv("HERMES_USAGE_TRACE", raising=False)
        assert plugin._enabled() is True


# ---------------------------------------------------------------------------
# Queue / writer / retention (Task 2)
# ---------------------------------------------------------------------------

class TestWriter:
    def test_write_batch_appends_jsonl_lines(self, plugin, tmp_path):
        plugin._write_batch([
            {"event": "user_prompt", "session_id": "s1", "x": 1},
            {"event": "api_request", "session_id": "s1", "x": 2},
        ])
        lines = _lines(plugin, tmp_path, "s1")
        assert [l["event"] for l in lines] == ["user_prompt", "api_request"]

    def test_events_routed_by_session(self, plugin, tmp_path):
        plugin._write_batch([
            {"event": "a", "session_id": "s1"},
            {"event": "b", "session_id": "s2"},
            {"event": "c", "session_id": ""},
        ])
        assert len(_lines(plugin, tmp_path, "s1")) == 1
        assert len(_lines(plugin, tmp_path, "s2")) == 1
        assert len(_lines(plugin, tmp_path, "no-session")) == 1

    def test_drain_now_flushes_queue(self, plugin, tmp_path):
        plugin._enqueue({"event": "a", "session_id": "s1"})
        plugin._enqueue({"event": "b", "session_id": "s1"})
        plugin._drain_now()
        lines = _lines(plugin, tmp_path, "s1")
        assert [l["event"] for l in lines] == ["a", "b"]
        assert plugin._queue.empty()

    def test_enqueue_drops_oldest_when_full(self, plugin):
        plugin._queue = Queue(maxsize=2)
        for i in range(3):
            plugin._enqueue({"event": i})
        assert plugin._queue.qsize() == 2
        assert plugin._queue.get_nowait()["event"] == 1  # oldest (0) dropped

    def test_write_failure_isolated_and_counted(self, plugin, monkeypatch, tmp_path):
        def boom(lines, path):
            raise OSError("disk full")

        monkeypatch.setattr(plugin, "_append_lines", boom)
        plugin._write_batch([{"event": "a", "session_id": "s1"}])  # must not raise
        assert plugin._dropped >= 1

    def test_prune_old_files(self, plugin, tmp_path):
        import os
        d = tmp_path / "traces"
        d.mkdir(parents=True)
        old = d / "old.jsonl"
        fresh = d / "fresh.jsonl"
        old.write_text("{}")
        fresh.write_text("{}")
        os.utime(old, (time.time() - 40 * 86400, time.time() - 40 * 86400))
        plugin._prune_old_files(time.time())
        assert not old.exists()
        assert fresh.exists()


# ---------------------------------------------------------------------------
# Hook handlers (Task 3)
# ---------------------------------------------------------------------------

class _Msg:
    """Minimal assistant-message stand-in (str or block-list content)."""

    def __init__(self, content):
        self.content = content


class TestApiRequest:
    def test_event_shape_and_usage_passthrough(self, plugin, tmp_path, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "metadata")
        plugin._on_post_api_request(
            task_id="t1", session_id="s1", turn_id="turn1",
            api_request_id="req1", model="gpt-x", response_model="glm-5.3",
            provider="openai", api_mode="chat", api_call_count=2,
            api_duration=1.5, finish_reason="tool_calls",
            usage={"input_tokens": 10, "output_tokens": 5,
                   "cache_read_tokens": 2, "cache_write_tokens": 1,
                   "reasoning_tokens": 0, "prompt_tokens": 13,
                   "total_tokens": 18, "request_count": 1},
            assistant_message=_Msg("thinking..."),
            assistant_content_chars=12, assistant_tool_call_count=1,
            moa_references=[{"label": "adv", "model": "m2",
                             "usage": {"output_tokens": 3}, "cost_usd": 0.01}],
        )
        plugin._drain_now()
        evs = _lines(plugin, tmp_path, "s1")
        api = next(e for e in evs if e["event"] == "api_request")
        assert api["model"] == "glm-5.3"          # response_model wins
        assert api["duration_ms"] == 1500.0
        assert api["usage"]["input_tokens"] == 10
        assert api["usage"]["total_tokens"] == 18
        assert api["turn_id"] == "turn1" and api["api_request_id"] == "req1"
        assert api["moa"] == [{"label": "adv", "model": "m2",
                               "output_tokens": 3, "cost_usd": 0.01}]

    def test_assistant_response_emitted_with_same_linkage(self, plugin, tmp_path, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "full")
        plugin._on_post_api_request(
            session_id="s1", turn_id="turn1", api_request_id="req1",
            model="gpt-x", api_duration=0.1, usage={},
            assistant_message=_Msg("final answer"), assistant_content_chars=12,
        )
        plugin._drain_now()
        resp = next(e for e in _lines(plugin, tmp_path, "s1")
                    if e["event"] == "assistant_response")
        assert resp["text"] == "final answer"
        assert resp["turn_id"] == "turn1" and resp["api_request_id"] == "req1"


class TestApiError:
    def test_event_shape(self, plugin, tmp_path):
        plugin._on_api_request_error(
            session_id="s1", turn_id="turn1", api_request_id="req1",
            provider="openai", model="gpt-x", api_duration=0.2,
            status_code=429, retry_count=1, retryable=True, error="rate limited",
        )
        plugin._drain_now()
        ev = _lines(plugin, tmp_path, "s1")[0]
        assert ev["event"] == "api_error"
        assert ev["status_code"] == 429 and ev["retryable"] is True
        assert ev["duration_ms"] == 200.0


class TestUserPrompt:
    def test_dedup_per_turn(self, plugin, tmp_path):
        for _ in range(3):
            plugin._on_pre_llm_call(
                session_id="s1", turn_id="turn1", turn_type="user",
                platform="wecom", user_message="hi",
            )
        plugin._on_pre_llm_call(
            session_id="s1", turn_id="turn2", turn_type="user",
            platform="wecom", user_message="again",
        )
        plugin._drain_now()
        evs = [e for e in _lines(plugin, tmp_path, "s1")
               if e["event"] == "user_prompt"]
        assert [e["turn_id"] for e in evs] == ["turn1", "turn2"]

    def test_non_user_turns_ignored(self, plugin, tmp_path):
        plugin._on_pre_llm_call(
            session_id="s1", turn_id="t", turn_type="internal",
            user_message="x",
        )
        plugin._drain_now()
        assert not (tmp_path / "traces" / "s1.jsonl").exists()


class TestToolCall:
    def test_event_shape_blocked(self, plugin, tmp_path, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "metadata")
        plugin._on_post_tool_call(
            tool_name="terminal", args={"command": "rm -rf /"},
            result={"exit_code": 1, "stdout": "", "stderr": "blocked"},
            task_id="t1", session_id="s1", tool_call_id="tc1",
            turn_id="turn1", api_request_id="req1",
            duration_ms=42, status="blocked",
        )
        plugin._drain_now()
        ev = _lines(plugin, tmp_path, "s1")[0]
        assert ev["event"] == "tool_call"
        assert ev["tool_name"] == "terminal" and ev["tool_call_id"] == "tc1"
        assert ev["duration_ms"] == 42 and ev["exit_code"] == 1
        assert ev["decision"] == "blocked" and ev["success"] is False
        assert ev["args"]["bytes"] > 0 and "data" not in ev["args"]


class TestApproval:
    def test_event_shape(self, plugin, tmp_path, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "full")
        plugin._on_post_approval_response(
            command="kubectl delete ns prod", description="dangerous",
            pattern_key="kubectl:*", session_key="sess/a?b", surface="gateway",
            choice="deny",
        )
        plugin._drain_now()
        ev = _lines(plugin, tmp_path, "sess_a_b")[0]   # session_key sanitized
        assert ev["event"] == "approval"
        assert ev["choice"] == "deny" and ev["surface"] == "gateway"
        assert ev["command"] == "kubectl delete ns prod"


class TestSessionEnd:
    def test_event_shape(self, plugin, tmp_path):
        plugin._on_session_finalize(session_id="s1", reason="complete")
        plugin._drain_now()
        ev = _lines(plugin, tmp_path, "s1")[0]
        assert ev["event"] == "session_end" and ev["reason"] == "complete"


class TestRegister:
    def test_registers_all_hooks(self, plugin):
        registered = []
        ctx = type("Ctx", (), {"register_hook": staticmethod(
            lambda name, fn: registered.append(name))})()
        plugin.register(ctx)
        assert sorted(registered) == sorted([
            "pre_api_request", "post_api_request", "api_request_error", "pre_llm_call",
            "post_tool_call", "post_approval_response",
            "on_session_finalize", "on_session_end",
            # fork 2026-12-18 (DPMS 569368)：压缩精确事件（post_compaction 双轨）
            "post_compaction",
        ])

    def test_register_noop_when_disabled(self, plugin, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE", "0")
        registered = []
        ctx = type("Ctx", (), {"register_hook": staticmethod(
            lambda name, fn: registered.append(name))})()
        plugin.register(ctx)
        assert registered == []


# ---------------------------------------------------------------------------
# Integration: one mini turn through the full pipeline (Task 4)
# ---------------------------------------------------------------------------

class TestIntegrationMiniTurn:
    def test_turn_lifecycle_ordered_and_linked(self, plugin, tmp_path, monkeypatch):
        monkeypatch.setenv("HERMES_USAGE_TRACE_CAPTURE", "full")
        # 1. user prompt fires (pre_llm_call runs several times per turn)
        for _ in range(2):
            plugin._on_pre_llm_call(
                session_id="sess-1", turn_id="turn-1", turn_type="user",
                platform="wecom", user_message="deploy please",
            )
        # 2. API call completes with a tool request
        plugin._on_post_api_request(
            session_id="sess-1", turn_id="turn-1", api_request_id="req-1",
            model="glm-5.3", provider="openai", api_duration=0.8,
            finish_reason="tool_calls",
            usage={"input_tokens": 100, "output_tokens": 20},
            assistant_message=_Msg("running tool"), assistant_content_chars=12,
            assistant_tool_call_count=1,
        )
        # 3. approval decision + tool execution
        plugin._on_post_approval_response(
            command="kubectl apply -f x", session_key="sess-1",
            surface="gateway", choice="approve_once",
        )
        plugin._on_post_tool_call(
            tool_name="terminal", args={"command": "kubectl apply -f x"},
            result={"exit_code": 0}, session_id="sess-1", tool_call_id="tc-1",
            turn_id="turn-1", api_request_id="req-1", duration_ms=300,
            status="",
        )
        # 4. final API call + session end
        plugin._on_post_api_request(
            session_id="sess-1", turn_id="turn-1", api_request_id="req-2",
            model="glm-5.3", provider="openai", api_duration=0.5,
            finish_reason="stop", usage={"input_tokens": 150, "output_tokens": 30},
            assistant_message=_Msg("done"), assistant_content_chars=4,
        )
        plugin._on_session_finalize(session_id="sess-1", reason="complete")
        plugin._drain_now()

        evs = _lines(plugin, tmp_path, "sess-1")
        assert [e["event"] for e in evs] == [
            "user_prompt", "api_request", "assistant_response",
            "approval", "tool_call", "api_request", "assistant_response",
            "session_end",
        ]
        # every turn-scoped event links back to turn-1
        # (approval and session_end are session-scoped, not turn-scoped)
        for e in evs:
            if e["event"] not in ("approval", "session_end"):
                assert e["turn_id"] == "turn-1"
        # usage aggregated across both API calls
        total_input = sum(e["usage"]["input_tokens"]
                          for e in evs if e["event"] == "api_request")
        assert total_input == 250

    def test_disabled_master_switch_writes_nothing(self, plugin, monkeypatch, tmp_path):
        monkeypatch.setenv("HERMES_USAGE_TRACE", "0")
        plugin._on_post_tool_call(
            tool_name="terminal", args=None, result={"exit_code": 0},
            session_id="s1", duration_ms=1,
        )
        plugin._on_post_api_request(
            session_id="s1", model="m", usage={}, assistant_message=None,
        )
        plugin._drain_now()
        assert not (tmp_path / "traces").exists() or \
            not list((tmp_path / "traces").glob("*.jsonl"))

# ---------------------------------------------------------------------------
# Context-analysis extension fields (Task: usage-trace 补 ttft/窗口/近似组成字段)
# ---------------------------------------------------------------------------

class TestContextAnalysisFields:
    def test_streaming_ttft_and_context_length_written(self, plugin, tmp_path):
        plugin._on_post_api_request(
            session_id="s1", turn_id="turn1", api_request_id="req1",
            model="gpt-x", api_duration=2.0,
            started_at=1000.0, first_chunk_at=1000.512,
            context_length=200000, message_count=6,
            usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert api["ttft_ms"] == 512.0  # (1000.512 − 1000) × 1000
        assert api["context_length"] == 200000
        assert api["message_count"] == 6

    def test_non_streamed_omits_ttft(self, plugin, tmp_path):
        plugin._on_post_api_request(
            session_id="s1", turn_id="turn1", api_request_id="req1",
            model="gpt-x", api_duration=0.5,
            started_at=1000.0, first_chunk_at=None,  # 非流式/无首包
            usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert "ttft_ms" not in api
        assert "context_length" not in api  # 未提供 → 缺键

    def test_pre_to_post_cache_fills_approx_fields(self, plugin, tmp_path):
        plugin._on_pre_api_request(
            session_id="s1", turn_id="turn1", api_request_id="req2",
            model="gpt-x", approx_input_tokens=2048, tool_count=12,
            message_count=4,
        )
        plugin._on_post_api_request(
            session_id="s1", turn_id="turn1", api_request_id="req2",
            model="gpt-x", api_duration=0.5,
            usage={"input_tokens": 2048, "output_tokens": 100},
            assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert api["approx_input_tokens"] == 2048
        assert api["tool_count"] == 12
        assert api["message_count"] == 4  # post 侧直传优先

    def test_post_without_pre_omits_approx_fields(self, plugin, tmp_path):
        plugin._on_post_api_request(
            session_id="s1", turn_id="turn1", api_request_id="req3",
            model="gpt-x", api_duration=0.5, usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert "approx_input_tokens" not in api
        assert "tool_count" not in api

    def test_cache_is_consumed_and_bounded(self, plugin, tmp_path):
        # 消费后删除：同样 api_request_id 再触发 post，不再带近似字段
        plugin._on_pre_api_request(api_request_id="req4", approx_input_tokens=10, tool_count=2)
        plugin._on_post_api_request(
            session_id="s1", turn_id="turn1", api_request_id="req4",
            model="gpt-x", api_duration=0.5, usage={}, assistant_message=None,
        )
        plugin._on_post_api_request(
            session_id="s1", turn_id="turn1", api_request_id="req4",
            model="gpt-x", api_duration=0.5, usage={}, assistant_message=None,
        )
        plugin._drain_now()
        evs = [e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request"]
        assert evs[0].get("approx_input_tokens") == 10
        assert "approx_input_tokens" not in evs[1]  # 缓存已消费
        # 有界：超限只保留最近一半
        for i in range(plugin._PRE_API_CACHE_MAX + 10):
            plugin._on_pre_api_request(api_request_id=f"bulk{i}", approx_input_tokens=1, tool_count=1)
        assert len(plugin._pre_api_cache) <= plugin._PRE_API_CACHE_MAX

    def test_input_estimates_anchored_to_approx(self, plugin, tmp_path):
        plugin._on_pre_api_request(
            session_id="s1", turn_id="turn1", api_request_id="req5",
            model="gpt-x", approx_input_tokens=1000, tool_count=1,
            system_prompt="S" * 300,  # 30%
            request_messages=[
                {"role": "user", "content": "U" * 300},          # 30%
                {"role": "assistant", "content": "A" * 100,
                 "tool_calls": [{"id": "c1", "function": {"name": "f", "arguments": "{}" * 100}}]},
                {"role": "tool", "content": "T" * 100},           # 10%
            ],
        )
        plugin._on_post_api_request(
            session_id="s1", turn_id="turn1", api_request_id="req5",
            model="gpt-x", api_duration=0.5,
            usage={"input_tokens": 1000, "output_tokens": 10},
            assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        est = api["input_estimates"]
        assert set(est) == {"system", "tools", "user", "assistant", "tool"}
        assert sum(est.values()) == 1000  # 锚定：五键之和恒等于 approx_input_tokens
        # 分母含 tools 估算字符（1×900=900）与 assistant tool_calls 参数字符（实测 458）：
        # 总字符 = 300sys+900tools+300user+458ast+100tool = 1958
        assert est["tools"] == 460  # round(1000 × 900/1958)，tools 是最大段
        assert est["system"] == 153  # round(1000 × 300/1958)
        assert est["tool"] > 0 and est["assistant"] > 0 and est["user"] > 0

    def test_input_estimates_omitted_without_pre(self, plugin, tmp_path):
        plugin._on_post_api_request(
            session_id="s1", turn_id="turn1", api_request_id="req6",
            model="gpt-x", api_duration=0.5, usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert "input_estimates" not in api


# ---------------------------------------------------------------------------
# fork 2026-12-18 (DPMS 569368)：流内分段耗时 / prompt_breakdown / 压缩事件（需求1/2/3）
# ---------------------------------------------------------------------------

class TestStreamPhaseTiming:
    """需求1：phase_times（流式监控 diag 的 [first,last] 边界）→ reasoning_ms/text_ms/toolarg_ms。"""

    def test_phase_times_written_as_ms(self, plugin, tmp_path):
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=5.5,
            started_at=1000.0, first_chunk_at=1000.5,
            phase_times={
                "reasoning": [1000.5, 1003.7],   # 3200ms
                "text": [1003.8, 1004.74],       # 940ms
                "toolarg": [1004.8, 1005.0],     # 200ms（首 1004.8 在 last text 之后）
            },
            usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert api["reasoning_ms"] == 3200.0
        assert api["text_ms"] == 940.0
        assert api["toolarg_ms"] == 200.0
        # 段间空窗不计入任何段 → 四段之和 ≤ duration_ms 恒成立
        assert api["ttft_ms"] + api["reasoning_ms"] + api["text_ms"] + api["toolarg_ms"] <= api["duration_ms"] + 0.1

    def test_missing_phases_omitted_individually(self, plugin, tmp_path):
        # 纯 tool_calls 流：无 text delta → text_ms 缺键，其余照写
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=2.0,
            started_at=1000.0, first_chunk_at=1000.5,
            phase_times={"reasoning": [1000.5, 1001.0], "toolarg": [1001.1, 1001.6]},
            usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert api["reasoning_ms"] == 500.0
        assert api["toolarg_ms"] == 500.0
        assert "text_ms" not in api

    def test_phase_times_none_omits_all(self, plugin, tmp_path):
        # 非流式 / anthropic / codex wire：phase_times=None → 三键全缺
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=0.5,
            started_at=1000.0, first_chunk_at=None, phase_times=None,
            usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert "reasoning_ms" not in api
        assert "text_ms" not in api
        assert "toolarg_ms" not in api

    def test_malformed_phase_bounds_degrade(self, plugin, tmp_path):
        # 畸形形态：len!=2 / 负差 / 非数值 → 对应键缺，合法键照写
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=1.0,
            started_at=1000.0, first_chunk_at=1000.1,
            phase_times={
                "reasoning": [1000.1],           # len != 2 → 缺
                "text": [1000.5, 1000.3],        # 负差 → 缺
                "toolarg": ["x", "y"],           # 非数值 → 缺
            },
            usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert "reasoning_ms" not in api
        assert "text_ms" not in api
        assert "toolarg_ms" not in api


class TestPromptBreakdown:
    """需求2：pre 侧 prompt_breakdown（core 引擎估算）→ api_request 行透传。"""

    def test_pre_breakdown_passthrough(self, plugin, tmp_path):
        plugin._on_pre_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", approx_input_tokens=2048, tool_count=12,
            prompt_breakdown={"system_tokens": 29400, "tools_tokens": 8900, "messages_tokens": 158000},
        )
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=0.5,
            usage={"input_tokens": 196300}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert api["prompt_breakdown"] == {"system_tokens": 29400, "tools_tokens": 8900, "messages_tokens": 158000}
        assert "input_estimates" in api  # 与既有 ≈ 估算并列共存

    def test_missing_breakdown_omits_key(self, plugin, tmp_path):
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=0.5, usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert "prompt_breakdown" not in api

    def test_non_dict_breakdown_ignored(self, plugin, tmp_path):
        plugin._on_pre_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            prompt_breakdown="garbage",
        )
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=0.5, usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert "prompt_breakdown" not in api


class TestCompactionEvents:
    """需求3：post_compaction → 独立 compaction 行 + 下一次 api_request 行带 compacted/recovered_tokens。"""

    def _compact(self, plugin, **kw):
        payload = {"session_id": "s1", "kind": "summarize", "reason": "turn_start_threshold",
                   "before_tokens": 100_000, "after_tokens": 82_000, "messages_removed": 40}
        payload.update(kw)
        plugin._on_post_compaction(**payload)

    def test_compaction_event_row_and_pending_marker(self, plugin, tmp_path):
        self._compact(plugin)
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=0.5, usage={}, assistant_message=None,
        )
        plugin._drain_now()
        events = _lines(plugin, tmp_path, "s1")
        comp = next(e for e in events if e["event"] == "compaction")
        assert comp["kind"] == "summarize"
        assert comp["trigger"] == "turn_start_threshold"
        assert comp["recovered_tokens"] == 18_000  # 100000-82000
        assert comp["messages_removed"] == 40
        assert comp["schema"] == "hermes.usage_trace.v1"
        api = next(e for e in events if e["event"] == "api_request")
        assert api["compacted"] is True
        assert api["recovered_tokens"] == 18_000

    def test_marker_consumed_once(self, plugin, tmp_path):
        self._compact(plugin)
        for rid in ("r1", "r2"):
            plugin._on_post_api_request(
                session_id="s1", turn_id="t1", api_request_id=rid,
                model="glm-x", api_duration=0.5, usage={}, assistant_message=None,
            )
        plugin._drain_now()
        evs = [e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request"]
        assert evs[0]["compacted"] is True
        assert "compacted" not in evs[1]  # pop 一次性消费

    def test_two_compactions_one_marker(self, plugin, tmp_path):
        self._compact(plugin)
        self._compact(plugin, kind="prune_tool_results", before_tokens=90_000, after_tokens=88_000)
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=0.5, usage={}, assistant_message=None,
        )
        plugin._drain_now()
        events = _lines(plugin, tmp_path, "s1")
        assert sum(1 for e in events if e["event"] == "compaction") == 2  # 两行事件
        apis = [e for e in events if e["event"] == "api_request"]
        assert len(apis) == 1 and apis[0]["recovered_tokens"] == 2_000  # 后一次覆盖 pending

    def test_unknown_tokens_still_marks_compacted(self, plugin, tmp_path):
        self._compact(plugin, before_tokens=None, after_tokens=None, messages_removed=None)
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=0.5, usage={}, assistant_message=None,
        )
        plugin._drain_now()
        events = _lines(plugin, tmp_path, "s1")
        comp = next(e for e in events if e["event"] == "compaction")
        assert "recovered_tokens" not in comp
        api = next(e for e in events if e["event"] == "api_request")
        assert api["compacted"] is True
        assert "recovered_tokens" not in api

    def test_no_compaction_no_keys(self, plugin, tmp_path):
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=0.5, usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert "compacted" not in api
        assert "recovered_tokens" not in api

    def test_bool_tokens_are_not_ints(self, plugin, tmp_path):
        # bool 是 int 的子类：严格排除，避免 before=True 之类垃圾进 recovered_tokens
        self._compact(plugin, before_tokens=True, after_tokens=False)
        plugin._drain_now()
        comp = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "compaction")
        assert "recovered_tokens" not in comp

    def test_session_isolation(self, plugin, tmp_path):
        self._compact(plugin, session_id="s-other")
        plugin._on_post_api_request(
            session_id="s1", turn_id="t1", api_request_id="r1",
            model="glm-x", api_duration=0.5, usage={}, assistant_message=None,
        )
        plugin._drain_now()
        api = next(e for e in _lines(plugin, tmp_path, "s1") if e["event"] == "api_request")
        assert "compacted" not in api  # 别的 session 的压缩不串到本 session
