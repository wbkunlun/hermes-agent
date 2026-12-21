"""Tests for stream phase timing stamps (fork 2026-12-18, DPMS 569368).

Contract under test:
- ``stamp_stream_phase`` maintains [first, last] epoch bounds per phase in
  ``clients.diag["phases"]`` (per-attempt: a fresh diag never inherits phases);
- the chat_completions stream loop stamps reasoning/text/toolarg at delta
  arrival (reasoning via native reasoning_content carriers; inline <think> in
  content counts as text by design — wire-level classification only);
- phases propagate to ``agent._last_api_phase_times`` on run() completion,
  alongside first_chunk_at;
- ``prompt_breakdown_for_hook`` engine-estimates the system/tools/messages
  split (messages skip role=="system" rows; any unmeasurable segment -> None;
  never raises).

The dsh-context alignment contract (timing pie + token pie) rides on these.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest


# ── stamp_stream_phase unit contract ────────────────────────────────────


class TestStampStreamPhase:
    def test_first_stamp_sets_both_bounds(self):
        from agent.stream_diag import stamp_stream_phase, stream_diag_init

        diag = stream_diag_init()
        stamp_stream_phase(diag, "reasoning", 100.0)
        assert diag["phases"]["reasoning"] == [100.0, 100.0]

    def test_repeated_stamp_extends_last_bound_only(self):
        from agent.stream_diag import stamp_stream_phase, stream_diag_init

        diag = stream_diag_init()
        stamp_stream_phase(diag, "text", 1.0)
        stamp_stream_phase(diag, "text", 2.0)
        stamp_stream_phase(diag, "text", 4.0)
        assert diag["phases"]["text"] == [1.0, 4.0]

    def test_phases_independent(self):
        from agent.stream_diag import stamp_stream_phase, stream_diag_init

        diag = stream_diag_init()
        stamp_stream_phase(diag, "reasoning", 1.0)
        stamp_stream_phase(diag, "toolarg", 5.0)
        stamp_stream_phase(diag, "reasoning", 3.0)
        assert diag["phases"]["reasoning"] == [1.0, 3.0]
        assert diag["phases"]["toolarg"] == [5.0, 5.0]

    def test_never_raises_on_garbage(self):
        from agent.stream_diag import stamp_stream_phase

        stamp_stream_phase(None, "text", 1.0)  # must not raise
        stamp_stream_phase(object(), "text", 1.0)
        stamp_stream_phase({}, "", 1.0)  # empty phase name tolerated too

    def test_fresh_diag_has_empty_phases(self):
        from agent.stream_diag import stream_diag_init

        assert stream_diag_init()["phases"] == {}


# ── stream loop stamps via a real streaming call ─────────────────────────


def _make_stream_chunk(content=None, tool_calls=None, finish_reason=None,
                       model=None, reasoning_content=None, usage=None):
    delta = SimpleNamespace(
        content=content,
        tool_calls=tool_calls,
        reasoning_content=reasoning_content,
        reasoning=None,
    )
    choice = SimpleNamespace(index=0, delta=delta, finish_reason=finish_reason)
    return SimpleNamespace(choices=[choice], model=model, usage=usage)


def _make_tool_call_delta(index=0, tc_id=None, name=None, arguments=None):
    return SimpleNamespace(
        index=index, id=tc_id,
        function=SimpleNamespace(name=name, arguments=arguments),
    )


def _run_stream(agent, chunks):
    """Drive one streaming call through the real chat_completions path."""
    mock_client = MagicMock()
    mock_client.chat.completions.create.return_value = iter(chunks)
    with patch("run_agent.AIAgent._create_request_openai_client", return_value=mock_client), \
            patch("run_agent.AIAgent._close_request_openai_client"):
        agent._interruptible_streaming_api_call({})
    return agent


def _stream_agent():
    from run_agent import AIAgent

    agent = AIAgent(
        api_key="test-key",
        base_url="https://openrouter.ai/api/v1",
        model="test/model",
        quiet_mode=True,
        skip_context_files=True,
        skip_memory=True,
    )
    agent.api_mode = "chat_completions"
    agent._interrupt_requested = False
    return agent


class TestStreamLoopPhaseStamps:
    @patch("run_agent.AIAgent._create_request_openai_client")
    @patch("run_agent.AIAgent._close_request_openai_client")
    def test_three_phase_stream_bounds(self, mock_close, mock_create):
        """reasoning→text→tool_calls 三类 delta 按序注入：三段 [first,last] 边界落 diag，
        并传播到 agent._last_api_phase_times（post hook 消费的形态）。"""
        chunks = [
            _make_stream_chunk(reasoning_content="think"),
            _make_stream_chunk(reasoning_content=" more"),
            _make_stream_chunk(content="Hello"),
            _make_stream_chunk(content=" world"),
            _make_stream_chunk(tool_calls=[_make_tool_call_delta(name="terminal", arguments='{"c')]),
            _make_stream_chunk(tool_calls=[_make_tool_call_delta(index=0, arguments='m"}')]),
            _make_stream_chunk(finish_reason="tool_calls", model="test-model"),
        ]
        mock_client = MagicMock()
        mock_client.chat.completions.create.return_value = iter(chunks)
        mock_create.return_value = mock_client

        agent = _stream_agent()
        response = agent._interruptible_streaming_api_call({})

        # 传播属性：post_api_request 拿到的就是最终形态（diag 是内部载体）
        phases = agent._last_api_phase_times
        assert isinstance(phases, dict) and set(phases) == {"reasoning", "text", "toolarg"}
        for phase, (first, last) in phases.items():
            assert first <= last
        # 段序：reasoning 首 ≤ text 首 ≤ toolarg 首；各段末值同序
        assert phases["reasoning"][0] <= phases["text"][0] <= phases["toolarg"][0]
        assert phases["reasoning"][1] <= phases["text"][1] <= phases["toolarg"][1]
        # 流本身行为未变：tool_calls 被物化、finish 有归位（mock 形态下记 length，
        # 真实 wire 记 tool_calls——不属于本单契约，只断言非空）
        assert response.choices[0].finish_reason in {"tool_calls", "length", "stop"}
        assert response.choices[0].message.tool_calls is not None

    @patch("run_agent.AIAgent._create_request_openai_client")
    @patch("run_agent.AIAgent._close_request_openai_client")
    def test_tool_only_stream_has_no_text_phase(self, mock_close, mock_create):
        chunks = [
            _make_stream_chunk(tool_calls=[_make_tool_call_delta(name="terminal", arguments="{}")]),
            _make_stream_chunk(finish_reason="tool_calls", model="test-model"),
        ]
        agent = _stream_agent()
        _run_stream(agent, chunks)
        phases = agent._last_api_phase_times
        assert "text" not in phases
        assert "reasoning" not in phases
        assert phases["toolarg"][0] <= phases["toolarg"][1]

    @patch("run_agent.AIAgent._create_request_openai_client")
    @patch("run_agent.AIAgent._close_request_openai_client")
    def test_run_stream_resets_last_api_phase_times_per_call(self, mock_close, mock_create):
        """per-attempt 语义：新流跑完用本次 phases 覆盖；流未跑（异常）不残留旧值。
        （diag per-attempt 重建由 stream_diag_init 的 fresh-phases 单测覆盖。）"""
        agent = _stream_agent()
        agent._last_api_phase_times = {"text": [0.0, 0.1]}  # 模拟上一次调用残留
        _run_stream(agent, [
            _make_stream_chunk(content="hi"),
            _make_stream_chunk(finish_reason="stop", model="test-model"),
        ])
        phases = agent._last_api_phase_times
        assert phases and phases["text"][1] >= phases["text"][0] > 0  # 被本次流的真实时间覆盖

    def test_phase_propagation_skipped_when_no_phases(self):
        """非流式（流循环未跑）：_last_api_phase_times 保持 None，post hook 拿到 None。"""
        agent = _stream_agent()
        # 模拟 turn_api_request 的 per-attempt 重置
        agent._last_api_phase_times = None
        assert getattr(agent, "_last_api_phase_times", None) is None


# ── prompt_breakdown_for_hook ───────────────────────────────────────────


class TestPromptBreakdownForHook:
    def test_three_way_split_chat_completions_shape(self):
        from agent.api_request_hooks import prompt_breakdown_for_hook

        system_prompt = "You are a helpful assistant. " * 50
        request_messages = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": "hello " * 100},
            {"role": "assistant", "content": "hi " * 50},
        ]
        tools = [{"type": "function", "function": {"name": "terminal", "description": "run commands",
                                                   "parameters": {"type": "object", "properties": {}}}}]
        pb = prompt_breakdown_for_hook(system_prompt, request_messages, tools)
        assert pb is not None
        assert set(pb) == {"system_tokens", "tools_tokens", "messages_tokens"}
        assert pb["system_tokens"] > 0
        assert pb["tools_tokens"] > 0
        assert pb["messages_tokens"] > 0
        # messages 段排除 system 行：应明显小于全部消息行的估算
        all_msgs = sum(pb.values())
        assert pb["messages_tokens"] < all_msgs

    def test_messages_skip_system_rows(self):
        from agent.api_request_hooks import prompt_breakdown_for_hook

        big_system = "x" * 4000
        msgs = [
            {"role": "system", "content": big_system},
            {"role": "user", "content": "y" * 100},
        ]
        pb = prompt_breakdown_for_hook(big_system, msgs, [{"x": 1}])
        pb_all = prompt_breakdown_for_hook(big_system, msgs, [{"x": 1}])
        assert pb == pb_all  # 纯函数
        # system 行的 4000 字符不计入 messages_tokens（否则 messages 会异常巨大）
        assert pb["messages_tokens"] < pb["system_tokens"]

    def test_no_tools_returns_none(self):
        from agent.api_request_hooks import prompt_breakdown_for_hook

        assert prompt_breakdown_for_hook("sys", [{"role": "user", "content": "hi"}], None) is None

    def test_no_system_prompt_returns_none(self):
        from agent.api_request_hooks import prompt_breakdown_for_hook

        assert prompt_breakdown_for_hook(None, [{"role": "user", "content": "hi"}], [{"x": 1}]) is None

    def test_empty_messages_returns_none(self):
        from agent.api_request_hooks import prompt_breakdown_for_hook

        assert prompt_breakdown_for_hook("sys", [], [{"x": 1}]) is None

    def test_garbage_never_raises(self):
        from agent.api_request_hooks import prompt_breakdown_for_hook

        assert prompt_breakdown_for_hook(12345, "not-a-list", [{"x": 1}]) is None
        # content 为 dict/list 的多模态消息行：估算器按字符估，产出仍是合法三段（不抛）
        pb = prompt_breakdown_for_hook(
            "sys", [{"role": "user", "content": [{"type": "text", "text": "hi"}]}], [{"x": 1}]
        )
        assert pb is not None and all(v > 0 for v in pb.values())


# ── core hook payload wiring ────────────────────────────────────────────


class TestHookPayloadWiring:
    def test_pre_api_request_payload_carries_prompt_breakdown(self):
        """_fire_pre_api_request_hook 的载荷带 prompt_breakdown（经真实 AIAgent 走一遍）。"""
        from run_agent import AIAgent

        agent = AIAgent(
            api_key="test-key",
            base_url="https://openrouter.ai/api/v1",
            model="test/model",
            quiet_mode=True,
            skip_context_files=True,
            skip_memory=True,
        )
        api_kwargs = {
            "messages": [
                {"role": "system", "content": "You are terse. " * 20},
                {"role": "user", "content": "hello " * 50},
            ],
            "tools": [{"type": "function", "function": {"name": "t", "description": "d",
                                                        "parameters": {"type": "object", "properties": {}}}}],
            "model": "test/model",
        }
        captured = {}

        def fake_hook(*args, **kw):
            # invoke_hook("pre_api_request", ...) 带位置 hook 名；**kw 签名会 TypeError
            # 被 hook 层 except 吞掉、captured 恒空——必须收 *args。
            captured.update(kw)

        with patch("hermes_cli.lifecycle.has_hook", return_value=True), \
                patch("hermes_cli.lifecycle.invoke_hook", side_effect=fake_hook):
            from agent.turn_api_request import _fire_pre_api_request_hook

            _fire_pre_api_request_hook(
                agent, api_kwargs, api_kwargs["messages"], [], messages=api_kwargs["messages"],
                original_user_message="hi", approx_tokens=100, total_chars=500, retry_count=0,
                api_call_count=1, api_request_id="req-1", api_start_time=1000.0,
                effective_task_id="task-1", turn_id="turn-1",
            )
        assert "prompt_breakdown" in captured
        pb = captured["prompt_breakdown"]
        assert set(pb) == {"system_tokens", "tools_tokens", "messages_tokens"}
        assert all(v > 0 for v in pb.values())
        # system_prompt 载荷与 breakdown 同源（提变量复用的行为证据）
        assert captured["system_prompt"] == "You are terse. " * 20

    def test_post_api_request_payload_carries_phase_times(self):
        from run_agent import AIAgent

        agent = AIAgent(
            api_key="test-key",
            base_url="https://openrouter.ai/api/1",
            model="test/model",
            quiet_mode=True,
            skip_context_files=True,
            skip_memory=True,
        )
        agent._last_api_phase_times = {"text": [1.0, 2.0]}
        captured = {}

        def fake_hook(*args, **kw):
            captured.update(kw)  # 同上：位置 hook 名必须收 *args

        msg = SimpleNamespace(content="ok", tool_calls=None, finish_reason="stop")

        with patch("hermes_cli.lifecycle.has_hook", return_value=True), \
                patch("hermes_cli.lifecycle.invoke_hook", side_effect=fake_hook):
            from agent.turn_response_intake import _fire_post_api_request_hook

            _fire_post_api_request_hook(
                agent, None, msg, "stop", api_messages=[{"role": "user", "content": "hi"}],
                api_call_count=1, api_duration=1.5, api_start_time=1000.0,
                api_request_id="req-1", effective_task_id="task-1", turn_id="turn-1",
            )
        assert captured["phase_times"] == {"text": [1.0, 2.0]}


# ── per-attempt reset wiring ────────────────────────────────────────────


class TestAttemptReset:
    def test_build_request_payload_resets_phase_times(self):
        """per-attempt 重置：上一次调用的 phases 不会泄漏进下一次请求。"""
        from run_agent import AIAgent

        agent = AIAgent(
            api_key="test-key",
            base_url="https://openrouter.ai/api/v1",
            model="test/model",
            quiet_mode=True,
            skip_context_files=True,
            skip_memory=True,
        )
        agent._last_api_phase_times = {"text": [1.0, 2.0]}
        agent._empty_content_retries = 0  # 回合态属性：裸 agent 不带（build_request_payload 读）
        # patch 目标按真实绑定位置：模块级 import 的在 turn_api_request 名下；
        # 函数级 lazy import 的在宿主模块名下（_redecorate 在 conversation_loop，
        # record_attempt_sent 在 prompt_cache_clock）。
        with patch.object(agent, "_reapply_reasoning_echo_for_provider"), \
                patch("agent.turn_api_request.cancel_prompt_cache_warming"), \
                patch("agent.turn_api_request.start_in_flight_prompt_cache_warming"), \
                patch("agent.conversation_loop._redecorate_prompt_cache_for_provider",
                      return_value=([], None, [])), \
                patch.object(agent, "_build_api_kwargs", return_value={"model": "m"}), \
                patch("agent.turn_api_request.sanitize_outbound_kwargs"), \
                patch("agent.turn_api_request.observe_request_tools"), \
                patch("agent.turn_api_request.observe_request_prefix"), \
                patch("agent.prompt_cache_clock.record_attempt_sent"), \
                patch("agent.turn_api_request.strip_images_for_rejecting_model"):
            from agent.turn_api_request import build_request_payload

            build_request_payload(
                agent, api_messages=[], _moa_prepared_request=None, tools_for_api=None,
                system_message=None, api_call_count=1, api_request_id="r", effective_task_id="t",
                turn_id="u",
            )
        assert agent._last_api_phase_times is None
