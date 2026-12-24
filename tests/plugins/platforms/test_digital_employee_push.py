"""数字员工平台 —— 主动发消息（虚拟消息发送接口 virtualSendMsg）。

协议按官方接口文档（2026-11-25）：Header 带 ``Authorization: <keyId>``（裸值）；
响应 ``{"code","message","result"}`` **code=="0" 才算成功**；5xx / token 过期(code="5")
/ 网络异常重试 1 次；``sendContent`` ≤ 20000 字符（超长切分按序发多条）。
payload 恒带 ``fullOutPut: "Y"``；``channelFlag`` 可配（默认 BOT，空串不发该字段）。
群聊按 ``groupName`` 寻址，私聊按 ``sendToUser`` 寻址。
"""

from __future__ import annotations

import json

import httpx
import pytest

from plugins.platforms.digital_employee.config import YAML_ENV_SPEC, load_config
from plugins.platforms.digital_employee.push import (
    MAX_SEND_CONTENT,
    WeChatPushClient,
)


def _client(
    handler,
    url: str = "http://push.example/api",
    key: str = "KID",
    channel_flag: str = "",
) -> WeChatPushClient:
    return WeChatPushClient(
        url=url,
        key_id=key,
        channel_flag=channel_flag,
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )


def _ok(result: str = "mid-1") -> httpx.Response:
    return httpx.Response(200, json={"code": "0", "message": "执行成功", "result": result})


def test_disabled_without_url_or_key():
    assert WeChatPushClient(url="", key_id="K").enabled is False
    assert WeChatPushClient(url="http://x", key_id="").enabled is False
    assert WeChatPushClient(url="http://x", key_id="K").enabled is True


@pytest.mark.asyncio
async def test_group_message_base_payload_without_channel_flag():
    """未配 channel_flag：payload = 寻址字段 + 恒带 fullOutPut，无 channelFlag。"""
    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(json.loads(request.content))
        return _ok()

    result = await _client(handler).send_group(group_name="运维群", content="hello", at_users="a,b")
    assert result.ok is True
    assert seen == {
        "keyId": "KID",
        "sendContent": "hello",
        "groupName": "运维群",
        "atUserList": ["a", "b"],
        "fullOutPut": "Y",
    }


@pytest.mark.asyncio
async def test_authorization_header_carries_the_raw_key():
    """接口规范：Header 带 Authorization；平台侧口径 = 裸 keyId，无 Bearer 前缀。"""
    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["auth"] = request.headers.get("Authorization")
        return _ok()

    result = await _client(handler, key="my-key-123").send_private(user_name="zhangsan(张三)", content="hi")
    assert result.ok is True
    assert seen["auth"] == "my-key-123"
    assert "Bearer" not in str(seen["auth"])


@pytest.mark.asyncio
async def test_private_message_uses_send_to_user():
    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(json.loads(request.content))
        return _ok()

    result = await _client(handler).send_private(user_name="zhangsan(张三)", content="hi")
    assert result.ok is True
    assert seen == {
        "keyId": "KID",
        "sendContent": "hi",
        "sendToUser": "zhangsan(张三)",
        "fullOutPut": "Y",
    }


@pytest.mark.asyncio
async def test_channel_flag_bot_group_payload_full_equality():
    """channel_flag="BOT"：群聊 payload 全等 = 寻址字段 + fullOutPut=Y + channelFlag=BOT。"""
    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(json.loads(request.content))
        return _ok()

    result = await _client(handler, channel_flag="BOT").send_group(
        group_name="运维群", content="hello", at_users="a,b"
    )
    assert result.ok is True
    assert seen == {
        "keyId": "KID",
        "sendContent": "hello",
        "groupName": "运维群",
        "atUserList": ["a", "b"],
        "fullOutPut": "Y",
        "channelFlag": "BOT",
    }


@pytest.mark.asyncio
async def test_empty_channel_flag_omits_the_field_but_keeps_full_output():
    """channel_flag=""（显式空串）：不发 channelFlag 字段，fullOutPut 仍在。"""
    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(json.loads(request.content))
        return _ok()

    result = await _client(handler, channel_flag="").send_group(group_name="g", content="x")
    assert result.ok is True
    assert "channelFlag" not in seen
    assert seen["fullOutPut"] == "Y"


@pytest.mark.asyncio
async def test_custom_channel_flag_is_passed_through_verbatim():
    """channel_flag="DELEGATED"：原样透传（数字人通道），不做白名单改写。"""
    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(json.loads(request.content))
        return _ok()

    result = await _client(handler, channel_flag="DELEGATED").send_group(group_name="g", content="x")
    assert result.ok is True
    assert seen["channelFlag"] == "DELEGATED"
    assert seen["fullOutPut"] == "Y"


@pytest.mark.asyncio
async def test_private_payload_carries_full_output_and_channel_flag():
    """私聊路径与群聊同一接口：两个字段同样生效。"""
    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(json.loads(request.content))
        return _ok()

    result = await _client(handler, channel_flag="BOT").send_private(
        user_name="zhangsan(张三)", content="hi"
    )
    assert result.ok is True
    assert seen == {
        "keyId": "KID",
        "sendContent": "hi",
        "sendToUser": "zhangsan(张三)",
        "fullOutPut": "Y",
        "channelFlag": "BOT",
    }


def test_load_config_defaults_push_channel_flag_to_bot(monkeypatch):
    """未配置 → 默认 BOT 通道。"""
    monkeypatch.delenv("DIGITAL_EMPLOYEE_PUSH_CHANNEL_FLAG", raising=False)
    assert load_config({}).push_channel_flag == "BOT"


def test_load_config_explicit_blank_extra_means_no_channel_flag(monkeypatch):
    """显式配置空串 = 不发 channelFlag 字段（blank 是清除语义，不是未设置）。"""
    monkeypatch.delenv("DIGITAL_EMPLOYEE_PUSH_CHANNEL_FLAG", raising=False)
    assert load_config({"pushChannelFlag": ""}).push_channel_flag == ""


def test_load_config_extra_value_is_normalized_and_passed_through(monkeypatch):
    monkeypatch.delenv("DIGITAL_EMPLOYEE_PUSH_CHANNEL_FLAG", raising=False)
    assert load_config({"pushChannelFlag": "DELEGATED"}).push_channel_flag == "DELEGATED"
    assert load_config({"pushChannelFlag": " BOT "}).push_channel_flag == "BOT"


def test_load_config_env_overrides_extra(monkeypatch):
    """env 优先于 extra（平台配置链不变式）。"""
    monkeypatch.setenv("DIGITAL_EMPLOYEE_PUSH_CHANNEL_FLAG", "DELEGATED")
    assert load_config({"pushChannelFlag": "BOT"}).push_channel_flag == "DELEGATED"


def test_yaml_env_spec_carries_underscored_push_channel_flag_row():
    """桥接表必须用带下划线的文档 env 名（key.upper() 生成的是 PUSHCHANNELFLAG）。"""
    assert ("pushChannelFlag", "DIGITAL_EMPLOYEE_PUSH_CHANNEL_FLAG", "str") in YAML_ENV_SPEC


def test_yaml_env_spec_carries_underscored_push_url_and_key_id_rows():
    """DPMS 569964 现场：pushUrl/pushKeyId 同雷——生产 env 配了带下划线的文档名，
    通用生成器的 PUSHURL/PUSHKEYID 对不上 → push_enabled False → 超时回复全丢。"""
    assert ("pushUrl", "DIGITAL_EMPLOYEE_PUSH_URL", "str") in YAML_ENV_SPEC
    assert ("pushKeyId", "DIGITAL_EMPLOYEE_PUSH_KEY_ID", "str") in YAML_ENV_SPEC


def test_load_config_reads_underscored_push_env_over_broken_extra(monkeypatch):
    """现场形态回归：extra 是装配键段的空占位，env 带下划线文档名有真实值——env 必须命中。"""
    monkeypatch.setenv("DIGITAL_EMPLOYEE_PUSH_URL", "http://9.41.1.7:1377/pros-chatbot/third/virtualSendMsgPlus")
    monkeypatch.setenv("DIGITAL_EMPLOYEE_PUSH_KEY_ID", "37152254c50db6ac5374daff140bab87")
    cfg = load_config({"pushUrl": "", "pushKeyId": ""})  # 装配键段的空占位不得挡住 env
    assert cfg.push_url == "http://9.41.1.7:1377/pros-chatbot/third/virtualSendMsgPlus"
    assert cfg.push_key_id == "37152254c50db6ac5374daff140bab87"
    assert cfg.push_enabled is True


@pytest.mark.asyncio
async def test_empty_at_list_is_sent_as_empty_array():
    """参考脚本对无 @ 的群消息也传 ``[]``，接口按此契约。"""
    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(json.loads(request.content))
        return _ok()

    await _client(handler).send_group(group_name="g", content="x")
    assert seen["atUserList"] == []


@pytest.mark.asyncio
async def test_business_code_zero_is_success_with_result_message_id():
    def handler(request: httpx.Request) -> httpx.Response:
        return _ok(result="d7d7b908e17a")

    result = await _client(handler).send_group(group_name="g", content="x")
    assert result.ok is True
    assert result.message_id == "d7d7b908e17a"


@pytest.mark.asyncio
async def test_success_without_result_yields_empty_message_id():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"code": "0", "message": "执行成功", "result": None})

    result = await _client(handler).send_group(group_name="g", content="x")
    assert result.ok is True
    assert result.message_id == ""


@pytest.mark.asyncio
async def test_invalid_key_code_nine_fails_without_retry():
    """code=9（当前key无效）是业务/凭证错误：不重试。"""
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(200, json={"code": "9", "message": "当前key无效", "result": None})

    result = await _client(handler).send_group(group_name="g", content="x")
    assert result.ok is False
    assert calls["n"] == 1
    assert "9" in result.error and "当前key无效" in result.error


@pytest.mark.asyncio
async def test_missing_param_code_three_fails_without_retry():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(200, json={"code": "3", "message": "参数缺失", "result": None})

    result = await _client(handler).send_group(group_name="g", content="x")
    assert result.ok is False
    assert calls["n"] == 1
    assert "3" in result.error


@pytest.mark.asyncio
async def test_token_expired_code_five_retries_once():
    """code=5（token过期）按文档可重试：恰好重试 1 次（共 2 次请求）。"""
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(200, json={"code": "5", "message": "token过期", "result": None})

    result = await _client(handler).send_group(group_name="g", content="x")
    assert result.ok is False
    assert calls["n"] == 2


@pytest.mark.asyncio
async def test_token_expired_retry_can_succeed():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(200, json={"code": "5", "message": "token过期", "result": None})
        return _ok(result="after-retry")

    result = await _client(handler).send_group(group_name="g", content="x")
    assert result.ok is True
    assert result.message_id == "after-retry"
    assert calls["n"] == 2


@pytest.mark.asyncio
async def test_http_5xx_is_retried_then_reported():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(500, text="boom")

    result = await _client(handler).send_group(group_name="g", content="x")
    assert result.ok is False
    assert calls["n"] == 2
    assert "500" in result.error


@pytest.mark.asyncio
async def test_http_4xx_fails_without_retry():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(400, text="bad")

    result = await _client(handler).send_group(group_name="g", content="x")
    assert result.ok is False
    assert calls["n"] == 1
    assert "400" in result.error


@pytest.mark.asyncio
async def test_non_json_success_body_fails():
    """HTTP 200 但响应体不是文档约定的 JSON：按失败处理，不重试。"""
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(200, text="ok")

    result = await _client(handler).send_group(group_name="g", content="x")
    assert result.ok is False
    assert calls["n"] == 1
    assert "not JSON" in result.error


@pytest.mark.asyncio
async def test_network_error_is_retried_and_returned_not_raised():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        raise httpx.ConnectError("refused")

    result = await _client(handler).send_group(group_name="g", content="x")
    assert result.ok is False
    assert calls["n"] == 2
    assert "failed" in result.error


@pytest.mark.asyncio
async def test_oversized_content_is_split_into_limited_chunks():
    """sendContent 终端限制 20000 字符：超长内容切多条按序发送。"""
    payloads: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        payloads.append(json.loads(request.content))
        return _ok(result=f"mid-{len(payloads)}")

    content = "x" * (MAX_SEND_CONTENT * 2 + 5000)  # 45000 字符 → 至少 3 片
    result = await _client(handler).send_group(group_name="g", content=content)
    assert result.ok is True
    assert len(payloads) >= 3
    assert all(len(p["sendContent"]) <= MAX_SEND_CONTENT for p in payloads)
    assert all(p["groupName"] == "g" for p in payloads)
    assert result.message_id == "mid-3"


@pytest.mark.asyncio
async def test_multi_chunk_partial_failure_reports_chunk_position():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return _ok()
        return httpx.Response(200, json={"code": "3", "message": "参数缺失", "result": None})

    content = "x" * (MAX_SEND_CONTENT * 2 + 5000)
    result = await _client(handler).send_group(group_name="g", content=content)
    assert result.ok is False
    assert "chunk 2/" in result.error
    assert calls["n"] == 2  # 第 2 片 code=3 不重试


@pytest.mark.asyncio
async def test_disabled_client_never_calls_network():
    def handler(request: httpx.Request) -> httpx.Response:  # pragma: no cover
        raise AssertionError("must not be called")

    client = WeChatPushClient(
        url="", key_id="", client=httpx.AsyncClient(transport=httpx.MockTransport(handler))
    )
    result = await client.send_group(group_name="g", content="x")
    assert result.ok is False
    assert "disabled" in result.error


# ── 报错日志契约：请求平台侧（virtualSendMsg）失败时，日志必须带完整请求路径与参数 ──
# 用户拍板（2026-12-24）：此前只把 error 文本上抛，url/payload 不落日志，平台侧对不上请求。


@pytest.mark.asyncio
async def test_http_failure_logs_url_and_params_with_keyid_redacted(caplog):
    import logging

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="boom")

    with caplog.at_level(logging.ERROR, logger="plugins.platforms.digital_employee.push"):
        result = await _client(handler).send_group(group_name="运维群", content="hello", at_users="a,b")
    assert result.ok is False
    assert "http://push.example/api" in caplog.text
    assert "运维群" in caplog.text
    assert "hello" in caplog.text
    assert "KID" not in caplog.text  # keyId 是凭据，日志必须脱敏


@pytest.mark.asyncio
async def test_business_code_failure_logs_url_and_params_with_keyid_redacted(caplog):
    import logging

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"code": "3", "message": "参数缺失", "result": None})

    with caplog.at_level(logging.ERROR, logger="plugins.platforms.digital_employee.push"):
        result = await _client(handler).send_private(user_name="zhangsan", content="hi")
    assert result.ok is False
    assert "http://push.example/api" in caplog.text
    assert "zhangsan" in caplog.text
    assert "KID" not in caplog.text
