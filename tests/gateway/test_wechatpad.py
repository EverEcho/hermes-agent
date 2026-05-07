from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from gateway.config import PlatformConfig
from gateway.platforms.base import SendResult
from gateway.platforms.wechatpad import WechatPadAdapter


@pytest.mark.asyncio
async def test_connect_rejects_same_host_credential_lock(monkeypatch):
    adapter = WechatPadAdapter(
        PlatformConfig(
            enabled=True,
            extra={
                "base_url": "http://127.0.0.1:8059",
                "key": "secret-key",
                "receive_mode": "websocket",
            },
        )
    )

    monkeypatch.setattr("gateway.platforms.wechatpad.AIOHTTP_AVAILABLE", True)
    monkeypatch.setattr("gateway.platforms.wechatpad.HTTPX_AVAILABLE", True)
    monkeypatch.setattr(
        "gateway.status.acquire_scoped_lock",
        lambda scope, identity, metadata=None: (False, {"pid": 4242}),
    )

    ok = await adapter.connect()

    assert ok is False
    assert adapter.fatal_error_code == "wechatpad_key_lock"
    assert adapter.has_fatal_error is True
    assert "already using this WechatPad credential" in adapter.fatal_error_message


@pytest.mark.asyncio
async def test_disconnect_releases_credential_lock(monkeypatch):
    adapter = WechatPadAdapter(
        PlatformConfig(
            enabled=True,
            extra={
                "base_url": "http://127.0.0.1:8059",
                "key": "secret-key",
                "receive_mode": "websocket",
            },
        )
    )
    adapter._credential_lock_identity = "http://127.0.0.1:8059|secret-key"
    adapter._http_client = SimpleNamespace(aclose=AsyncMock())

    released = []
    monkeypatch.setattr(
        "gateway.status.release_scoped_lock",
        lambda scope, identity: released.append((scope, identity)),
    )

    await adapter.disconnect()

    assert released == [("wechatpad-api-key", "http://127.0.0.1:8059|secret-key")]
    assert adapter._credential_lock_identity is None


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        ("answer<think>secret</think>done", "answerdone"),
        (
            "hello<think>secret<reasoning>nested</reasoning>still secret</think>world",
            "helloworld",
        ),
        ("现在我的 `<think>` 思考过程应该在后台运行。", "现在我的 `<think>` 思考过程应该在后台运行。"),
        ("代码块 ```<think>``` 不该被删，正文<think>secret</think>要删。", "代码块 ```<think>``` 不该被删，正文要删。"),
        ("visible</think>text", "visibletext"),
        ("visible<think>secret", "visible"),
    ],
)
def test_strip_thinking_tags_handles_balanced_and_broken_blocks(content, expected):
    assert WechatPadAdapter._strip_thinking_tags(content) == expected


def test_response_error_accepts_nested_wechatpad_send_success():
    payload = {
        "Code": 200,
        "Success": False,
        "Data": [
            {
                "isSendSuccess": True,
                "resp": {
                    "base_response": {"ret": 0, "errMsg": {}},
                    "chat_send_ret_list": [
                        {
                            "ret": 0,
                            "msgId": 0,
                            "clientMsgId": 1897514409,
                            "newMsgId": 3333167807178103629,
                        }
                    ],
                },
            }
        ],
    }

    assert WechatPadAdapter._response_error(payload) is None
    assert WechatPadAdapter._extract_response_message_id(payload) == "3333167807178103629"


def test_response_error_rejects_nested_wechatpad_send_failure():
    payload = {
        "Code": 200,
        "Success": False,
        "Data": [
            {
                "isSendSuccess": False,
                "resp": {"base_response": {"ret": -1, "errMsg": "blocked"}},
            }
        ],
    }

    assert "isSendSuccess=false" in WechatPadAdapter._response_error(payload)


@pytest.mark.asyncio
async def test_send_exec_approval_uses_plain_text_without_markdown_fence():
    adapter = WechatPadAdapter(PlatformConfig(enabled=True, extra={}))
    adapter.send = AsyncMock(return_value=SendResult(success=True, message_id="msg-1"))

    result = await adapter.send_exec_approval(
        chat_id="sunhao91",
        command='sudo pkill -9 chrome 2>/dev/null || pkill -9 chrome && echo "done"',
        session_key="wechatpad:sunhao91",
        description="force kill processes",
    )

    assert result.success is True
    sent_text = adapter.send.call_args.kwargs["content"]
    assert "```" not in sent_text
    assert "sudo pkill -9 chrome" in sent_text
    assert "/approve always" in sent_text


@pytest.mark.asyncio
async def test_send_splits_long_messages_instead_of_truncating(monkeypatch):
    adapter = WechatPadAdapter(PlatformConfig(enabled=True, extra={}))
    adapter._normalize_chat_id = lambda chat_id: chat_id

    sent_chunks = []

    async def fake_send_text_chunk(chat_id, content, *, at_wxid_list=None):
        sent_chunks.append((chat_id, content))
        return SendResult(success=True, message_id=f"msg-{len(sent_chunks)}")

    monkeypatch.setattr(adapter, "_send_text_chunk", fake_send_text_chunk)
    monkeypatch.setattr(
        adapter,
        "truncate_message",
        lambda content, max_length: ["first chunk", "second chunk"],
    )

    result = await adapter.send("wxid_123", "x" * 5000)

    assert result.success is True
    assert result.message_id == "msg-2"
    assert sent_chunks == [
        ("wxid_123", "first chunk"),
        ("wxid_123", "second chunk"),
    ]


@pytest.mark.asyncio
async def test_send_stops_on_first_failed_chunk(monkeypatch):
    adapter = WechatPadAdapter(PlatformConfig(enabled=True, extra={}))
    adapter._normalize_chat_id = lambda chat_id: chat_id

    sent_chunks = []

    async def fake_send_text_chunk(chat_id, content, *, at_wxid_list=None):
        sent_chunks.append((chat_id, content))
        if content == "chunk 2":
            return SendResult(success=False, error="blocked")
        return SendResult(success=True, message_id=f"msg-{len(sent_chunks)}")

    monkeypatch.setattr(adapter, "_send_text_chunk", fake_send_text_chunk)
    monkeypatch.setattr(
        adapter,
        "truncate_message",
        lambda content, max_length: ["chunk 1", "chunk 2", "chunk 3"],
    )

    result = await adapter.send("wxid_123", "hello")

    assert result.success is False
    assert result.error == "blocked"
    assert sent_chunks == [
        ("wxid_123", "chunk 1"),
        ("wxid_123", "chunk 2"),
    ]


@pytest.mark.asyncio
async def test_send_waits_between_chunks(monkeypatch):
    adapter = WechatPadAdapter(PlatformConfig(enabled=True, extra={"send_chunk_delay_seconds": 0.25}))
    adapter._normalize_chat_id = lambda chat_id: chat_id

    sent_chunks = []

    async def fake_send_text_chunk(chat_id, content, *, at_wxid_list=None):
        sent_chunks.append((chat_id, content))
        return SendResult(success=True, message_id=f"msg-{len(sent_chunks)}")

    sleep_calls = []

    async def fake_sleep(delay):
        sleep_calls.append(delay)

    monkeypatch.setattr(adapter, "_send_text_chunk", fake_send_text_chunk)
    monkeypatch.setattr(
        adapter,
        "truncate_message",
        lambda content, max_length: ["chunk 1", "chunk 2"],
    )
    monkeypatch.setattr("gateway.platforms.wechatpad.asyncio.sleep", fake_sleep)

    result = await adapter.send("wxid_123", "hello")

    assert result.success is True
    assert sent_chunks == [
        ("wxid_123", "chunk 1"),
        ("wxid_123", "chunk 2"),
    ]
    assert sleep_calls == [0.25]


@pytest.mark.asyncio
async def test_send_group_mention_prepends_visible_name_and_structured_at(monkeypatch):
    adapter = WechatPadAdapter(PlatformConfig(enabled=True, extra={}))
    adapter._normalize_chat_id = lambda chat_id: chat_id

    sent_chunks = []

    async def fake_send_text_chunk(chat_id, content, *, at_wxid_list=None):
        sent_chunks.append((chat_id, content, at_wxid_list))
        return SendResult(success=True, message_id="msg-1")

    monkeypatch.setattr(adapter, "_send_text_chunk", fake_send_text_chunk)

    result = await adapter.send(
        "123@chatroom",
        "好的，我知道了",
        metadata={
            "mention": {
                "user_id": "sunhao91",
                "display_name": "孙浩",
            }
        },
    )

    assert result.success is True
    assert sent_chunks == [
        ("123@chatroom", "@孙浩 好的，我知道了", ["sunhao91"]),
    ]


@pytest.mark.asyncio
async def test_send_group_mention_only_applies_to_first_chunk(monkeypatch):
    adapter = WechatPadAdapter(PlatformConfig(enabled=True, extra={}))
    adapter._normalize_chat_id = lambda chat_id: chat_id

    sent_chunks = []

    async def fake_send_text_chunk(chat_id, content, *, at_wxid_list=None):
        sent_chunks.append((chat_id, content, at_wxid_list))
        return SendResult(success=True, message_id=f"msg-{len(sent_chunks)}")

    monkeypatch.setattr(adapter, "_send_text_chunk", fake_send_text_chunk)
    monkeypatch.setattr(
        adapter,
        "truncate_message",
        lambda content, max_length: [content[:8], content[8:]],
    )

    result = await adapter.send(
        "123@chatroom",
        "这是一条很长的回复",
        metadata={
            "AtWxIDList": ["sunhao91"],
            "display_name": "孙浩",
        },
    )

    assert result.success is True
    assert sent_chunks == [
        ("123@chatroom", "@孙浩 这是一条", ["sunhao91"]),
        ("123@chatroom", "很长的回复", None),
    ]


def test_extract_outbound_mention_accepts_common_metadata_shapes():
    mention = WechatPadAdapter._extract_outbound_mention(
        {
            "target_user": {
                "wxid": "sunhao91",
                "nickname": "孙浩",
            }
        },
        "123@chatroom",
    )

    assert mention == {"wxids": ["sunhao91"], "display_name": "孙浩"}


def test_dm_policy_allowlist_blocks_unlisted_sender():
    adapter = WechatPadAdapter(
        PlatformConfig(enabled=True, extra={"dm_policy": "allowlist", "allow_from": ["wxid_allowed"]})
    )

    assert adapter._is_dm_allowed("wxid_blocked") is False
    assert adapter._is_dm_allowed("wxid_allowed") is True


def test_group_policy_allowlist_uses_group_allow_from():
    adapter = WechatPadAdapter(
        PlatformConfig(
            enabled=True,
            extra={"group_policy": "allowlist", "group_allow_from": ["123@chatroom"]},
        )
    )

    assert adapter._is_group_allowed("999@chatroom", "wxid_user") is False
    assert adapter._is_group_allowed("123@chatroom", "wxid_user") is True


@pytest.mark.asyncio
async def test_handle_inbound_message_respects_group_policy(monkeypatch):
    adapter = WechatPadAdapter(
        PlatformConfig(
            enabled=True,
            extra={"group_policy": "allowlist", "group_allow_from": ["allowed@chatroom"]},
        )
    )
    adapter.handle_message = AsyncMock()
    monkeypatch.setattr(adapter, "_extract_media", AsyncMock(return_value=([], [])))
    monkeypatch.setattr(adapter, "_remember_message_event", lambda event: None)
    monkeypatch.setattr(adapter, "_should_batch_text_event", lambda event: False)

    payload = {
        "from_user_name": "blocked@chatroom",
        "content": "wxid_user:\nhello",
        "new_msg_id": "123",
        "msg_type": 1,
        "create_time": "1710000000",
    }

    await adapter._handle_inbound_message(payload)

    adapter.handle_message.assert_not_called()


@pytest.mark.asyncio
async def test_send_text_chunk_retries_transient_errors(monkeypatch):
    adapter = WechatPadAdapter(PlatformConfig(enabled=True, extra={}))
    calls = []

    responses = iter(
        [
            RuntimeError("503 service unavailable"),
            {"Code": 200, "Success": True, "Data": {"msgId": "msg-2"}},
        ]
    )

    async def fake_request(method, api_path, payload):
        calls.append((method, api_path, payload))
        result = next(responses)
        if isinstance(result, Exception):
            raise result
        return result

    sleep_calls = []

    async def fake_sleep(delay):
        sleep_calls.append(delay)

    monkeypatch.setattr(adapter, "_request", fake_request)
    monkeypatch.setattr("gateway.platforms.wechatpad.asyncio.sleep", fake_sleep)

    result = await adapter._send_text_chunk("wxid_123", "hello")

    assert result.success is True
    assert result.message_id == "msg-2"
    assert len(calls) == 2
    assert sleep_calls == [1.0]


@pytest.mark.asyncio
async def test_send_text_chunk_includes_client_msg_id(monkeypatch):
    adapter = WechatPadAdapter(PlatformConfig(enabled=True, extra={}))
    captured = {}

    async def fake_request(method, api_path, payload):
        captured["method"] = method
        captured["api_path"] = api_path
        captured["payload"] = payload
        return {"Code": 200, "Success": True, "Data": {"msgId": "msg-1"}}

    monkeypatch.setattr(adapter, "_request", fake_request)

    result = await adapter._send_text_chunk("wxid_123", "hello")

    assert result.success is True
    item = captured["payload"]["MsgItem"][0]
    assert captured["method"] == "POST"
    assert captured["api_path"] == "/message/SendTextMessage"
    assert item["ToUserName"] == "wxid_123"
    assert item["TextContent"] == "hello"
    assert isinstance(item["ClientMsgId"], int)
