"""WechatPad platform adapter reference for Hermes.

This file is intended to be copied into a Hermes checkout at:
    gateway/platforms/wechatpad.py

It follows the adapter contract documented in:
    gateway/platforms/ADDING_A_PLATFORM.md

Minimal Hermes config example:

platforms:
  wechatpad:
    enabled: true
    extra:
      key: "YOUR_API_KEY"
      base_url: "http://127.0.0.1:8059"
      receive_mode: "websocket"  # websocket | webhook (webhook not implemented here)
      self_id: "wxid_yourself"   # optional, used to ignore self echoes
      allow_from: ["wxid_friend", "group:123@chatroom"]

Environment variables supported by this reference adapter:
  WECHATPAD_KEY
  WECHATPAD_BASE_URL
  WECHATPAD_RECEIVE_MODE
  WECHATPAD_SELF_ID
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import mimetypes
import os
import re
import shutil
import tempfile
import time
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from subprocess import PIPE, DEVNULL
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

try:
    import aiohttp

    AIOHTTP_AVAILABLE = True
except ImportError:
    AIOHTTP_AVAILABLE = False
    aiohttp = None  # type: ignore[assignment]

try:
    import httpx

    HTTPX_AVAILABLE = True
except ImportError:
    HTTPX_AVAILABLE = False
    httpx = None  # type: ignore[assignment]

try:
    import av  # type: ignore[import-not-found]

    AV_AVAILABLE = True
except ImportError:
    AV_AVAILABLE = False
    av = None  # type: ignore[assignment]

try:
    import pilk  # type: ignore[import-not-found]

    PILK_AVAILABLE = True
except ImportError:
    PILK_AVAILABLE = False
    pilk = None  # type: ignore[assignment]

try:
    from pydub import AudioSegment  # type: ignore[import-not-found]

    PYDUB_AVAILABLE = True
except ImportError:
    PYDUB_AVAILABLE = False
    AudioSegment = None  # type: ignore[assignment]

from gateway.config import Platform, PlatformConfig
from gateway.session import build_session_key
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
    cache_audio_from_bytes,
    cache_document_from_bytes,
    cache_image_from_bytes,
)
from hermes_constants import get_hermes_dir

logger = logging.getLogger(__name__)
_WECHATPAD_LOCK_SCOPE = "wechatpad-api-key"

DEFAULT_TIMEOUT_SECONDS = 20.0
HEARTBEAT_INTERVAL_SECONDS = 30.0
RECONNECT_BACKOFF = [2, 5, 10, 30, 60]
SEND_RETRY_DELAYS = [1.0, 2.0]
MAX_MESSAGE_LENGTH = 2000
DEDUP_WINDOW_SECONDS = 300
DEDUP_MAX_SIZE = 1000
DEFAULT_WEBHOOK_HOST = "127.0.0.1"
DEFAULT_WEBHOOK_PORT = 19876
DEFAULT_WEBHOOK_PATH = "/wechatpad/callback"
DEFAULT_TEXT_BATCH_DELAY_SECONDS = 0.6
DEFAULT_TEXT_BATCH_MAX_MESSAGES = 4
DEFAULT_TEXT_BATCH_MAX_CHARS = 4000
DEFAULT_SEND_CHUNK_DELAY_SECONDS = 0.35
DEFAULT_REF_INDEX_MAX_ENTRIES = 5000
REF_INDEX_TTL_SECONDS = 7 * 24 * 60 * 60
SILK_SUPPORTED_RATES = (8000, 12000, 16000, 24000, 32000, 44100, 48000)
DEFAULT_SILK_SAMPLE_RATE = 24000
_REASONING_TAG_NAMES = (
    "think",
    "thinking",
    "thought",
    "thoughts",
    "reasoning",
    "analysis",
    "reflection",
    "scratchpad",
    "REASONING_SCRATCHPAD",
)
_REASONING_TAG_PATTERN = "|".join(re.escape(name) for name in _REASONING_TAG_NAMES)
_REASONING_TAG_TOKEN_RE = re.compile(
    rf"</?(?:{_REASONING_TAG_PATTERN})\b[^>]*>",
    flags=re.IGNORECASE,
)

WECHAT_MSG_TEXT = 1
WECHAT_MSG_IMAGE = 3
WECHAT_MSG_VOICE = 34
WECHAT_MSG_VIDEO = 43
WECHAT_MSG_EMOJI = 47
WECHAT_MSG_APP = 49


def check_wechatpad_requirements() -> bool:
    """Check if runtime dependencies are available."""
    return AIOHTTP_AVAILABLE and HTTPX_AVAILABLE


def _coerce_list(value: Any) -> List[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [item.strip() for item in value.split(",") if item.strip()]
    if isinstance(value, (list, tuple, set)):
        return [str(item).strip() for item in value if str(item).strip()]
    return [str(value).strip()] if str(value).strip() else []


def _parse_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value != 0
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"true", "1", "yes", "on"}:
            return True
        if lowered in {"false", "0", "no", "off"}:
            return False
    return default


def _normalize_allow_entry(raw: str) -> str:
    value = str(raw).strip()
    value = re.sub(r"^wechatpad:", "", value, flags=re.IGNORECASE)
    return value.strip().lower()


def _entry_matches(entries: List[str], *targets: str) -> bool:
    normalized_targets = {str(t).strip().lower() for t in targets if str(t).strip()}
    for entry in entries:
        normalized = _normalize_allow_entry(entry)
        if normalized == "*" or normalized in normalized_targets:
            return True
    return False


def _markdown_code_ranges(content: str) -> List[Tuple[int, int]]:
    """Return inclusive markdown backtick spans that should be left untouched."""
    ranges: List[Tuple[int, int]] = []
    cursor = 0
    length = len(content)

    while cursor < length:
        if content[cursor] != "`":
            cursor += 1
            continue

        run_end = cursor
        while run_end < length and content[run_end] == "`":
            run_end += 1
        fence_len = run_end - cursor
        closing = content.find("`" * fence_len, run_end)
        if closing == -1:
            cursor = run_end
            continue

        ranges.append((cursor, closing + fence_len))
        cursor = closing + fence_len

    return ranges


class WechatPadAdapter(BasePlatformAdapter):
    """Hermes adapter backed by a WechatPad WebSocket + HTTP API."""

    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH
    SUPPORTS_MESSAGE_EDITING = False

    def __init__(self, config: PlatformConfig):
        super().__init__(config, Platform.WECHATPAD)

        extra = config.extra or {}
        self._key = str(extra.get("key") or os.getenv("WECHATPAD_KEY", "")).strip()
        self._base_url = str(
            extra.get("base_url")
            or extra.get("baseUrl")
            or os.getenv("WECHATPAD_BASE_URL", "")
        ).strip().rstrip("/")
        self._receive_mode = str(
            extra.get("receive_mode")
            or extra.get("receiveMode")
            or os.getenv("WECHATPAD_RECEIVE_MODE", "websocket")
        ).strip().lower()
        self._webhook_host = str(
            extra.get("webhook_host")
            or extra.get("webhookHost")
            or os.getenv("WECHATPAD_WEBHOOK_HOST", DEFAULT_WEBHOOK_HOST)
        ).strip() or DEFAULT_WEBHOOK_HOST
        self._webhook_port = int(
            extra.get("webhook_port")
            or extra.get("webhookPort")
            or os.getenv("WECHATPAD_WEBHOOK_PORT", str(DEFAULT_WEBHOOK_PORT))
        )
        self._webhook_path = str(
            extra.get("webhook_path")
            or extra.get("webhookPath")
            or os.getenv("WECHATPAD_WEBHOOK_PATH", DEFAULT_WEBHOOK_PATH)
        ).strip() or DEFAULT_WEBHOOK_PATH
        self._self_id = str(extra.get("self_id") or os.getenv("WECHATPAD_SELF_ID", "")).strip()
        self._dm_policy = str(
            extra.get("dm_policy") or os.getenv("WECHATPAD_DM_POLICY", "open")
        ).strip().lower()
        self._group_policy = str(
            extra.get("group_policy") or os.getenv("WECHATPAD_GROUP_POLICY", "open")
        ).strip().lower()
        self._allow_from = _coerce_list(extra.get("allow_from") or extra.get("allowFrom"))
        self._group_allow_from = _coerce_list(
            extra.get("group_allow_from")
            or extra.get("groupAllowFrom")
            or os.getenv("WECHATPAD_GROUP_ALLOWED_USERS", "")
        )
        self._text_batch_delay_seconds = float(
            extra.get("text_batch_delay_seconds")
            or extra.get("textBatchDelaySeconds")
            or os.getenv("WECHATPAD_TEXT_BATCH_DELAY_SECONDS", str(DEFAULT_TEXT_BATCH_DELAY_SECONDS))
        )
        self._text_batch_max_messages = int(
            extra.get("text_batch_max_messages")
            or extra.get("textBatchMaxMessages")
            or os.getenv("WECHATPAD_TEXT_BATCH_MAX_MESSAGES", str(DEFAULT_TEXT_BATCH_MAX_MESSAGES))
        )
        self._text_batch_max_chars = int(
            extra.get("text_batch_max_chars")
            or extra.get("textBatchMaxChars")
            or os.getenv("WECHATPAD_TEXT_BATCH_MAX_CHARS", str(DEFAULT_TEXT_BATCH_MAX_CHARS))
        )
        self._send_chunk_delay_seconds = float(
            extra.get("send_chunk_delay_seconds")
            or extra.get("sendChunkDelaySeconds")
            or os.getenv("WECHATPAD_SEND_CHUNK_DELAY_SECONDS", str(DEFAULT_SEND_CHUNK_DELAY_SECONDS))
        )
        self._allow_thinking_tags = bool(
            _parse_bool(
                extra.get("allow_thinking_tags")
                if "allow_thinking_tags" in extra
                else extra.get("allowThinkingTags", os.getenv("WECHATPAD_ALLOW_THINKING_TAGS", "false")),
                default=False,
            )
        )
        self._ref_index_max_entries = int(
            extra.get("ref_index_max_entries")
            or extra.get("refIndexMaxEntries")
            or os.getenv("WECHATPAD_REF_INDEX_MAX_ENTRIES", str(DEFAULT_REF_INDEX_MAX_ENTRIES))
        )

        self._session: Optional["aiohttp.ClientSession"] = None
        self._ws: Optional["aiohttp.ClientWebSocketResponse"] = None
        self._http_client: Optional["httpx.AsyncClient"] = None
        self._listen_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._webhook_runner: Optional[Any] = None
        self._webhook_site: Optional[Any] = None
        self._stopping = False
        self._seen_messages: Dict[str, float] = {}
        self._pending_text_batches: Dict[str, MessageEvent] = {}
        self._pending_text_batch_tasks: Dict[str, asyncio.Task] = {}
        self._ref_index: Dict[str, Dict[str, Any]] = {}
        self._ref_index_loaded = False
        self._ref_index_path = Path(get_hermes_dir("cache/wechatpad", "wechatpad")) / "ref-index.jsonl"
        self._credential_lock_identity: Optional[str] = None

    async def connect(self) -> bool:
        """Connect to WechatPad and start receiving messages."""
        if not AIOHTTP_AVAILABLE:
            message = "WechatPad startup failed: aiohttp not installed"
            self._set_fatal_error("wechatpad_missing_dependency", message, retryable=True)
            logger.warning("[%s] %s. Run: pip install aiohttp", self.name, message)
            return False
        if not HTTPX_AVAILABLE:
            message = "WechatPad startup failed: httpx not installed"
            self._set_fatal_error("wechatpad_missing_dependency", message, retryable=True)
            logger.warning("[%s] %s. Run: pip install httpx", self.name, message)
            return False
        if not self._key or not self._base_url:
            message = "WechatPad startup failed: WECHATPAD_KEY and WECHATPAD_BASE_URL are required"
            self._set_fatal_error("wechatpad_missing_credentials", message, retryable=True)
            logger.warning("[%s] %s", self.name, message)
            return False
        if self._receive_mode not in {"websocket", "webhook"}:
            message = "WechatPad adapter supports receive_mode 'websocket' or 'webhook' only"
            self._set_fatal_error("wechatpad_unsupported_receive_mode", message, retryable=False)
            logger.warning("[%s] %s", self.name, message)
            return False

        try:
            from gateway.status import acquire_scoped_lock

            self._credential_lock_identity = f"{self._base_url}|{self._key}"
            acquired, existing = acquire_scoped_lock(
                _WECHATPAD_LOCK_SCOPE,
                self._credential_lock_identity,
                metadata={"platform": self.platform.value, "receive_mode": self._receive_mode},
            )
            if not acquired:
                owner_pid = existing.get("pid") if isinstance(existing, dict) else None
                message = (
                    "Another local Hermes gateway is already using this WechatPad credential"
                    + (f" (PID {owner_pid})." if owner_pid else ".")
                    + " Stop the other gateway before starting a second WechatPad connection."
                )
                logger.error("[%s] %s", self.name, message)
                self._set_fatal_error("wechatpad_key_lock", message, retryable=False)
                return False

            self._http_client = httpx.AsyncClient(
                timeout=DEFAULT_TIMEOUT_SECONDS,
                follow_redirects=True,
            )
            if self._receive_mode == "websocket":
                self._session = aiohttp.ClientSession()
                await self._open_connection()
            else:
                await self._connect_webhook()
            self._mark_connected()
            self._stopping = False
            if self._receive_mode == "websocket":
                self._listen_task = asyncio.create_task(self._listen_loop())
                self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
                logger.info("[%s] Connected to %s", self.name, self._base_url)
            else:
                logger.info(
                    "[%s] Webhook server listening on http://%s:%d%s",
                    self.name,
                    self._webhook_host,
                    self._webhook_port,
                    self._webhook_path,
                )
            return True
        except Exception as exc:
            if self._credential_lock_identity:
                try:
                    from gateway.status import release_scoped_lock

                    release_scoped_lock(_WECHATPAD_LOCK_SCOPE, self._credential_lock_identity)
                except Exception:
                    pass
                self._credential_lock_identity = None
            message = f"WechatPad startup failed: {exc}"
            self._set_fatal_error("wechatpad_connect_error", message, retryable=True)
            logger.error("[%s] Failed to connect: %s", self.name, exc, exc_info=True)
            await self._cleanup_ws()
            await self._stop_webhook_server()
            if self._http_client:
                await self._http_client.aclose()
                self._http_client = None
            if self._session:
                await self._session.close()
                self._session = None
            return False

    async def disconnect(self) -> None:
        """Disconnect from WechatPad."""
        self._stopping = True
        self._mark_disconnected()

        for task in (self._listen_task, self._heartbeat_task):
            if task:
                task.cancel()
        for task in (self._listen_task, self._heartbeat_task):
            if task:
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.debug("[%s] Background task shutdown failed", self.name, exc_info=True)
        for task in list(self._pending_text_batch_tasks.values()):
            task.cancel()
        for task in list(self._pending_text_batch_tasks.values()):
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                logger.debug("[%s] Text batch shutdown failed", self.name, exc_info=True)

        self._listen_task = None
        self._heartbeat_task = None
        self._pending_text_batch_tasks.clear()
        self._pending_text_batches.clear()
        await self._cleanup_ws()
        await self._stop_webhook_server()

        if self._http_client:
            await self._http_client.aclose()
            self._http_client = None
        if self._session:
            await self._session.close()
            self._session = None
        if self._credential_lock_identity:
            try:
                from gateway.status import release_scoped_lock

                release_scoped_lock(_WECHATPAD_LOCK_SCOPE, self._credential_lock_identity)
            except Exception:
                logger.warning("[%s] Error releasing WechatPad credential lock", self.name, exc_info=True)
            self._credential_lock_identity = None

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send a plain text message via WechatPad."""
        del reply_to

        normalized_chat_id = self._normalize_chat_id(chat_id)
        if not normalized_chat_id:
            return SendResult(success=False, error="chat_id is required")

        original_content = (content or "").strip()
        content = original_content
        if not self._allow_thinking_tags:
            content = self._strip_thinking_tags(content)
        if not content:
            return SendResult(success=False, error="content is empty")

        formatted = self.format_message(content)
        mention = self._extract_outbound_mention(metadata, normalized_chat_id)
        if mention:
            formatted = self._prepend_visible_mention(formatted, mention["display_name"])
        chunks = self.truncate_message(formatted, self.MAX_MESSAGE_LENGTH)
        was_truncated = len(chunks) > 1
        logger.info(
            "[%s] Outbound text prepared for %s: original_len=%d stripped_len=%d formatted_len=%d chunks=%d truncated=%s allow_thinking_tags=%s mention=%s preview=%r",
            self.name,
            normalized_chat_id,
            len(original_content),
            len(content),
            len(formatted),
            len(chunks),
            was_truncated,
            self._allow_thinking_tags,
            mention,
            formatted[:500],
        )
        logger.debug("[%s] Outbound original text: %r", self.name, original_content)
        logger.debug("[%s] Outbound stripped text: %r", self.name, content)
        logger.debug("[%s] Outbound formatted text: %r", self.name, formatted)

        last_result = SendResult(success=False, error="No chunks")
        for idx, chunk in enumerate(chunks):
            at_wxid_list = mention["wxids"] if mention and idx == 0 else None
            last_result = await self._send_text_chunk(normalized_chat_id, chunk, at_wxid_list=at_wxid_list)
            if not last_result.success:
                return last_result
            if idx < len(chunks) - 1 and self._send_chunk_delay_seconds > 0:
                await asyncio.sleep(self._send_chunk_delay_seconds)

        return last_result

    async def _send_text_chunk(
        self,
        normalized_chat_id: str,
        content: str,
        *,
        at_wxid_list: Optional[List[str]] = None,
    ) -> SendResult:
        msg_item = {
            "ToUserName": normalized_chat_id,
            "ClientMsgId": self._next_client_msg_id(),
            "MsgType": 1,
            "TextContent": content,
        }
        if at_wxid_list:
            msg_item["AtWxIDList"] = list(at_wxid_list)
        payload = {"MsgItem": [msg_item]}

        response, error = await self._request_send_with_retry(
            "/message/SendTextMessage",
            payload,
            operation=f"text send to {normalized_chat_id}",
        )
        if error:
            logger.error(
                "[%s] SendTextMessage rejected for %s: error=%s response=%r preview=%r",
                self.name,
                normalized_chat_id,
                error,
                response,
                content[:500],
            )
            return SendResult(success=False, error=error, raw_response=response)

        message_id = self._extract_response_message_id(response) or uuid.uuid4().hex[:12]
        logger.info(
            "[%s] SendTextMessage succeeded for %s: message_id=%s response=%r",
            self.name,
            normalized_chat_id,
            message_id,
            response,
        )
        return SendResult(
            success=True,
            message_id=message_id,
            raw_response=response,
        )

    @staticmethod
    def _extract_outbound_mention(
        metadata: Optional[Dict[str, Any]],
        normalized_chat_id: str,
    ) -> Optional[Dict[str, Any]]:
        if not normalized_chat_id.endswith("@chatroom") or not isinstance(metadata, dict):
            return None

        def _coerce_ids(value: Any) -> List[str]:
            if isinstance(value, str):
                return [value.strip()] if value.strip() else []
            if isinstance(value, (list, tuple, set)):
                return [str(item).strip() for item in value if str(item).strip()]
            return []

        def _coerce_name(value: Any) -> str:
            return str(value or "").strip()

        def _from_mapping(candidate: Any) -> Optional[Dict[str, Any]]:
            if not isinstance(candidate, dict):
                return None
            wxids = []
            for key in (
                "AtWxIDList",
                "at_wxid_list",
                "atWxIdList",
                "mention_wxids",
                "mention_user_ids",
            ):
                wxids = _coerce_ids(candidate.get(key))
                if wxids:
                    break
            if not wxids:
                for key in ("mention_user_id", "mention_wxid", "at_wxid", "wxid", "user_id", "id"):
                    wxids = _coerce_ids(candidate.get(key))
                    if wxids:
                        break

            display_name = ""
            for key in ("mention_name", "display_name", "nickname", "user_name", "name"):
                display_name = _coerce_name(candidate.get(key))
                if display_name:
                    break

            if not wxids:
                return None
            return {"wxids": wxids, "display_name": display_name or wxids[0]}

        candidates: List[Any] = [metadata]
        for key in ("mention", "target_user", "reply_user", "user"):
            if key in metadata:
                candidates.append(metadata.get(key))

        mentions = metadata.get("mentions")
        if isinstance(mentions, (list, tuple)) and mentions:
            candidates.append(mentions[0])

        for candidate in candidates:
            parsed = _from_mapping(candidate)
            if parsed:
                return parsed

        return None

    @staticmethod
    def _prepend_visible_mention(content: str, display_name: str) -> str:
        clean_name = str(display_name or "").strip()
        clean_content = str(content or "").strip()
        if not clean_name:
            return clean_content

        prefix = f"@{clean_name}"
        if re.match(rf"^{re.escape(prefix)}(?:$|[\s\u2005])", clean_content):
            return clean_content
        if not clean_content:
            return prefix
        return f"{prefix} {clean_content}"

    @staticmethod
    def _next_client_msg_id() -> int:
        # WechatPad bridges often use a client-side id to deduplicate or order
        # rapid consecutive sends. Keep it unique per chunk without affecting
        # user-visible message content.
        return int(f"{int(time.time() * 1000)}{uuid.uuid4().int % 100000:05d}")

    async def _request_send_with_retry(
        self,
        api_path: str,
        payload: Dict[str, Any],
        *,
        operation: str,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        last_response: Optional[Dict[str, Any]] = None
        last_error: Optional[str] = None

        for attempt in range(len(SEND_RETRY_DELAYS) + 1):
            try:
                response = await self._request("POST", api_path, payload)
                error = self._response_error(response)
            except Exception as exc:
                response = None
                error = str(exc)

            if not error:
                return response, None

            last_response = response
            last_error = error
            if attempt >= len(SEND_RETRY_DELAYS) or not self._is_retryable_send_error(error):
                break

            delay = SEND_RETRY_DELAYS[attempt]
            logger.warning(
                "[%s] Transient WechatPad %s failure, retrying in %.1fs (attempt %d/%d): %s",
                self.name,
                operation,
                delay,
                attempt + 1,
                len(SEND_RETRY_DELAYS) + 1,
                error,
            )
            await asyncio.sleep(delay)

        return last_response, last_error

    @staticmethod
    def _is_retryable_send_error(error: str) -> bool:
        lowered = str(error or "").strip().lower()
        if not lowered:
            return False
        if any(
            marker in lowered
            for marker in (
                "invalid",
                "forbidden",
                "unauthorized",
                "not found",
                "bad request",
                "permission",
                "denied",
                "blocked",
                "ret=-",
                "issendsuccess=false",
            )
        ):
            return False
        return any(
            marker in lowered
            for marker in (
                "timeout",
                "timed out",
                "temporary",
                "temporarily",
                "try again",
                "server error",
                "internal error",
                "connection reset",
                "connection aborted",
                "connection refused",
                "connection closed",
                "network",
                "ssl",
                "502",
                "503",
                "504",
                "429",
                "too many requests",
                "unavailable",
                "gateway",
            )
        )

    async def send_exec_approval(
        self,
        chat_id: str,
        command: str,
        session_key: str,
        description: str = "dangerous command",
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send an approval prompt in a WeChat-friendly plain-text shape."""
        del session_key, metadata

        cmd_preview = command[:800] + "..." if len(command) > 800 else command
        text = (
            "Command approval required\n\n"
            "Command preview:\n"
            f"{cmd_preview}\n\n"
            f"Reason: {description}\n\n"
            "Reply /approve to execute, /approve session to approve this pattern "
            "for the session, /approve always to approve permanently, or /deny to cancel."
        )
        return await self.send(chat_id=chat_id, content=text)

    @staticmethod
    def _strip_thinking_tags(content: str) -> str:
        """Remove reasoning blocks/tags from user-facing outbound text."""
        if not content:
            return ""
        cleaned_parts: List[str] = []
        cursor = 0
        depth = 0
        code_ranges = _markdown_code_ranges(content)
        code_idx = 0

        for match in _REASONING_TAG_TOKEN_RE.finditer(content):
            while code_idx < len(code_ranges) and code_ranges[code_idx][1] <= match.start():
                code_idx += 1
            if code_idx < len(code_ranges):
                code_start, code_end = code_ranges[code_idx]
                if code_start <= match.start() < code_end:
                    continue

            if depth == 0 and match.start() > cursor:
                cleaned_parts.append(content[cursor:match.start()])

            token = match.group(0)
            if token.startswith("</"):
                depth = max(0, depth - 1)
            else:
                depth += 1
            cursor = match.end()

        if depth == 0 and cursor < len(content):
            cleaned_parts.append(content[cursor:])

        cleaned = "".join(cleaned_parts)
        cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
        return cleaned.strip()

    @staticmethod
    def extract_media(content: str) -> Tuple[List[Tuple[str, bool]], str]:
        """WechatPad-specific MEDIA extraction with placeholder/path validation."""
        media_files, cleaned = BasePlatformAdapter.extract_media(content)
        if not content:
            return [], cleaned

        media_pattern = re.compile(
            r'''[`"']?MEDIA:\s*(?P<path>`[^`\n]+`|"[^"\n]+"|'[^'\n]+'|(?:~/|/)\S+(?:[^\S\n]+\S+)*?\.(?:png|jpe?g|gif|webp|mp4|mov|avi|mkv|webm|ogg|opus|mp3|wav|m4a)(?=[\s`"',;:)\]}]|$)|\S+)[`"']?'''
        )
        has_voice_tag = "[[audio_as_voice]]" in content
        cleaned_text = content
        valid_media: List[Tuple[str, bool]] = []
        media_spans: List[Tuple[int, int]] = []

        for match in media_pattern.finditer(content):
            media_spans.append(match.span())
            path = match.group("path").strip()
            if len(path) >= 2 and path[0] == path[-1] and path[0] in "`\"'":
                path = path[1:-1].strip()
            path = path.lstrip("`\"'").rstrip("`\"',.;:)}]")
            if not path:
                continue
            expanded_path = os.path.expanduser(path)
            if not os.path.isfile(expanded_path):
                logger.debug("[%s] Ignoring invalid MEDIA path candidate: %s", Platform.WECHATPAD.value, path)
                continue
            valid_media.append((expanded_path, has_voice_tag))

        if media_spans:
            for start, end in reversed(media_spans):
                cleaned_text = cleaned_text[:start] + cleaned_text[end:]
        if has_voice_tag:
            cleaned_text = cleaned_text.replace("[[audio_as_voice]]", "")
        if media_spans or has_voice_tag:
            cleaned_text = re.sub(r"\n{3,}", "\n\n", cleaned_text).strip()

        return valid_media, cleaned_text

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        del chat_id, metadata

    async def send_image(
        self,
        chat_id: str,
        image_url: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        del reply_to, metadata
        try:
            logger.info("[%s] Preparing image send from url/path: %s", self.name, image_url)
            image_path = await self._coerce_remote_media_to_local(image_url, media_kind="image")
            return await self.send_image_file(chat_id=chat_id, image_path=image_path, caption=caption)
        except Exception as exc:
            fallback_text = f"{caption}\n{image_url}" if caption else image_url
            logger.warning("[%s] send_image fallback to text: %s", self.name, exc)
            return await self.send(chat_id=chat_id, content=fallback_text)

    async def send_image_file(
        self,
        chat_id: str,
        image_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        **kwargs,
    ) -> SendResult:
        del reply_to, kwargs
        normalized_chat_id = self._normalize_chat_id(chat_id)
        resolved = Path(image_path)
        image_bytes = resolved.read_bytes()
        logger.info(
            "[%s] Sending image file to %s: path=%s size=%d",
            self.name,
            normalized_chat_id,
            resolved,
            len(image_bytes),
        )
        payload = {
            "MsgItem": [
                {
                    "ToUserName": normalized_chat_id,
                    "MsgType": 2,
                    "ImageContent": base64.b64encode(image_bytes).decode("utf-8"),
                }
            ]
        }
        response, error = await self._request_send_with_retry(
            "/message/SendImageNewMessage",
            payload,
            operation=f"image send to {normalized_chat_id}",
        )
        if error:
            logger.error("[%s] SendImageNewMessage failed for %s: %s", self.name, resolved, error)
            return SendResult(success=False, error=error, raw_response=response)
        logger.info("[%s] SendImageNewMessage succeeded for %s", self.name, resolved)
        if caption:
            await self.send(chat_id=chat_id, content=caption)
        return SendResult(
            success=True,
            message_id=self._extract_response_message_id(response) or uuid.uuid4().hex[:12],
            raw_response=response,
        )

    async def send_document(
        self,
        chat_id: str,
        file_path: str,
        caption: Optional[str] = None,
        file_name: Optional[str] = None,
        reply_to: Optional[str] = None,
        **kwargs,
    ) -> SendResult:
        del reply_to, kwargs
        normalized_chat_id = self._normalize_chat_id(chat_id)
        resolved = Path(file_path)
        payload = {
            "MsgItem": [
                {
                    "ToUserName": normalized_chat_id,
                    "MsgType": 49,
                    "FileContent": base64.b64encode(resolved.read_bytes()).decode("utf-8"),
                    "FileName": file_name or resolved.name,
                }
            ]
        }
        response, error = await self._request_send_with_retry(
            "/message/SendFileMessage",
            payload,
            operation=f"document send to {normalized_chat_id}",
        )
        if error:
            return SendResult(success=False, error=error, raw_response=response)
        if caption:
            await self.send(chat_id=chat_id, content=caption)
        return SendResult(
            success=True,
            message_id=self._extract_response_message_id(response) or uuid.uuid4().hex[:12],
            raw_response=response,
        )

    async def send_video(
        self,
        chat_id: str,
        video_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        **kwargs,
    ) -> SendResult:
        del reply_to, kwargs
        normalized_chat_id = self._normalize_chat_id(chat_id)
        payload = {
            "MsgItem": [
                {
                    "ToUserName": normalized_chat_id,
                    "MsgType": 43,
                    "VideoContent": base64.b64encode(Path(video_path).read_bytes()).decode("utf-8"),
                    "VideoSecond": 0,
                }
            ]
        }
        response, error = await self._request_send_with_retry(
            "/message/SendVideoMessage",
            payload,
            operation=f"video send to {normalized_chat_id}",
        )
        if error:
            return SendResult(success=False, error=error, raw_response=response)
        if caption:
            await self.send(chat_id=chat_id, content=caption)
        return SendResult(
            success=True,
            message_id=self._extract_response_message_id(response) or uuid.uuid4().hex[:12],
            raw_response=response,
        )

    async def send_voice(
        self,
        chat_id: str,
        audio_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        **kwargs,
    ) -> SendResult:
        del reply_to, kwargs
        normalized_chat_id = self._normalize_chat_id(chat_id)
        resolved = Path(audio_path)
        try:
            voice_base64, voice_seconds = await self._coerce_voice_payload(resolved)
        except Exception as exc:
            logger.error("[%s] Voice conversion failed for %s: %s", self.name, audio_path, exc)
            return SendResult(success=False, error=str(exc))

        payload = {
            "ToUserName": normalized_chat_id,
            "VoiceData": voice_base64,
            "VoiceFormat": 4,
            "VoiceSecond": voice_seconds,
        }
        response, error = await self._request_send_with_retry(
            "/message/SendVoice",
            payload,
            operation=f"voice send to {normalized_chat_id}",
        )
        if error:
            return SendResult(success=False, error=error, raw_response=response)
        if caption:
            await self.send(chat_id=chat_id, content=caption)
        return SendResult(
            success=True,
            message_id=self._extract_response_message_id(response) or uuid.uuid4().hex[:12],
            raw_response=response,
        )

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        normalized = self._normalize_chat_id(chat_id)
        return {
            "chat_id": normalized,
            "name": normalized,
            "type": "group" if normalized.endswith("@chatroom") else "dm",
        }

    async def _coerce_voice_payload(self, audio_path: Path) -> Tuple[str, int]:
        if not audio_path.exists() or not audio_path.is_file():
            raise FileNotFoundError(f"voice file not found: {audio_path}")
        self._raise_if_non_audio_payload(audio_path)

        ext = audio_path.suffix.lower()
        if ext in {".silk", ".slk", ".slac", ".amr"}:
            voice_bytes = audio_path.read_bytes()
            if not voice_bytes:
                raise ValueError(f"voice file is empty: {audio_path}")
            return base64.b64encode(voice_bytes).decode("utf-8"), self._voice_seconds_from_native(audio_path)

        if not PILK_AVAILABLE:
            raise RuntimeError("pilk is required to convert audio into WechatPad silk voice format")

        silk_path: Optional[Path] = None
        pcm_path: Optional[Path] = None
        try:
            pcm_path, sample_rate = await self._any_to_pcm(audio_path)
            silk_path = pcm_path.with_suffix(".silk")
            await asyncio.to_thread(
                pilk.encode,
                str(pcm_path),
                str(silk_path),
                pcm_rate=sample_rate,
                tencent=True,
            )
            if not silk_path.exists():
                raise RuntimeError("pilk conversion finished without producing a silk file")
            voice_bytes = silk_path.read_bytes()
            if not voice_bytes:
                raise ValueError(f"generated silk file is empty: {silk_path}")
            duration_ms = await asyncio.to_thread(pilk.get_duration, str(silk_path))
            voice_seconds = self._duration_ms_to_seconds(duration_ms)
            return base64.b64encode(voice_bytes).decode("utf-8"), voice_seconds
        finally:
            for tmp in (pcm_path, silk_path):
                if tmp and tmp.exists():
                    try:
                        tmp.unlink()
                    except Exception:
                        logger.debug("[%s] Failed to remove temp voice file: %s", self.name, tmp, exc_info=True)

    async def _any_to_pcm(self, audio_path: Path) -> Tuple[Path, int]:
        target_rate = self._closest_silk_rate(DEFAULT_SILK_SAMPLE_RATE)
        if AV_AVAILABLE:
            converted = await asyncio.to_thread(self._any_to_pcm_with_av, audio_path, target_rate)
            if converted:
                return converted
        if PYDUB_AVAILABLE:
            converted = await asyncio.to_thread(self._any_to_pcm_with_pydub, audio_path, target_rate)
            if converted:
                return converted
        converted = await self._any_to_pcm_with_ffmpeg(audio_path, target_rate)
        if converted:
            return converted
        raise RuntimeError("failed to decode audio; install ffmpeg, or provide av/pydub for audio conversion")

    def _any_to_pcm_with_av(self, audio_path: Path, target_rate: int) -> Optional[Tuple[Path, int]]:
        if not AV_AVAILABLE or av is None:
            return None
        tmp_path = Path(tempfile.mkstemp(prefix="wechatpad-", suffix=".pcm")[1])
        try:
            with av.open(str(audio_path)) as in_container:
                in_stream = next((stream for stream in in_container.streams if stream.type == "audio"), None)
                if in_stream is None:
                    raise RuntimeError("no audio stream found")
                sample_rate = self._closest_silk_rate(in_stream.codec_context.sample_rate or target_rate)
                with av.open(str(tmp_path), "w", format="s16le") as out_container:
                    out_stream = out_container.add_stream("pcm_s16le", rate=sample_rate, layout="mono")
                    for frame in in_container.decode(in_stream):
                        frame.pts = None
                        for packet in out_stream.encode(frame):
                            out_container.mux(packet)
                    for packet in out_stream.encode(None):
                        out_container.mux(packet)
            if tmp_path.stat().st_size <= 0:
                raise RuntimeError("AV produced empty PCM output")
            return tmp_path, sample_rate
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            logger.debug("[%s] AV voice conversion failed for %s", self.name, audio_path, exc_info=True)
            return None

    def _any_to_pcm_with_pydub(self, audio_path: Path, target_rate: int) -> Optional[Tuple[Path, int]]:
        if not PYDUB_AVAILABLE or AudioSegment is None:
            return None
        tmp_path = Path(tempfile.mkstemp(prefix="wechatpad-", suffix=".pcm")[1])
        try:
            audio = AudioSegment.from_file(str(audio_path))
            audio = audio.set_frame_rate(target_rate).set_channels(1).set_sample_width(2)
            audio.export(str(tmp_path), format="s16le")
            if tmp_path.stat().st_size <= 0:
                raise RuntimeError("pydub produced empty PCM output")
            return tmp_path, target_rate
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            logger.debug("[%s] pydub voice conversion failed for %s", self.name, audio_path, exc_info=True)
            return None

    async def _any_to_pcm_with_ffmpeg(self, audio_path: Path, target_rate: int) -> Optional[Tuple[Path, int]]:
        ffmpeg_bin = shutil.which("ffmpeg")
        if not ffmpeg_bin:
            return None
        fd, tmp_name = tempfile.mkstemp(prefix="wechatpad-", suffix=".pcm")
        os.close(fd)
        tmp_path = Path(tmp_name)
        proc = await asyncio.create_subprocess_exec(
            ffmpeg_bin,
            "-y",
            "-loglevel",
            "error",
            "-i",
            str(audio_path),
            "-f",
            "s16le",
            "-acodec",
            "pcm_s16le",
            "-ac",
            "1",
            "-ar",
            str(target_rate),
            str(tmp_path),
            stdout=DEVNULL,
            stderr=PIPE,
        )
        _, stderr = await proc.communicate()
        if proc.returncode != 0:
            tmp_path.unlink(missing_ok=True)
            logger.debug(
                "[%s] ffmpeg voice conversion failed for %s: %s",
                self.name,
                audio_path,
                stderr.decode("utf-8", errors="ignore").strip()[:500],
            )
            return None
        if tmp_path.stat().st_size <= 0:
            tmp_path.unlink(missing_ok=True)
            return None
        return tmp_path, target_rate

    @staticmethod
    def _closest_silk_rate(sample_rate: int) -> int:
        if sample_rate in SILK_SUPPORTED_RATES:
            return sample_rate
        return min(SILK_SUPPORTED_RATES, key=lambda candidate: abs(candidate - sample_rate))

    @staticmethod
    def _duration_ms_to_seconds(duration_ms: Any) -> int:
        try:
            duration = float(duration_ms)
        except Exception:
            return 1
        if duration <= 0:
            return 1
        return max(1, round(duration / 1000))

    def _voice_seconds_from_native(self, audio_path: Path) -> int:
        if not PILK_AVAILABLE or pilk is None:
            return 1
        try:
            duration_ms = pilk.get_duration(str(audio_path))
        except Exception:
            return 1
        return self._duration_ms_to_seconds(duration_ms)

    @staticmethod
    def _raise_if_non_audio_payload(audio_path: Path) -> None:
        try:
            size = audio_path.stat().st_size
        except OSError:
            return
        if size <= 0:
            raise ValueError(f"audio file is empty: {audio_path}")
        if size > 4096:
            return

        try:
            head = audio_path.read_bytes()
        except OSError:
            return
        stripped = head.lstrip()
        if not stripped:
            raise ValueError(f"audio file is empty: {audio_path}")
        if stripped[:1] not in {b"{", b"["}:
            return
        try:
            payload = json.loads(stripped.decode("utf-8", errors="strict"))
        except Exception:
            return
        if isinstance(payload, dict):
            message = str(payload.get("message") or payload.get("error") or payload.get("detail") or "").strip()
            code = payload.get("code")
            if message:
                if code not in (None, ""):
                    raise RuntimeError(f"audio file contains API error payload instead of audio: code={code}, message={message}")
                raise RuntimeError(f"audio file contains API error payload instead of audio: {message}")
            raise RuntimeError("audio file contains JSON payload instead of audio")

    async def _open_connection(self) -> None:
        if not self._session:
            raise RuntimeError("aiohttp session not initialized")
        ws_url = f"{self._base_url.replace('http://', 'ws://').replace('https://', 'wss://')}/ws?key={self._key}"
        self._ws = await self._session.ws_connect(ws_url, heartbeat=HEARTBEAT_INTERVAL_SECONDS)

    async def _cleanup_ws(self) -> None:
        if self._ws:
            await self._ws.close()
            self._ws = None

    async def _stop_webhook_server(self) -> None:
        if self._webhook_runner is None:
            return
        try:
            await self._webhook_runner.cleanup()
        finally:
            self._webhook_runner = None
            self._webhook_site = None

    async def _connect_webhook(self) -> None:
        if not AIOHTTP_AVAILABLE or aiohttp is None:
            raise RuntimeError("aiohttp not installed; webhook mode unavailable")
        app = aiohttp.web.Application()
        app.router.add_post(self._webhook_path, self._handle_webhook_request)
        self._webhook_runner = aiohttp.web.AppRunner(app)
        await self._webhook_runner.setup()
        self._webhook_site = aiohttp.web.TCPSite(
            self._webhook_runner,
            self._webhook_host,
            self._webhook_port,
        )
        await self._webhook_site.start()

    async def _heartbeat_loop(self) -> None:
        while not self._stopping:
            try:
                await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)
                if self._ws and not self._ws.closed:
                    await self._ws.ping()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("[%s] Heartbeat failed", self.name, exc_info=True)

    async def _listen_loop(self) -> None:
        attempt = 0
        while not self._stopping:
            try:
                if not self._ws or self._ws.closed:
                    await self._open_connection()
                    self._mark_connected()
                    attempt = 0

                assert self._ws is not None
                msg = await self._ws.receive()
                if msg.type == aiohttp.WSMsgType.TEXT:
                    await self._handle_ws_payload(msg.data)
                elif msg.type == aiohttp.WSMsgType.BINARY:
                    logger.debug("[%s] Ignoring binary websocket payload", self.name)
                elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    raise RuntimeError(f"websocket closed: {msg.type}")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._stopping:
                    return
                wait = RECONNECT_BACKOFF[min(attempt, len(RECONNECT_BACKOFF) - 1)]
                attempt += 1
                logger.warning("[%s] Listen loop error, reconnecting in %ss: %s", self.name, wait, exc)
                await self._cleanup_ws()
                self._mark_disconnected()
                await asyncio.sleep(wait)

    async def _handle_ws_payload(self, raw_text: str) -> None:
        try:
            payload = json.loads(raw_text)
        except Exception:
            logger.debug("[%s] Failed to decode websocket payload: %s", self.name, raw_text[:400])
            return

        if not isinstance(payload, dict):
            return
        if self._looks_like_status_event(payload):
            return

        await self._handle_inbound_message(payload)

    async def _handle_webhook_request(self, request: Any) -> Any:
        if aiohttp is None:
            raise RuntimeError("aiohttp not available")
        try:
            payload = await request.json()
        except Exception:
            return aiohttp.web.json_response({"ok": False, "error": "invalid json"}, status=400)

        if not isinstance(payload, dict):
            return aiohttp.web.json_response({"ok": False, "error": "invalid payload"}, status=400)

        try:
            await self._handle_inbound_message(payload)
        except Exception as exc:
            logger.error("[%s] Webhook payload handling failed: %s", self.name, exc, exc_info=True)
            return aiohttp.web.json_response({"ok": False, "error": str(exc)}, status=500)

        return aiohttp.web.json_response({"ok": True})

    def _looks_like_status_event(self, payload: Dict[str, Any]) -> bool:
        if "Code" in payload and "Success" in payload:
            return True
        if "event" in payload and "data" in payload:
            return True
        return False

    async def _handle_inbound_message(self, payload: Dict[str, Any]) -> None:
        from_user = self._nested_str(payload, "from_user_name", "str")
        to_user = self._nested_str(payload, "to_user_name", "str")
        content = self._nested_str(payload, "content", "str")
        message_id = str(payload.get("new_msg_id") or payload.get("msg_id") or "").strip()

        if not from_user or not message_id:
            return
        if self._self_id and from_user == self._self_id:
            return
        if self._is_duplicate(message_id):
            return

        is_group = from_user.endswith("@chatroom")
        sender_id, text = self._extract_sender_and_text(from_user, content, is_group)
        chat_id = from_user

        if is_group:
            if not self._is_group_allowed(chat_id, sender_id):
                logger.debug("[%s] Group message blocked by policy: chat=%s sender=%s", self.name, chat_id, sender_id)
                return
        else:
            if not self._is_dm_allowed(sender_id):
                logger.debug("[%s] DM blocked by policy: chat=%s sender=%s", self.name, chat_id, sender_id)
                return

        msg_type = int(payload.get("msg_type") or 0)
        media_urls, media_types = await self._extract_media(payload)
        if not text:
            text = self._default_text_for_media(msg_type, media_types)
        message_type = self._derive_message_type(msg_type, text, media_types)
        reply_to_message_id = self._parse_reference_message_id(str(payload.get("msg_source") or ""))
        reply_to_text = self._lookup_reply_text(reply_to_message_id)

        if not text and not media_urls:
            logger.debug("[%s] Empty WechatPad message skipped", self.name)
            return

        source = self.build_source(
            chat_id=chat_id,
            chat_type="group" if is_group else "dm",
            user_id=sender_id or None,
            user_name=sender_id or None,
        )

        event = MessageEvent(
            text=text,
            message_type=message_type,
            source=source,
            raw_message=payload,
            message_id=message_id,
            media_urls=media_urls,
            media_types=media_types,
            reply_to_message_id=reply_to_message_id,
            reply_to_text=reply_to_text,
            timestamp=datetime.fromtimestamp(int(payload.get("create_time") or time.time()), tz=timezone.utc),
        )
        self._remember_message_event(event)
        if self._should_batch_text_event(event):
            self._enqueue_text_event(event)
            return
        await self.handle_message(event)

    def _extract_sender_and_text(self, from_user: str, content: str, is_group: bool) -> Tuple[str, str]:
        if not is_group:
            return from_user, (content or "").strip()

        raw = content or ""
        if ":\n" in raw:
            sender_id, body = raw.split(":\n", 1)
            sender_id = sender_id.strip()
            if sender_id:
                return sender_id, body.strip()
        return from_user, raw.strip()

    def _is_dm_allowed(self, user_id: str) -> bool:
        if self._dm_policy == "disabled":
            return False
        if self._dm_policy == "allowlist":
            return _entry_matches(self._allow_from, user_id, f"direct:{user_id}")
        if self._allow_from:
            return _entry_matches(self._allow_from, user_id, f"direct:{user_id}")
        return True

    def _is_group_allowed(self, group_id: str, user_id: str) -> bool:
        if self._group_policy == "disabled":
            return False
        if self._group_policy == "allowlist":
            return _entry_matches(self._group_allow_from, group_id, f"group:{group_id}")
        if self._allow_from:
            return _entry_matches(
                self._allow_from,
                group_id,
                f"group:{group_id}",
                user_id,
                f"direct:{user_id}",
            )
        return True

    async def _extract_media(self, payload: Dict[str, Any]) -> Tuple[List[str], List[str]]:
        media_paths: List[str] = []
        media_types: List[str] = []
        msg_type = int(payload.get("msg_type") or 0)

        if msg_type in {WECHAT_MSG_IMAGE, WECHAT_MSG_EMOJI}:
            image_bytes = await self._download_inbound_image(payload)
            if image_bytes:
                try:
                    path = cache_image_from_bytes(image_bytes, self._detect_image_ext(image_bytes))
                    media_paths.append(path)
                    media_types.append(mimetypes.guess_type(path)[0] or "image/jpeg")
                except Exception:
                    logger.debug("[%s] Failed to cache inbound image buffer", self.name, exc_info=True)

        if msg_type == WECHAT_MSG_VOICE:
            voice_b64 = await self._download_inbound_voice(payload)
            if voice_b64:
                try:
                    path, media_type = await self._cache_inbound_voice(voice_b64)
                    media_paths.append(path)
                    media_types.append(media_type)
                except Exception:
                    logger.debug("[%s] Failed to cache inbound voice buffer", self.name, exc_info=True)

        if msg_type == WECHAT_MSG_APP:
            file_name = self._guess_file_name_from_content(self._nested_str(payload, "content", "str"))
            embedded_b64 = self._extract_embedded_base64(payload)
            if embedded_b64:
                try:
                    raw = base64.b64decode(embedded_b64)
                    path = cache_document_from_bytes(raw, file_name)
                    media_paths.append(path)
                    media_types.append(mimetypes.guess_type(file_name)[0] or "application/octet-stream")
                except Exception:
                    logger.debug("[%s] Failed to cache inbound document buffer", self.name, exc_info=True)

        return media_paths, media_types

    async def _download_inbound_image(self, payload: Dict[str, Any]) -> Optional[bytes]:
        content = self._nested_str(payload, "content", "str")
        img_buf = payload.get("img_buf") if isinstance(payload.get("img_buf"), dict) else {}
        buffer_b64 = str(img_buf.get("buffer") or "").strip()

        attrs = self._extract_xml_attrs(content, "img")
        emoji_attrs = self._extract_xml_attrs(content, "emoji")
        cdn_mid_url = self._xml_attr_value(attrs, "cdnmidimgurl")
        cdn_thumb_url = self._xml_attr_value(attrs, "cdnthumburl")
        emoji_cdn_url = self._xml_attr_value(emoji_attrs, "cdnurl")

        for cdn_url in (cdn_mid_url, emoji_cdn_url, cdn_thumb_url):
            data = await self._download_binary_from_url(cdn_url)
            if data:
                return data

        msg_id = payload.get("msg_id")
        if msg_id not in (None, ""):
            try:
                return await self._download_image_by_msg_id(int(msg_id))
            except Exception:
                logger.debug("[%s] GetMsgBigImg failed for %s", self.name, msg_id, exc_info=True)

        if buffer_b64:
            try:
                return base64.b64decode(buffer_b64)
            except Exception:
                logger.debug("[%s] Failed to decode inbound image thumb", self.name, exc_info=True)
        return None

    async def _download_image_by_msg_id(self, msg_id: int) -> bytes:
        first_resp = await self._request("POST", "/message/GetMsgBigImg", {"MsgId": msg_id})
        data = first_resp.get("Data") if isinstance(first_resp.get("Data"), dict) else {}
        total_len = int(data.get("TotalLen") or 0)
        first_data = data.get("Data") if isinstance(data.get("Data"), dict) else {}
        first_chunk_b64 = str(first_data.get("Buffer") or "").strip()
        if total_len <= 0 or not first_chunk_b64:
            raise RuntimeError(f"GetMsgBigImg returned incomplete payload for msg_id={msg_id}")

        chunks = [base64.b64decode(first_chunk_b64)]
        start_pos = len(chunks[0])
        chunk_size = 65536

        while start_pos < total_len:
            data_len = min(chunk_size, total_len - start_pos)
            resp = await self._request(
                "POST",
                "/message/GetMsgBigImg",
                {
                    "MsgId": msg_id,
                    "TotalLen": total_len,
                    "Section": {"DataLen": data_len, "StartPos": start_pos},
                },
            )
            resp_data = resp.get("Data") if isinstance(resp.get("Data"), dict) else {}
            section = resp_data.get("Data") if isinstance(resp_data.get("Data"), dict) else {}
            chunk_b64 = str(section.get("Buffer") or "").strip()
            if not chunk_b64:
                raise RuntimeError(f"GetMsgBigImg chunk missing at pos={start_pos}")
            chunk = base64.b64decode(chunk_b64)
            chunks.append(chunk)
            start_pos += len(chunk)

        return b"".join(chunks)

    async def _download_inbound_voice(self, payload: Dict[str, Any]) -> Optional[str]:
        embedded = self._extract_embedded_base64(payload)
        if embedded:
            return embedded

        new_msg_id = payload.get("new_msg_id") or payload.get("msg_id")
        if new_msg_id in (None, ""):
            return None

        content = self._nested_str(payload, "content", "str")
        length_match = re.search(r'\slength="(\d+)"', content or "")
        voice_length = int(length_match.group(1)) if length_match else 0
        try:
            response = await self._request(
                "POST",
                "/message/GetMsgVoice",
                {"NewMsgId": str(new_msg_id), "Length": voice_length},
            )
            data = response.get("Data") if isinstance(response.get("Data"), dict) else {}
            voice_b64 = str(data.get("Base64") or "").strip()
            return voice_b64 or None
        except Exception:
            logger.debug("[%s] GetMsgVoice failed for %s", self.name, new_msg_id, exc_info=True)
            return None

    async def _cache_inbound_voice(self, voice_b64: str) -> Tuple[str, str]:
        raw = base64.b64decode(voice_b64).rstrip(b"\x00")
        if not raw:
            raise ValueError("voice payload is empty after base64 decode")

        mp3_data = await self._convert_silk_bytes_to_mp3(raw)
        if mp3_data:
            return cache_audio_from_bytes(mp3_data, ".mp3"), "audio/mpeg"

        return cache_audio_from_bytes(raw, ".silk"), "audio/silk"

    async def _convert_silk_bytes_to_mp3(self, silk_bytes: bytes) -> Optional[bytes]:
        if not PILK_AVAILABLE or pilk is None or not PYDUB_AVAILABLE or AudioSegment is None:
            return None

        temp_silk: Optional[Path] = None
        temp_pcm: Optional[Path] = None
        temp_mp3: Optional[Path] = None
        try:
            fd, silk_name = tempfile.mkstemp(prefix="wechatpad-inbound-", suffix=".silk")
            os.close(fd)
            temp_silk = Path(silk_name)
            temp_silk.write_bytes(silk_bytes)

            fd, pcm_name = tempfile.mkstemp(prefix="wechatpad-inbound-", suffix=".pcm")
            os.close(fd)
            temp_pcm = Path(pcm_name)

            await asyncio.to_thread(pilk.decode, str(temp_silk), str(temp_pcm))
            pcm_bytes = temp_pcm.read_bytes()
            if not pcm_bytes:
                return None

            audio = AudioSegment.from_raw(
                str(temp_pcm),
                format="raw",
                frame_rate=DEFAULT_SILK_SAMPLE_RATE,
                channels=1,
                sample_width=2,
            )
            fd, mp3_name = tempfile.mkstemp(prefix="wechatpad-inbound-", suffix=".mp3")
            os.close(fd)
            temp_mp3 = Path(mp3_name)
            audio.export(str(temp_mp3), format="mp3")
            mp3_bytes = temp_mp3.read_bytes()
            return mp3_bytes or None
        except Exception:
            logger.debug("[%s] Failed to convert inbound silk voice to mp3", self.name, exc_info=True)
            return None
        finally:
            for tmp in (temp_silk, temp_pcm, temp_mp3):
                if tmp and tmp.exists():
                    try:
                        tmp.unlink()
                    except Exception:
                        logger.debug("[%s] Failed to clean temp inbound voice file: %s", self.name, tmp, exc_info=True)

    def _extract_embedded_base64(self, payload: Dict[str, Any]) -> Optional[str]:
        candidates = []
        for key in ("buffer", "base64", "data"):
            value = payload.get(key)
            if isinstance(value, str) and value.strip():
                candidates.append(value.strip())
        img_buf = payload.get("img_buf")
        if isinstance(img_buf, dict):
            for key in ("buffer", "base64", "data"):
                value = img_buf.get(key)
                if isinstance(value, str) and value.strip():
                    candidates.append(value.strip())
        for item in candidates:
            try:
                base64.b64decode(item)
                return item
            except Exception:
                continue
        return None

    def _extract_xml_attrs(self, content: str, node_name: str) -> Dict[str, str]:
        if not content:
            return {}
        try:
            root = ET.fromstring(content)
        except Exception:
            return {}
        node = root.find(f".//{node_name}")
        if node is None:
            return {}
        return {str(k): str(v) for k, v in node.attrib.items()}

    @staticmethod
    def _xml_attr_value(attrs: Dict[str, str], key: str) -> str:
        return str(attrs.get(key) or "").replace("&amp;", "&").strip()

    async def _download_binary_from_url(self, url: str) -> Optional[bytes]:
        if not url or not url.startswith("http") or not self._http_client:
            return None
        try:
            response = await self._http_client.get(
                url,
                headers={
                    "User-Agent": "Mozilla/5.0 (compatible; HermesAgent/1.0)",
                    "Accept": "*/*",
                },
            )
            response.raise_for_status()
            return response.content
        except Exception:
            logger.debug("[%s] CDN/arch download failed for %s", self.name, url, exc_info=True)
            return None

    @staticmethod
    def _detect_image_ext(data: bytes) -> str:
        if data.startswith(b"\x89PNG\r\n\x1a\n"):
            return ".png"
        if data.startswith(b"\xff\xd8\xff"):
            return ".jpg"
        if data.startswith((b"GIF87a", b"GIF89a")):
            return ".gif"
        if data.startswith(b"RIFF") and data[8:12] == b"WEBP":
            return ".webp"
        return ".jpg"

    @staticmethod
    def _guess_file_name_from_content(content: str) -> str:
        match = re.search(r"<title><!\[CDATA\[(.*?)\]\]></title>", content or "", flags=re.IGNORECASE)
        if match and match.group(1).strip():
            return Path(match.group(1).strip()).name
        return "wechatpad-file.bin"

    @staticmethod
    def _default_text_for_media(msg_type: int, media_types: List[str]) -> str:
        if msg_type in {WECHAT_MSG_IMAGE, WECHAT_MSG_EMOJI} or any(item.startswith("image/") for item in media_types):
            return "[图片]"
        if msg_type == WECHAT_MSG_VOICE:
            return "[语音消息]"
        if msg_type == WECHAT_MSG_VIDEO:
            return "[视频]"
        if msg_type == WECHAT_MSG_APP:
            return "[文件/链接]"
        return ""

    @staticmethod
    def _derive_message_type(msg_type: int, text: str, media_types: List[str]) -> MessageType:
        if any(mt.startswith("application/") or mt.startswith("text/") for mt in media_types):
            return MessageType.DOCUMENT
        if any(mt.startswith("image/") for mt in media_types):
            return MessageType.TEXT if text else MessageType.PHOTO
        if msg_type == WECHAT_MSG_VOICE:
            return MessageType.VOICE
        if msg_type == WECHAT_MSG_VIDEO:
            return MessageType.VIDEO
        return MessageType.TEXT

    def _is_duplicate(self, message_id: str) -> bool:
        now = time.time()
        if len(self._seen_messages) > DEDUP_MAX_SIZE:
            cutoff = now - DEDUP_WINDOW_SECONDS
            self._seen_messages = {
                key: ts for key, ts in self._seen_messages.items() if ts > cutoff
            }
        if message_id in self._seen_messages:
            return True
        self._seen_messages[message_id] = now
        return False

    def _should_batch_text_event(self, event: MessageEvent) -> bool:
        if self._text_batch_delay_seconds <= 0:
            return False
        if event.message_type != MessageType.TEXT:
            return False
        if not (event.text or "").strip():
            return False
        if event.media_urls:
            return False
        if event.is_command():
            return False
        return True

    def _text_batch_key(self, event: MessageEvent) -> str:
        return build_session_key(
            event.source,
            group_sessions_per_user=self.config.extra.get("group_sessions_per_user", True),
            thread_sessions_per_user=self.config.extra.get("thread_sessions_per_user", False),
        )

    @staticmethod
    def _text_batch_is_compatible(existing: MessageEvent, incoming: MessageEvent) -> bool:
        return (
            existing.reply_to_message_id == incoming.reply_to_message_id
            and existing.reply_to_text == incoming.reply_to_text
            and existing.source.thread_id == incoming.source.thread_id
            and existing.message_type == incoming.message_type
            and not existing.media_urls
            and not incoming.media_urls
        )

    def _enqueue_text_event(self, event: MessageEvent) -> None:
        key = self._text_batch_key(event)
        existing = self._pending_text_batches.get(key)
        if existing is None:
            self._pending_text_batches[key] = event
        elif not self._text_batch_is_compatible(existing, event):
            self._dispatch_pending_text_batch(key)
            self._pending_text_batches[key] = event
        else:
            appended_text = (event.text or "").strip()
            merged_text = f"{existing.text}\n{appended_text}" if existing.text and appended_text else (existing.text or appended_text)
            next_count = int(getattr(existing, "_wechatpad_batch_count", 1)) + 1
            if next_count > self._text_batch_max_messages or len(merged_text) > self._text_batch_max_chars:
                self._dispatch_pending_text_batch(key)
                self._pending_text_batches[key] = event
            else:
                if appended_text:
                    existing.text = merged_text
                existing.timestamp = event.timestamp
                if event.message_id:
                    existing.message_id = event.message_id
                existing.raw_message = event.raw_message
                setattr(existing, "_wechatpad_batch_count", next_count)
                event = existing
        if not hasattr(self._pending_text_batches[key], "_wechatpad_batch_count"):
            setattr(self._pending_text_batches[key], "_wechatpad_batch_count", 1)

        prior_task = self._pending_text_batch_tasks.get(key)
        if prior_task and not prior_task.done():
            prior_task.cancel()
        self._pending_text_batch_tasks[key] = asyncio.create_task(self._flush_text_batch(key))

    def _dispatch_pending_text_batch(self, key: str) -> None:
        prior_task = self._pending_text_batch_tasks.get(key)
        if prior_task and not prior_task.done():
            prior_task.cancel()
        self._pending_text_batch_tasks.pop(key, None)
        prior_event = self._pending_text_batches.pop(key, None)
        if prior_event is not None:
            if hasattr(prior_event, "_wechatpad_batch_count"):
                delattr(prior_event, "_wechatpad_batch_count")
            asyncio.create_task(self.handle_message(prior_event))

    async def _flush_text_batch(self, key: str) -> None:
        current_task = asyncio.current_task()
        try:
            await asyncio.sleep(self._text_batch_delay_seconds)
            event = self._pending_text_batches.pop(key, None)
            if not event:
                return
            if hasattr(event, "_wechatpad_batch_count"):
                delattr(event, "_wechatpad_batch_count")
            logger.info("[%s] Flushing text batch %s (%d chars)", self.name, key, len(event.text or ""))
            await self.handle_message(event)
        finally:
            if self._pending_text_batch_tasks.get(key) is current_task:
                self._pending_text_batch_tasks.pop(key, None)

    @staticmethod
    def _parse_reference_message_id(msg_source: str) -> Optional[str]:
        if not msg_source:
            return None
        patterns = (
            r"<svrid>([^<]+)</svrid>",
            r"<msgsvrid>([^<]+)</msgsvrid>",
            r"<refermsgsvrid>([^<]+)</refermsgsvrid>",
        )
        for pattern in patterns:
            match = re.search(pattern, msg_source, flags=re.IGNORECASE)
            if match and match.group(1).strip():
                return match.group(1).strip()
        return None

    def _load_ref_index(self) -> None:
        if self._ref_index_loaded:
            return
        self._ref_index_loaded = True
        try:
            if not self._ref_index_path.exists():
                return
            now = time.time()
            for raw_line in self._ref_index_path.read_text(encoding="utf-8").splitlines():
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    payload = json.loads(line)
                except Exception:
                    continue
                message_id = str(payload.get("k") or "").strip()
                value = payload.get("v")
                created_at = float(payload.get("t") or 0)
                if created_at and now - created_at > REF_INDEX_TTL_SECONDS:
                    continue
                if message_id and isinstance(value, dict):
                    self._ref_index[message_id] = value
        except Exception:
            logger.debug("[%s] Failed to load WechatPad ref index", self.name, exc_info=True)

    def _remember_message_event(self, event: MessageEvent) -> None:
        message_id = str(event.message_id or "").strip()
        if not message_id:
            return
        self._load_ref_index()
        entry = {
            "text": (event.text or "").strip(),
            "media_urls": list(event.media_urls or []),
            "media_types": list(event.media_types or []),
            "sender_id": event.source.user_id,
            "sender_name": event.source.user_name,
            "timestamp": event.timestamp.isoformat() if event.timestamp else None,
        }
        self._ref_index[message_id] = entry
        if len(self._ref_index) > self._ref_index_max_entries:
            oldest_key = next(iter(self._ref_index))
            self._ref_index.pop(oldest_key, None)
        try:
            self._ref_index_path.parent.mkdir(parents=True, exist_ok=True)
            with self._ref_index_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps({"k": message_id, "v": entry, "t": time.time()}, ensure_ascii=False) + "\n")
        except Exception:
            logger.debug("[%s] Failed to append WechatPad ref index", self.name, exc_info=True)

    def _lookup_reply_text(self, message_id: Optional[str]) -> Optional[str]:
        if not message_id:
            return None
        self._load_ref_index()
        entry = self._ref_index.get(str(message_id).strip())
        if not entry:
            return None
        sender = str(entry.get("sender_name") or entry.get("sender_id") or "").strip()
        text = str(entry.get("text") or "").strip()
        media_urls = entry.get("media_urls") if isinstance(entry.get("media_urls"), list) else []
        media_types = entry.get("media_types") if isinstance(entry.get("media_types"), list) else []

        media_bits: List[str] = []
        for idx, media_path in enumerate(media_urls):
            media_type = str(media_types[idx]) if idx < len(media_types) else "attachment"
            label = "image" if media_type.startswith("image/") else "voice" if media_type.startswith("audio/") else "file"
            media_bits.append(f"{label}: {media_path}")

        lines = []
        if sender:
            lines.append(f"From: {sender}")
        if text:
            lines.append(text)
        if media_bits:
            lines.append("Attachments:")
            lines.extend(media_bits[:4])
        return "\n".join(lines).strip() or None

    async def _request(self, method: str, api_path: str, payload: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        if not self._http_client:
            raise RuntimeError("http client not initialized")
        url = f"{self._base_url}{api_path}"
        response = await self._http_client.request(
            method=method,
            url=url,
            params={"key": self._key},
            json=payload,
        )
        response.raise_for_status()
        data = response.json()
        if not isinstance(data, dict):
            raise RuntimeError(f"unexpected WechatPad response: {data!r}")
        return data

    @staticmethod
    def _response_error(payload: Dict[str, Any]) -> Optional[str]:
        send_status, send_error = WechatPadAdapter._nested_send_status(payload.get("Data"))
        if send_status is False:
            return send_error or "WechatPad send failed"
        if send_status is True:
            return None
        if payload.get("Success") is True or payload.get("Code") == 200:
            return None
        return str(payload.get("Message") or f"Code={payload.get('Code')}")

    @staticmethod
    def _extract_response_message_id(payload: Dict[str, Any]) -> Optional[str]:
        for item in WechatPadAdapter._iter_response_dicts(payload):
            for key in ("NewMsgId", "newMsgId", "new_msg_id", "MsgId", "msgId", "clientMsgId"):
                value = item.get(key)
                if value is not None and str(value).strip():
                    normalized = str(value).strip()
                    if normalized != "0":
                        return normalized
        return None

    @staticmethod
    def _nested_send_status(value: Any) -> Tuple[Optional[bool], Optional[str]]:
        saw_success = False
        for item in WechatPadAdapter._iter_response_dicts(value):
            if item.get("isSendSuccess") is False:
                return False, str(item.get("errMsg") or item.get("message") or "isSendSuccess=false")
            if item.get("isSendSuccess") is True:
                saw_success = True

            base_response = item.get("base_response")
            if isinstance(base_response, dict):
                ret = base_response.get("ret")
                if ret not in (None, 0, "0"):
                    return False, str(base_response.get("errMsg") or f"ret={ret}")
                if ret in (0, "0"):
                    saw_success = True

            ret = item.get("ret")
            if ret not in (None, 0, "0"):
                return False, str(item.get("errMsg") or f"ret={ret}")
            if ret in (0, "0"):
                saw_success = True

        return (True, None) if saw_success else (None, None)

    @staticmethod
    def _iter_response_dicts(value: Any):
        if isinstance(value, dict):
            yield value
            for child in value.values():
                yield from WechatPadAdapter._iter_response_dicts(child)
        elif isinstance(value, list):
            for child in value:
                yield from WechatPadAdapter._iter_response_dicts(child)

    async def _coerce_remote_media_to_local(self, value: str, media_kind: str) -> str:
        if not self._looks_like_url(value):
            return str(Path(value).expanduser().resolve())
        if not self._http_client:
            raise RuntimeError("http client not initialized")
        response = await self._http_client.get(value)
        response.raise_for_status()
        data = response.content
        if media_kind == "image":
            ext = self._detect_image_ext(data)
            return cache_image_from_bytes(data, ext)
        file_name = Path(urlparse(value).path).name or f"media-{uuid.uuid4().hex[:8]}.bin"
        return cache_document_from_bytes(data, file_name)

    @staticmethod
    def _looks_like_url(value: str) -> bool:
        lowered = str(value or "").strip().lower()
        return lowered.startswith("http://") or lowered.startswith("https://")

    @staticmethod
    def _normalize_chat_id(chat_id: str) -> str:
        value = str(chat_id or "").strip()
        if value.lower().startswith("wechatpad:group:"):
            return value.split(":", 2)[2]
        if value.lower().startswith("wechatpad:direct:"):
            return value.split(":", 2)[2]
        if value.lower().startswith("group:"):
            return value.split(":", 1)[1]
        if value.lower().startswith("direct:"):
            return value.split(":", 1)[1]
        return value

    @staticmethod
    def _nested_str(payload: Dict[str, Any], obj_key: str, field_key: str) -> str:
        nested = payload.get(obj_key)
        if isinstance(nested, dict):
            value = nested.get(field_key)
            if value is not None:
                return str(value)
        return ""
