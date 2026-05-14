"""
Weibo platform adapter for Hermes Agent Gateway.

Receives and sends direct messages via the Weibo Open IM WebSocket API.
Only text DMs are supported; images and file attachments are silently ignored.

Configuration
-------------
Set the following environment variables (or use ``platforms.weibo.extra`` in
config.yaml):

    WEIBO_APP_ID            Weibo Open Platform App ID (App Key)
    WEIBO_APP_SECRET        Weibo Open Platform App Secret
    WEIBO_HOME_CHANNEL      Default recipient UID for cron/deliver notifications
    WEIBO_ALLOWED_USERS     Comma-separated UIDs allowed to interact (blank = all)
    WEIBO_WS_ENDPOINT       Override WebSocket URL (default: production endpoint)
    WEIBO_TOKEN_ENDPOINT    Override token URL (default: production endpoint)

Connection lifecycle
--------------------
1. POST token endpoint → receive short-lived WS token (TTL ~2 h, cached)
2. Open WebSocket with ``?app_id=&token=&version=`` query params
3. Exchange ping/pong every 30 s; declare dead after 10 s pong timeout
4. On disconnect: exponential back-off reconnect (1 s → 60 s, infinite retries)
5. Close code 4002 (invalid token) → clear token cache before reconnecting

WebSocket frames
----------------
Inbound (server → client)::

    {"type": "message", "payload": {
        "messageId": "...", "fromUserId": "12345",
        "text": "hello", "timestamp": 1715000000000,
        "input": [...]   # optional rich-content parts
    }}

Outbound (client → server)::

    {"type": "send_message", "payload": {
        "toUserId": "12345", "text": "hello",
        "messageId": "msg_...", "chunkId": 0, "done": true
    }}

Heartbeat::

    → {"type": "ping"}
    ← "pong"  or  {"type": "pong"}

Token fetch (POST)::

    POST https://open-im.api.weibo.com/open/auth/ws_token
    {"app_id": "...", "app_secret": "..."}
    → {"data": {"token": "...", "expire_in": 7200, "uid": 123}}

Streaming output
----------------
``edit_message()`` implements progressive streaming via Weibo's chunk-append
protocol.  The Weibo Open IM API treats consecutive frames sharing the same
``messageId`` as parts of a single message: the client concatenates all chunks
in ``chunkId`` order and displays the result as one message bubble.

Flow::

    send()                 → chunkId=0, done=false  (first token burst)
    edit_message()         → chunkId=1, done=false  (delta since last send)
    edit_message()         → chunkId=2, done=false  (delta since last edit)
    edit_message(finalize) → chunkId=N, done=true   (final delta, closes msg)

``send()`` records ``{message_id, chunk_id, sent_text}`` in
``_stream_state[chat_id]``.  ``edit_message()`` reads that state, computes the
delta (``content[len(sent_text):]``), sends it as the next chunk, and updates
the state.  On ``finalize=True`` the state entry is removed.

Non-streaming sends (no subsequent ``edit_message`` call) work unchanged:
``send()`` emits ``done=false`` on the last chunk so the message stays open;
if no ``edit_message(finalize=True)`` ever arrives the message is left in an
open state on the server, which is harmless — Weibo closes open messages
automatically after a server-side TTL.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import random
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from gateway.config import Platform
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_DEFAULT_WS_ENDPOINT = "ws://open-im.api.weibo.com/ws/stream"
_DEFAULT_TOKEN_ENDPOINT = "https://open-im.api.weibo.com/open/auth/ws_token"

# Heartbeat: send ping every 30 s; declare dead if no pong within 10 s after that
_PING_INTERVAL_S = 30.0
_PING_TIMEOUT_S = 10.0

# Reconnect: exponential back-off, 1 s → 60 s, infinite retries
_INITIAL_RECONNECT_DELAY_S = 1.0
_MAX_RECONNECT_DELAY_S = 60.0

# Weibo DM text limit (characters)
_MAX_TEXT_LENGTH = 2000

# Token cache: keyed by (app_id, app_secret, token_endpoint) fingerprint → (token_str, expires_at)
_TOKEN_CACHE: Dict[str, tuple[str, float]] = {}
_TOKEN_EXPIRY_BUFFER_S = 60

# Plugin version surfaced in the WS URL — read from plugin.yaml at import time
def _read_plugin_version() -> str:
    try:
        import yaml  # type: ignore
        _yaml_path = Path(__file__).parent / "plugin.yaml"
        with open(_yaml_path, encoding="utf-8") as _f:
            _data = yaml.safe_load(_f)
        ver = str(_data.get("version", "unknown"))
    except Exception:
        ver = "unknown"
    return f"hermes-{ver}"

_PLUGIN_VERSION = _read_plugin_version()

# Retryable HTTP status codes for token fetch
_RETRYABLE_STATUS_CODES = frozenset({408, 425, 429, 500, 502, 503, 504})


# ---------------------------------------------------------------------------
# Token helpers
# ---------------------------------------------------------------------------

def _token_fingerprint(app_id: str, app_secret: str, token_endpoint: str) -> str:
    """Stable cache key derived from app_id + app_secret + token_endpoint.

    Includes app_secret so that rotating credentials on the same app_id
    does not accidentally reuse a cached token from the old secret.
    """
    raw = f"{app_id}:{app_secret}:{token_endpoint}"
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def _get_cached_token(fingerprint: str) -> Optional[str]:
    entry = _TOKEN_CACHE.get(fingerprint)
    if entry is None:
        return None
    token, expires_at = entry
    if time.time() > expires_at:
        _TOKEN_CACHE.pop(fingerprint, None)
        return None
    return token


def _clear_token_cache(fingerprint: Optional[str] = None) -> None:
    if fingerprint is not None:
        _TOKEN_CACHE.pop(fingerprint, None)
    else:
        _TOKEN_CACHE.clear()


async def _fetch_token(
    app_id: str,
    app_secret: str,
    token_endpoint: str,
) -> str:
    """Fetch a fresh WS token from the Weibo Open API (up to 2 retries)."""
    try:
        import aiohttp
    except ImportError as exc:
        raise RuntimeError(
            "aiohttp is required for the Weibo adapter: pip install aiohttp"
        ) from exc

    payload = {
        "app_id": str(app_id),
        "app_secret": str(app_secret),
    }
    last_exc: Optional[Exception] = None

    for attempt in range(3):  # 0, 1, 2 → max 2 retries
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    token_endpoint,
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=15),
                ) as resp:
                    if not resp.ok:
                        # Non-retryable status codes (e.g. 401, 403) → raise immediately
                        # without going through the retry loop.
                        if resp.status not in _RETRYABLE_STATUS_CODES:
                            raise RuntimeError(
                                f"Weibo token endpoint returned HTTP {resp.status} (non-retryable)"
                            )
                        raise RuntimeError(
                            f"Weibo token endpoint returned HTTP {resp.status}"
                        )
                    body = await resp.json()

            data = body.get("data") or {}
            token_str = data.get("token")
            if not token_str:
                raise RuntimeError(
                    "Weibo token endpoint response missing 'data.token'"
                )
            expires_in = int(data.get("expire_in", 7200))
            expires_at = time.time() + expires_in - _TOKEN_EXPIRY_BUFFER_S
            fingerprint = _token_fingerprint(app_id, app_secret, token_endpoint)
            _TOKEN_CACHE[fingerprint] = (token_str, expires_at)
            return token_str

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_exc = exc
            if attempt < 2:
                delay = min(1.0 * (2 ** attempt), 8.0)
                logger.warning(
                    "[Weibo] Token fetch attempt %d/3 failed; retrying in %.1fs: %s",
                    attempt + 1, delay, exc,
                )
                await asyncio.sleep(delay)

    raise RuntimeError(f"Weibo token fetch failed after 3 attempts: {last_exc}")


async def _get_valid_token(
    app_id: str,
    app_secret: str,
    token_endpoint: str,
) -> str:
    """Return a valid token, using the cache when possible."""
    fingerprint = _token_fingerprint(app_id, app_secret, token_endpoint)
    cached = _get_cached_token(fingerprint)
    if cached:
        return cached
    return await _fetch_token(app_id, app_secret, token_endpoint)


# ---------------------------------------------------------------------------
# Message ID generator
# ---------------------------------------------------------------------------

def _generate_message_id() -> str:
    """Generate a unique message ID in the format ``msg_{timestamp_ms}_{random}``."""
    ts = int(time.time() * 1000)
    suffix = f"{random.random():.20f}"[2:]  # digits after "0."
    # Convert to base-36-like string (digits only is fine for uniqueness)
    return f"msg_{ts}_{suffix[:11]}"


# ---------------------------------------------------------------------------
# Availability check
# ---------------------------------------------------------------------------

def _check_deps() -> bool:
    try:
        import websockets  # noqa: F401
        import aiohttp  # noqa: F401
        return True
    except ImportError:
        return False


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------

class WeiboAdapter(BasePlatformAdapter):
    """Weibo direct-message adapter using the Open IM WebSocket API.

    Required env vars (or ``platforms.weibo.extra`` in config.yaml):
      WEIBO_APP_ID           — Weibo Open Platform App ID
      WEIBO_APP_SECRET  — Weibo Open Platform App Secret
    """

    # Exposed for GatewayStreamConsumer (getattr(adapter, "MAX_MESSAGE_LENGTH", 4096))
    MAX_MESSAGE_LENGTH = _MAX_TEXT_LENGTH  # 2000 chars

    # Known streaming cursor strings appended by GatewayStreamConsumer during
    # progressive edits.  Strip these before sending so users never see the
    # cursor character in their Weibo DM thread.
    _STREAMING_CURSORS = (" ▉", "▉")

    @staticmethod
    def _strip_cursor(text: str) -> str:
        """Remove any trailing streaming cursor appended by GatewayStreamConsumer."""
        for cursor in WeiboAdapter._STREAMING_CURSORS:
            if text.endswith(cursor):
                return text[: -len(cursor)]
        return text

    def __init__(self, config):
        super().__init__(config=config, platform=Platform("weibo"))

        extra = getattr(config, "extra", {}) or {}
        self._app_id: str = extra.get("app_id") or os.getenv("WEIBO_APP_ID") or ""
        self._app_secret: str = (
            extra.get("app_secret") or os.getenv("WEIBO_APP_SECRET") or ""
        )
        self._ws_endpoint: str = (
            extra.get("ws_endpoint")
            or os.getenv("WEIBO_WS_ENDPOINT")
            or _DEFAULT_WS_ENDPOINT
        )
        self._token_endpoint: str = (
            extra.get("token_endpoint")
            or os.getenv("WEIBO_TOKEN_ENDPOINT")
            or _DEFAULT_TOKEN_ENDPOINT
        )

        # Runtime state
        self._ws: Any = None
        self._receive_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._reconnect_task: Optional[asyncio.Task] = None
        self._should_reconnect = True
        self._reconnect_attempts = 0
        self._last_pong_time: float = 0.0
        self._shutting_down = False

        # Inbound dedup: bounded set of recently seen message IDs
        self._seen_message_ids: dict[str, float] = {}

        # Streaming state: per chat_id → {message_id, chunk_id, sent_text}
        # Populated by send() so that edit_message() can append incremental
        # chunks to the same Weibo message using the chunk-append protocol.
        self._stream_state: Dict[str, Dict[str, Any]] = {}

    # ------------------------------------------------------------------
    # BasePlatformAdapter interface
    # ------------------------------------------------------------------

    async def connect(self) -> bool:
        if not _check_deps():
            self._set_fatal_error(
                code="missing_deps",
                message="websockets and aiohttp are required: pip install websockets aiohttp",
                retryable=False,
            )
            await self._notify_fatal_error()
            return False

        if not self._app_id or not self._app_secret:
            self._set_fatal_error(
                code="config_invalid",
                message="WEIBO_APP_ID and WEIBO_APP_SECRET must be set",
                retryable=False,
            )
            await self._notify_fatal_error()
            return False

        self._should_reconnect = True
        self._shutting_down = False

        ok = await self._do_connect()
        if ok:
            self._mark_connected()
        return ok

    async def disconnect(self) -> None:
        self._shutting_down = True
        self._should_reconnect = False

        if self._reconnect_task and not self._reconnect_task.done():
            self._reconnect_task.cancel()
            try:
                await asyncio.wait_for(self._reconnect_task, timeout=2.0)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                pass

        # Cancel any in-flight handle_message() background tasks before closing
        await self.cancel_background_tasks()
        await self._close_ws()
        self._mark_disconnected()
        logger.info("[Weibo] Disconnected")

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send a text message to a Weibo user (chat_id == Weibo UID).

        Uses the send_message payload format with messageId, chunkId, and done
        fields for chunked delivery.

        Streaming note: when in streaming mode (no notify flag), the last chunk
        is sent with ``done=false`` so that a subsequent ``edit_message()`` call
        can append incremental deltas. In non-streaming mode (notify=True), the
        last chunk is sent with ``done=true`` to properly close the message.
        """
        logger.info("[Weibo] send() metadata: %s", metadata)
        if not self._ws_is_open():
            return SendResult(success=False, error="WebSocket not connected", retryable=True)

        # Strip any trailing streaming cursor before sending so users never
        # see the ▉ character in their Weibo DM thread.
        clean_content = self._strip_cursor(content)

        chunks = self._chunk_text(clean_content)
        if not chunks:
            return SendResult(success=True)

        message_id = _generate_message_id()
        last_result: Optional[SendResult] = None
        num_chunks = len(chunks)

        # Detect streaming mode:
        # - Non-streaming (notify=True): send done=true on last chunk
        # - Streaming (notify=None/False): send done=false, edit_message will finalize
        is_streaming_mode = not (metadata and metadata.get("notify"))

        for chunk_id, chunk in enumerate(chunks):
            # In streaming mode: always done=false (edit_message finalizes)
            # In non-streaming mode: done=true on last chunk to close message
            is_last_chunk = (chunk_id == num_chunks - 1)
            done_flag = False if is_streaming_mode else is_last_chunk

            frame = {
                "type": "send_message",
                "payload": {
                    "toUserId": str(chat_id),
                    "text": chunk,
                    "messageId": message_id,
                    "chunkId": chunk_id,
                    "done": done_flag,
                },
            }
            try:
                await self._ws.send(json.dumps(frame, ensure_ascii=False))
                last_result = SendResult(success=True, message_id=message_id)
            except Exception as exc:
                logger.warning("[Weibo] send() failed at chunk %d: %s", chunk_id, exc)
                last_result = SendResult(success=False, error=str(exc), retryable=True)
                break

        # Only record streaming state if we're in streaming mode (edit_message
        # will be called later). In non-streaming mode, the message is already
        # closed with done=true above.
        if last_result and last_result.success and is_streaming_mode:
            self._stream_state[str(chat_id)] = {
                "message_id": message_id,
                "chunk_id": num_chunks,      # next chunk index for edit_message()
                "sent_text": clean_content,  # cursor-free text sent so far (for delta calc)
            }

        return last_result or SendResult(success=True)

    async def edit_message(
        self,
        chat_id: str,
        message_id: str,
        content: str,
        *,
        finalize: bool = False,
    ) -> SendResult:
        """Append incremental text to an in-progress Weibo message.

        Weibo's chunk-append protocol allows multiple ``send_message`` frames
        sharing the same ``messageId`` to be concatenated by the client into a
        single message bubble.  This method computes the delta between
        ``content`` (the full accumulated text from GatewayStreamConsumer) and
        the text already sent, then transmits only the new portion as the next
        chunk.

        Args:
            chat_id:   Weibo UID of the recipient.
            message_id: The ``messageId`` returned by the preceding ``send()``.
            content:   Full accumulated text up to this point (not just delta).
            finalize:  When True, sends ``done=true`` to close the message and
                       removes the streaming state entry for this chat.

        Returns:
            SendResult with success=True when the chunk was delivered.
        """
        if not self._ws_is_open():
            return SendResult(success=False, error="WebSocket not connected", retryable=True)

        state = self._stream_state.get(str(chat_id))
        if state is None or state.get("message_id") != message_id:
            # No active streaming state for this message — cannot append.
            logger.debug(
                "[Weibo] edit_message(): no stream state for chat=%s msg=%s",
                chat_id, message_id,
            )
            return SendResult(success=False, error="No active stream state for this message")

        # Strip any trailing streaming cursor before computing the delta and
        # sending.  GatewayStreamConsumer appends the cursor (e.g. " ▉") to
        # every intermediate update; we must remove it so users never see it
        # and so the delta calculation against the cursor-free sent_text works
        # correctly.
        clean_content = self._strip_cursor(content)

        # Compute the delta: only the text added since the last send/edit.
        sent_text: str = state.get("sent_text", "")
        if clean_content.startswith(sent_text):
            delta = clean_content[len(sent_text):]
        else:
            # Content diverged — send full clean content.
            delta = clean_content

        chunk_id: int = state["chunk_id"]

        # Nothing new and not finalising — skip to avoid empty frames.
        if not delta and not finalize:
            return SendResult(success=True, message_id=message_id)

        # Split the delta into platform-sized chunks if needed.
        delta_chunks = self._chunk_text(delta) if delta else [""]
        last_result: Optional[SendResult] = None
        num_delta_chunks = len(delta_chunks)

        for i, chunk in enumerate(delta_chunks):
            is_last = (i == num_delta_chunks - 1)
            is_done = finalize and is_last
            frame = {
                "type": "send_message",
                "payload": {
                    "toUserId": str(chat_id),
                    "text": chunk,
                    "messageId": message_id,
                    "chunkId": chunk_id,
                    "done": is_done,
                },
            }
            try:
                await self._ws.send(json.dumps(frame, ensure_ascii=False))
                last_result = SendResult(success=True, message_id=message_id)
                chunk_id += 1
            except Exception as exc:
                logger.warning(
                    "[Weibo] edit_message() failed at chunk %d: %s", chunk_id, exc,
                )
                last_result = SendResult(success=False, error=str(exc), retryable=True)
                break

        # Update or remove streaming state.  Always store cursor-free text so
        # the next delta calculation starts from a clean baseline.
        if last_result and last_result.success:
            if finalize:
                self._stream_state.pop(str(chat_id), None)
            else:
                state["chunk_id"] = chunk_id
                state["sent_text"] = clean_content
        return last_result or SendResult(success=True, message_id=message_id)

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        return {"name": chat_id, "type": "dm", "chat_id": chat_id}

    # ------------------------------------------------------------------
    # Internal connection helpers
    # ------------------------------------------------------------------

    async def _do_connect(self) -> bool:
        """Fetch token and open the WebSocket.  Returns True on success."""
        import websockets

        try:
            token = await _get_valid_token(
                self._app_id, self._app_secret, self._token_endpoint
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("[Weibo] Token fetch failed: %s", exc)
            self._schedule_reconnect(str(exc))
            return False

        # Build WS URL: app_id + token + version
        ws_url = (
            f"{self._ws_endpoint}"
            f"?app_id={self._app_id}"
            f"&token={token}"
            f"&version={_PLUGIN_VERSION}"
        )

        try:
            self._ws = await websockets.connect(
                ws_url,
                ping_interval=None,   # we manage heartbeat ourselves
                ping_timeout=None,
                close_timeout=5,
                open_timeout=15,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("[Weibo] WebSocket connect failed: %s", exc)
            self._schedule_reconnect(str(exc))
            return False

        self._reconnect_attempts = 0
        self._last_pong_time = time.time()
        self._receive_task = asyncio.create_task(self._receive_loop())
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        logger.info("[Weibo] Connected (app_id=%s)", self._app_id)
        return True

    async def _close_ws(self) -> None:
        """Cancel background tasks and close the WebSocket."""
        for task in (self._heartbeat_task, self._receive_task):
            if task and not task.done():
                task.cancel()
                try:
                    await asyncio.wait_for(task, timeout=2.0)
                except (asyncio.CancelledError, asyncio.TimeoutError):
                    pass
        self._heartbeat_task = None
        self._receive_task = None

        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
            self._ws = None

    def _ws_is_open(self) -> bool:
        if self._ws is None:
            return False
        # websockets ClientConnection exposes an `.open` bool property.
        open_attr = getattr(self._ws, "open", None)
        if open_attr is True:
            return True
        if callable(open_attr):
            try:
                return bool(open_attr())
            except Exception:
                pass
        # Fallback: try the State enum (websockets >= 10 uses State.OPEN)
        try:
            import websockets.connection
            return self._ws.state == websockets.connection.State.OPEN
        except Exception:
            pass
        return False

    # ------------------------------------------------------------------
    # Receive loop
    # ------------------------------------------------------------------

    async def _receive_loop(self) -> None:
        """Read frames from the WebSocket and dispatch inbound messages."""
        try:
            async for raw in self._ws:
                if self._shutting_down:
                    break
                try:
                    text = raw if isinstance(raw, str) else raw.decode("utf-8")
                    await self._handle_frame(text)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("[Weibo] Error handling frame: %s", exc)
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            if not self._shutting_down:
                logger.warning("[Weibo] Receive loop ended: %s", exc)
                await self._on_disconnect(code=1006, reason=str(exc))

    async def _handle_frame(self, text: str) -> None:
        """Parse a raw WebSocket frame and dispatch accordingly."""
        # Pong arrives either as a bare string or as a JSON object
        if text in ("pong", '{"type":"pong"}'):
            self._last_pong_time = time.time()
            logger.info("[Weibo] Received pong")
            return

        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            return

        msg_type = data.get("type", "")

        if msg_type == "pong":
            self._last_pong_time = time.time()
            logger.info("[Weibo] Received pong")
            return

        if msg_type == "message":
            await self._dispatch_inbound(data)
            return

        # Other frame types (status updates, etc.) are silently ignored

    async def _dispatch_inbound(self, data: Dict[str, Any]) -> None:
        """Convert a Weibo inbound frame to a MessageEvent.

        Inbound frame structure::

            {
              "type": "message",
              "payload": {
                "messageId": "...",
                "fromUserId": "12345",
                "text": "hello",
                "timestamp": 1715000000000,
                "input": [...]   # optional rich-content parts
              }
            }
        """
        payload = data.get("payload") or {}
        from_user_id = str(payload.get("fromUserId") or "").strip()
        message_id = str(payload.get("messageId") or "").strip()
        timestamp = payload.get("timestamp")

        if not from_user_id:
            logger.debug("[Weibo] Inbound message missing fromUserId; skipping")
            return

        # Resolve text: prefer input[] rich parts, fall back to payload.text
        text = self._normalize_inbound_text(payload)

        if not text.strip():
            logger.debug("[Weibo] Inbound message from %s has no text; skipping", from_user_id)
            return

        # Dedup: use messageId when present, otherwise compute a stable fallback key
        dedup_key = message_id or self._make_dedup_key(from_user_id, text, timestamp)
        if self._is_duplicate(dedup_key):
            logger.debug("[Weibo] Duplicate message %s; skipping", dedup_key)
            return

        source = self.build_source(
            chat_id=from_user_id,
            chat_type="dm",
            user_id=from_user_id,
            user_name=from_user_id,
        )
        event = MessageEvent(
            text=text,
            message_type=MessageType.TEXT,
            source=source,
            message_id=message_id or None,
            raw_message=data,
        )
        await self.handle_message(event)

    def _normalize_inbound_text(self, payload: Dict[str, Any]) -> str:
        """Extract text from payload, preferring input[] rich parts over payload.text."""
        input_items: List[Dict[str, Any]] = payload.get("input") or []
        text_parts: List[str] = []

        for item in input_items:
            if (
                item.get("type") == "message"
                and item.get("role") == "user"
                and isinstance(item.get("content"), list)
            ):
                for part in item["content"]:
                    if part.get("type") == "input_text":
                        t = str(part.get("text") or "")
                        if t:
                            text_parts.append(t)

        if text_parts:
            return "\n".join(text_parts)

        return str(payload.get("text") or "")

    def _make_dedup_key(
        self,
        from_user_id: str,
        text: str,
        timestamp: Optional[int],
    ) -> str:
        """Fallback dedup key when messageId is absent.

        SHA-1 of {fromUserId, text, timestamp, input:[]} — text must be the
        raw payload.text (not normalized) for hash stability across retries.
        """
        import hashlib as _hl
        raw = json.dumps({
            "fromUserId": from_user_id,
            "text": text,
            "timestamp": timestamp if timestamp is not None else None,
            "input": [],
        })
        return "weibo_inbound_" + _hl.sha1(raw.encode()).hexdigest()[:16]

    def _is_duplicate(self, key: str) -> bool:
        """Bounded LRU dedup check — returns True if key was seen recently."""
        if key in self._seen_message_ids:
            return True
        self._seen_message_ids[key] = time.time()
        # Prune when over 1000 entries — drop oldest 500
        if len(self._seen_message_ids) > 1000:
            oldest = sorted(self._seen_message_ids.items(), key=lambda x: x[1])[:500]
            for k, _ in oldest:
                del self._seen_message_ids[k]
        return False

    # ------------------------------------------------------------------
    # Heartbeat loop
    # ------------------------------------------------------------------

    async def _heartbeat_loop(self) -> None:
        """Send periodic pings and terminate the connection on pong timeout."""
        logger.debug(
            "[Weibo] Heartbeat loop started (shutting_down=%s, ws_open=%s)",
            self._shutting_down, self._ws_is_open(),
        )
        try:
            while not self._shutting_down and self._ws_is_open():
                await asyncio.sleep(_PING_INTERVAL_S)
                if not self._ws_is_open():
                    logger.debug("[Weibo] WebSocket closed during sleep; exiting heartbeat loop")
                    break

                # Check pong timeout before sending the next ping
                elapsed = time.time() - self._last_pong_time
                if elapsed > _PING_INTERVAL_S + _PING_TIMEOUT_S:
                    logger.warning(
                        "[Weibo] Pong timeout (%.0fs since last pong); closing connection",
                        elapsed,
                    )
                    try:
                        await self._ws.close()
                    except Exception:
                        pass
                    # Trigger reconnect — without this the connection dies permanently
                    if not self._shutting_down:
                        await self._on_disconnect(code=1006, reason="pong timeout")
                    break

                # Send ping
                try:
                    logger.debug("[Weibo] Sending ping")
                    await self._ws.send(json.dumps({"type": "ping"}))
                except Exception as exc:
                    logger.warning("[Weibo] Failed to send ping: %s", exc)
                    break
        except asyncio.CancelledError:
            pass

    # ------------------------------------------------------------------
    # Reconnect logic
    # ------------------------------------------------------------------

    async def _on_disconnect(self, code: int, reason: str) -> None:
        """Handle a WebSocket disconnection."""
        # Invalidate token on auth failure (code 4002 = invalid token)
        if code == 4002 or "invalid token" in reason.lower():
            fingerprint = _token_fingerprint(self._app_id, self._app_secret, self._token_endpoint)
            _clear_token_cache(fingerprint)

        if self._should_reconnect and not self._shutting_down:
            self._schedule_reconnect(reason)

    def _schedule_reconnect(self, last_error: Optional[str] = None) -> None:
        """Schedule a reconnect with pure exponential back-off (no jitter)."""
        if self._reconnect_task and not self._reconnect_task.done():
            return  # already scheduled

        delay = min(
            _INITIAL_RECONNECT_DELAY_S * (2 ** self._reconnect_attempts),
            _MAX_RECONNECT_DELAY_S,
        )
        self._reconnect_attempts += 1

        logger.info(
            "[Weibo] Reconnecting in %.1fs (attempt %d, last error: %s)",
            delay, self._reconnect_attempts, last_error or "unknown",
        )
        self._reconnect_task = asyncio.create_task(self._reconnect_after(delay))

    async def _reconnect_after(self, delay: float) -> None:
        try:
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            return

        if self._shutting_down or not self._should_reconnect:
            return

        await self._close_ws()
        ok = await self._do_connect()
        if ok:
            self._mark_connected()
            logger.info("[Weibo] Reconnected after %d attempt(s)", self._reconnect_attempts)
            self._reconnect_attempts = 0

    # ------------------------------------------------------------------
    # Text chunking
    # ------------------------------------------------------------------

    def _chunk_text(self, text: str) -> List[str]:
        """Split text into chunks of at most _MAX_TEXT_LENGTH characters."""
        if not text:
            return []
        if len(text) <= _MAX_TEXT_LENGTH:
            return [text]
        chunks: List[str] = []
        for i in range(0, len(text), _MAX_TEXT_LENGTH):
            chunks.append(text[i:i + _MAX_TEXT_LENGTH])
        return chunks


# ---------------------------------------------------------------------------
# Plugin entry-point helpers
# ---------------------------------------------------------------------------

def check_requirements() -> bool:
    if not _check_deps():
        return False
    return bool(os.getenv("WEIBO_APP_ID") and os.getenv("WEIBO_APP_SECRET"))


def validate_config(config) -> bool:
    extra = getattr(config, "extra", {}) or {}
    app_id = extra.get("app_id") or os.getenv("WEIBO_APP_ID")
    app_secret = extra.get("app_secret") or os.getenv("WEIBO_APP_SECRET")
    return bool(app_id and app_secret)


def is_connected(config) -> bool:
    return validate_config(config)


def _env_enablement() -> Optional[Dict[str, Any]]:
    app_id = os.getenv("WEIBO_APP_ID")
    app_secret = os.getenv("WEIBO_APP_SECRET")
    if not (app_id and app_secret):
        return None
    seed: Dict[str, Any] = {"app_id": app_id, "app_secret": app_secret}
    if os.getenv("WEIBO_WS_ENDPOINT"):
        seed["ws_endpoint"] = os.environ["WEIBO_WS_ENDPOINT"]
    if os.getenv("WEIBO_TOKEN_ENDPOINT"):
        seed["token_endpoint"] = os.environ["WEIBO_TOKEN_ENDPOINT"]
    if os.getenv("WEIBO_HOME_CHANNEL"):
        seed["home_channel"] = os.environ["WEIBO_HOME_CHANNEL"]
    return seed


async def _standalone_send(
    pconfig: Any,
    chat_id: str,
    message: str,
    *,
    thread_id: Optional[str] = None,
    media_files: Optional[list] = None,
    force_document: bool = False,
) -> Dict[str, Any]:
    """Out-of-process send for cron/deliver=weibo without a live gateway.

    Opens an ephemeral WebSocket connection, sends the message, and closes.
    """
    if not chat_id:
        return {"error": "Weibo standalone send: chat_id (Weibo UID) is required"}

    extra = getattr(pconfig, "extra", {}) or {}
    app_id = extra.get("app_id") or os.getenv("WEIBO_APP_ID") or ""
    app_secret = extra.get("app_secret") or os.getenv("WEIBO_APP_SECRET") or ""
    ws_endpoint = (
        extra.get("ws_endpoint")
        or os.getenv("WEIBO_WS_ENDPOINT")
        or _DEFAULT_WS_ENDPOINT
    )
    token_endpoint = (
        extra.get("token_endpoint")
        or os.getenv("WEIBO_TOKEN_ENDPOINT")
        or _DEFAULT_TOKEN_ENDPOINT
    )

    if not app_id or not app_secret:
        return {"error": "Weibo standalone send: WEIBO_APP_ID and WEIBO_APP_SECRET are required"}
    if not _check_deps():
        return {"error": "Weibo standalone send: websockets and aiohttp are not installed"}

    try:
        import websockets

        token = await _get_valid_token(app_id, app_secret, token_endpoint)
        ws_url = (
            f"{ws_endpoint}"
            f"?app_id={app_id}"
            f"&token={token}"
            f"&version={_PLUGIN_VERSION}"
        )

        message_id = _generate_message_id()
        chunks: List[str] = []
        if message:
            for i in range(0, len(message), _MAX_TEXT_LENGTH):
                chunks.append(message[i:i + _MAX_TEXT_LENGTH])
        if not chunks:
            chunks = [""]

        async with websockets.connect(ws_url, open_timeout=15, close_timeout=5) as ws:
            for chunk_id, chunk in enumerate(chunks):
                is_done = (chunk_id == len(chunks) - 1)
                frame = {
                    "type": "send_message",
                    "payload": {
                        "toUserId": str(chat_id),
                        "text": chunk,
                        "messageId": message_id,
                        "chunkId": chunk_id,
                        "done": is_done,
                    },
                }
                await ws.send(json.dumps(frame, ensure_ascii=False))

        return {"success": True, "message_id": message_id}
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.debug("[Weibo] standalone_send failed", exc_info=True)
        return {"error": f"Weibo standalone send failed: {exc}"}


def interactive_setup() -> None:
    """Walk the user through Weibo configuration via ``hermes setup``."""
    print()
    print("Weibo Open IM setup")
    print("-------------------")
    print("Register at https://open.weibo.com/ and create an application.")
    print("Enable the IM (私信) permission, then copy the App Key and App Secret below.")
    print()

    try:
        from hermes_cli.config import get_env_var, set_env_var
    except ImportError:
        print("hermes_cli.config not available; set WEIBO_APP_ID and WEIBO_APP_SECRET manually.")
        return

    def _prompt(var: str, prompt: str, *, secret: bool = False) -> None:
        existing = get_env_var(var) if callable(get_env_var) else None
        suffix = " [keep current]" if existing else ""
        try:
            if secret:
                import getpass
                value = getpass.getpass(f"{prompt}{suffix}: ")
            else:
                value = input(f"{prompt}{suffix}: ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            return
        if value:
            set_env_var(var, value)

    _prompt("WEIBO_APP_ID", "App ID (App Key)")
    _prompt("WEIBO_APP_SECRET", "App Secret", secret=True)
    _prompt("WEIBO_HOME_CHANNEL", "Default Weibo UID for cron/notifications (optional)")
    _prompt("WEIBO_ALLOWED_USERS", "Allowed Weibo UIDs (comma-separated; blank=skip)")
    print("Done. Restart the gateway: hermes gateway restart")


def register(ctx: Any) -> None:
    """Plugin entry point — called by the Hermes plugin system at startup."""
    ctx.register_platform(
        name="weibo",
        label="Weibo",
        adapter_factory=lambda cfg: WeiboAdapter(cfg),
        check_fn=check_requirements,
        validate_config=validate_config,
        is_connected=is_connected,
        required_env=["WEIBO_APP_ID", "WEIBO_APP_SECRET"],
        install_hint="pip install websockets aiohttp",
        setup_fn=interactive_setup,
        env_enablement_fn=_env_enablement,
        cron_deliver_env_var="WEIBO_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send,
        allowed_users_env="WEIBO_ALLOWED_USERS",
        allow_all_env="WEIBO_ALLOW_ALL_USERS",
        max_message_length=_MAX_TEXT_LENGTH,
        emoji="📱",
        allow_update_command=True,
        platform_hint=(
            "You are chatting via Weibo (微博) direct messages. "
            "Plain text only — Weibo DMs do not render markdown. "
            "Message size limit: 2000 characters; longer responses are split "
            "across multiple messages. Only direct messages (DMs) are supported."
        ),
    )
