"""WeCom (Enterprise WeChat) AI Bot adapter over the ``openws`` WebSocket gateway.
Streaming lives in ``streaming.py``, media in ``media.py``, per-chat send queue in ``send_queue.py``.
Config (``platforms.wecom.extra``): ``bot_id``/``secret`` (or WECOM_BOT_ID / WECOM_SECRET), ``websocket_url``,
``dm_policy``/``group_policy`` (open|allowlist|disabled|pairing), ``allow_from``, ``group_allow_from``,
``groups: {<group_id>: {allow_from: [...]}}``."""

from __future__ import annotations

from pm import install_hint
import asyncio
import contextlib
import json
import logging
import os
import re
import time
import uuid
from datetime import datetime, UTC
from typing import Any, Optional
from urllib.parse import urlparse  # FORK(wbkunlun): explicit — the deleted PLUGIN-COMPAT
# shim (#126164) used to re-export this name; _open_connection needs it for proxy resolution.

try:
    import aiohttp
except ImportError:
    aiohttp = None  # type: ignore[assignment]
try:
    import httpx
except ImportError:
    httpx = None  # type: ignore[assignment]
AIOHTTP_AVAILABLE = aiohttp is not None
HTTPX_AVAILABLE = httpx is not None

from gateway.config import Platform, PlatformConfig
from gateway.platforms.helpers import MessageDeduplicator, bounded_put, send_chunks
from gateway.platforms.access_policy_mixin import OwnAccessPolicyMixin
from plugins.platforms.wecom.stream_delivery import WeComStreamDelivery
from gateway.platforms.base import gateway_trust_env, BasePlatformAdapter, SendResult, describe_proxy_error, env_proxy_for_redaction
from gateway.platforms.event import MessageEvent, MessageType
from utils import env_float, env_int

from gateway.platforms._shared import get_scoped_secret as _get_scoped_secret, send_error
from gateway.platforms.send_targets import StandaloneSendPolicy, parse_nonempty
from plugins.platforms.wecom.send_queue import ChatSendQueueMixin
from plugins.platforms.wecom.learned_chats import LearnedChatsMixin
from plugins.platforms.wecom.group_pending import GroupPendingMixin
# fork 2026-11-18 (DPMS 561213): the content-keyed dedup of inbound re-deliveries.
from plugins.platforms.wecom.inbound_dedup import WeComInboundDedupMixin
from plugins.platforms.wecom.reply_lane import reply_lane
from plugins.platforms.wecom.stream_delivery import overflow_indicator
from plugins.platforms.wecom.media import WeComMediaMixin, APP_CMD_SEND
from plugins.platforms.wecom.streaming import (
    WeComStreamMixin, ReplyQueue, StreamTurn, PendingStreamSeed, APP_CMD_RESPONSE,
    STREAM_NOT_SUBSCRIBED_ERRCODE, MAX_STREAM_CONTENT_LENGTH,
    STREAM_SAFE_DURATION_SECONDS, STREAM_KEEPALIVE_INTERVAL_SECONDS, STREAM_KEEPALIVE_ENABLED_DEFAULT,
    STREAM_EARLY_ACK_ENABLED_DEFAULT,
)


logger = logging.getLogger(__name__)

DEFAULT_WS_URL = "wss://openws.work.weixin.qq.com"

APP_CMD_SUBSCRIBE = "aibot_subscribe"
APP_CMD_CALLBACK = "aibot_msg_callback"
APP_CMD_LEGACY_CALLBACK = "aibot_callback"
APP_CMD_EVENT_CALLBACK = "aibot_event_callback"
# fork: APP_CMD_RESPONSE_WELCOME stays a local constant — the welcome-message
# send is a fork feature upstream never had; APP_CMD_SEND/APP_CMD_RESPONSE
# import from the media/streaming siblings above (single definition each).
APP_CMD_RESPONSE_WELCOME = "aibot_respond_welcome_msg"
APP_CMD_PING = "ping"
APP_CMD_PONG = "pong"
APP_CMD_UPLOAD_MEDIA_INIT = "aibot_upload_media_init"
APP_CMD_UPLOAD_MEDIA_CHUNK = "aibot_upload_media_chunk"
APP_CMD_UPLOAD_MEDIA_FINISH = "aibot_upload_media_finish"

CALLBACK_COMMANDS = {APP_CMD_CALLBACK, APP_CMD_LEGACY_CALLBACK}
NON_RESPONSE_COMMANDS = CALLBACK_COMMANDS | {APP_CMD_EVENT_CALLBACK}

MAX_MESSAGE_LENGTH = 4000
# fork 2026-09-30 (audit 2026-09-29 module-1 M1.8): aibot markdown frames are capped in UTF-8
# BYTES (server-side), like stream frames — the old [:4000] CHAR slice shipped
# 12KB CJK frames whole and the server rejected them. 4000 chars of ASCII stays
# one segment; CJK splits at ≤4096 bytes.
AIBOT_MARKDOWN_MAX_BYTES = 4096
CONNECT_TIMEOUT_SECONDS = 20.0
REQUEST_TIMEOUT_SECONDS = 15.0
HEARTBEAT_INTERVAL_SECONDS = 30.0
RECONNECT_BACKOFF = [2, 5, 10, 30, 60]

# fork 2026-10-26: machine-scoped bot-identity lock (gateway/AGENTS.md platform-lock
# contract; irc/line/qqbot/signal precedent). The WeCom server allows ONE live WS
# subscription per bot, so the lock's scope is the bot identity, not a secret.
_WECOM_LOCK_SCOPE = "wecom-bot-id"
# Bot locks THIS PROCESS holds — an in-process ephemeral sender must not take (and then
# release) the live gateway's lock. Same-PID locks are self-reacquired by the status
# module, so the process-level set is what keeps the second adapter out of the file.
_WECOM_LOCKS_HELD: set[tuple[str, str]] = set()

DEDUP_MAX_SIZE = 1000


def _parse_group_retry_delays(raw: str) -> tuple[float, ...]:
    """fork 2026-10-08: timed-retry schedule for group sends parked in the 846609 dead
    window (socket dead → subscribe-ack pending; a send landing there gets a REAL 846609
    response because _open_connection sets self._ws before the SUBSCRIBE ack). Reconnect
    backoff is 2..60s, so 30s/120s retries land after the resubscribe; a quiet group's
    next inbound may be hours away. Comma-separated seconds; "0" disables."""
    try:
        values = [float(part) for part in str(raw or "").replace(";", ",").split(",") if str(part).strip()]
    except ValueError:
        return (30.0, 120.0)
    values = [v for v in values if v > 0]
    return tuple(values) or (30.0, 120.0)


# fork 2026-10-26: every failure text that means "the WS subscription/session is gone" —
# the server errcode (846609) AND the two local raise sites that fire when the socket
# dies before/while a send is in flight (_require_ws / _fail_all texts). All three now
# feed the same recovery chains (group timed retry / DM resubscribe wait); previously
# the local texts left parked group sends without a timer and DM sends without a wait
# (2026-10 cron-report incident).
_SUBSCRIPTION_LOST_MARKERS = (
    str(STREAM_NOT_SUBSCRIBED_ERRCODE),
    "WeCom websocket is not connected",
    "WeCom connection interrupted",
)


def _is_subscription_lost_error(error: object) -> bool:
    """fork 2026-10-26: True when an error text means the WS subscription is gone —
    the server errcode or a local gate that fired because the socket died."""
    text = str(error or "")
    return any(marker in text for marker in _SUBSCRIPTION_LOST_MARKERS)


def check_wecom_requirements() -> bool:
    return AIOHTTP_AVAILABLE and HTTPX_AVAILABLE


def _coerce_list(value: Any) -> list[str]:
    """Coerce config values (None | "a, b" | iterable | scalar) into a trimmed, non-empty string list."""
    if isinstance(value, str):
        value = value.split(",")
    elif not isinstance(value, (list, tuple, set)):
        value = [] if value is None else [value]
    return [item for item in (str(item).strip() for item in value) if item]


def _normalize_entry(raw: str) -> str:
    """Normalize allowlist entries such as ``wecom:user:foo``."""
    value = re.sub(r"^wecom:", "", str(raw).strip(), flags=re.IGNORECASE)
    return re.sub(r"^(user|group):", "", value, flags=re.IGNORECASE).strip()


def _entry_matches(entries: list[str], target: str) -> bool:
    """Case-insensitive allowlist match with ``*`` support."""
    normalized_target = str(target).strip().lower()
    return any(_normalize_entry(e).lower() in ("*", normalized_target) for e in entries)


def _dict_or_empty(container: dict[str, Any], key: str) -> dict[str, Any]:
    return container.get(key) if isinstance(container.get(key), dict) else {}


def _content_of(container: dict[str, Any], key: str) -> str:
    return str(_dict_or_empty(container, key).get("content") or "").strip()


def _overflow_bubble_body(part: Any) -> str:
    """A queued overflow bubble as text, without the framing this delivery added: the ``（i/N）``
    prefix and the splitter's `` (i/N)`` suffix — and, where that suffix ended the bubble, the
    space before it (the next line is the reply's own text)."""
    text = part.decode("utf-8") if isinstance(part, (bytes, bytearray)) else str(part)
    text = re.sub(r" \(\d+/\d+\)$", "", _OVERFLOW_MARKER_RE.sub("", text, count=2))
    return text


_OVERFLOW_MARKER_RE = re.compile("^（\\d+/\\d+）\\n")


# fork 2026-11-18 (DPMS 561213): WeComInboundDedupMixin answers a re-delivered callback from the
# reply already delivered instead of running the agent again.
class WeComAdapter(WeComStreamMixin, WeComMediaMixin, ChatSendQueueMixin, LearnedChatsMixin, GroupPendingMixin, OwnAccessPolicyMixin, WeComInboundDedupMixin, BasePlatformAdapter):
    """WeCom AI Bot adapter backed by a persistent WebSocket connection."""

    ALLOW_ALL_ENV_PREFIX = "WECOM"
    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH
    SUPPORTS_MESSAGE_EDITING = False
    # WeCom AI Bot supports msgtype: "stream" via aibot_respond_msg, which
    # the gateway streaming consumer treats as a transport that bypasses the
    # edit-based path. See ``send_stream_frame`` and ``supports_native_streaming``.
    SUPPORTS_NATIVE_STREAMING = True
    # Fork: clawrelay-style single-bubble delivery (see stream_delivery.py).
    # gateway/run.py branches on this class attribute to route WeCom
    # streaming through WeComStreamDelivery (think-block UX, 300ms throttle,
    # running indicator) instead of the generic GatewayStreamConsumer.
    WECOM_STREAM_DELIVERY = WeComStreamDelivery
    MAX_STREAM_CONTENT_LENGTH = MAX_STREAM_CONTENT_LENGTH
    splits_long_messages = True  # send() chunks via truncate_message(MAX_MESSAGE_LENGTH)
    _SPLIT_THRESHOLD = 3900  # chunks near the 4000-char client split are almost certainly continued
    # fork 2026-10-09 hotfix: when the listen loop is in the kicked-backoff sleep,
    # any resubscribe-aware retry (DM `_await_resubscribe`, group
    # timed retry) must wait past that sleep + connect+ack time or it times out
    # BEFORE the resubscribe — production 2026-10-09 17:31:09 group cron lost a
    # message because `_dm_resubscribe_timeout=15` < `_kicked_backoff_seconds=60`.
    KICKED_RESUBSCRIBE_BUFFER = 5.0
    # fork 2026-10-26: once a reconnect lands (SUBSCRIBE acked) the session is live —
    # parked-group timed retries scheduled against the pre-kick kicked-floor no longer
    # need to wait it out; _note_ws_established pulls them forward to this delay.
    RESUBSCRIBE_FLUSH_DELAY = 5.0
    # fork 2026-10-26 (batch 4B): budgeted fast reconnect — see _reconnect_delay /
    # _refill_fast_reconnect_budget. The kicked floor overrides this tier entirely.
    FAST_RECONNECT_BUDGET = 4
    FAST_RECONNECT_DELAY = 1.0
    FAST_RECONNECT_HOLD_SECONDS = 90.0
    serial_receive_loop = True  # _read_events awaits each frame before reading the next

    def __init__(self, config: PlatformConfig):
        super().__init__(config, Platform.WECOM)
        extra = config.extra or {}

        def _extra_float(key: str, default: float) -> float:
            try:
                return float(extra.get(key, default))
            except (TypeError, ValueError):
                return default

        def _setting(*keys: str, env: str = "", default: str = "") -> str:
            return str(next((extra[k] for k in keys if extra.get(k)), None) or (_get_scoped_secret(env, default) if env else "")).strip()

        self._bot_id = _setting("bot_id", env="WECOM_BOT_ID")
        self._secret = _setting("secret", env="WECOM_SECRET")
        self._ws_url = _setting("websocket_url", "websocketUrl", env="WECOM_WEBSOCKET_URL", default=DEFAULT_WS_URL) or DEFAULT_WS_URL
        self._dm_policy = _setting("dm_policy", env="WECOM_DM_POLICY", default="pairing").lower()
        # WECOM_ALLOWED_USERS fallback: env-only allowlist setups otherwise drop every DM at intake.
        self._allow_from = _coerce_list(extra.get("allow_from") or extra.get("allowFrom") or _get_scoped_secret("WECOM_ALLOWED_USERS", ""))
        self._group_policy = _setting("group_policy", env="WECOM_GROUP_POLICY", default="pairing").lower()
        # fork: mirror the DM allowlist — group_policy honors WECOM_GROUP_POLICY, so the
        # group allowlist honors WECOM_GROUP_ALLOWED_USERS too. Without the env fallback an
        # env-only setup (group_policy=allowlist via env, no config extra) runs with an
        # empty group allowlist.
        self._group_allow_from = _coerce_list(
            extra.get("group_allow_from")
            or extra.get("groupAllowFrom")
            or _get_scoped_secret("WECOM_GROUP_ALLOWED_USERS", "")
        )
        self._groups = extra.get("groups") if isinstance(extra.get("groups"), dict) else {}
        self._session = self._ws = self._http_client = self._listen_task = self._heartbeat_task = None
        self._pending_responses: dict[str, asyncio.Future] = {}
        self._reply_queues: dict[str, ReplyQueue] = {}
        self._dedup, self._reply_req_ids = MessageDeduplicator(max_size=DEDUP_MAX_SIZE), {}
        # fork 2026-11-18 (DPMS 561213): the content-keyed dedup for the callbacks that carry no
        # msgid (the platform's re-delivery shape) — see plugins/platforms/wecom/inbound_dedup.py.
        self._init_content_dedup()
        # fork 2026-11-16 (DPMS 561213): chat -> its last sealed stream turn, the anchor an
        # overflow reply continues in follow-up bubbles (streaming.extend_stream_bubble).
        self._last_stream_turn_by_chat: dict[str, Any] = {}
        # Text batching (clients split long messages ~4000 chars); attachment-only frames are held
        # for the merge window so the trailing text callback joins the same event (official: 800ms).
        self._text_batch_delay_seconds = env_float("HERMES_WECOM_TEXT_BATCH_DELAY_SECONDS", 0.6)
        self._text_batch_split_delay_seconds = env_float("HERMES_WECOM_TEXT_BATCH_SPLIT_DELAY_SECONDS", 2.0)
        self._attachment_text_merge_delay_seconds = _extra_float("attachment_text_merge_delay_seconds", 0.8)
        # fork: group pending-redelivery queue (a group send with no live req_id AND a dead
        # proactive aibot_send_msg is stashed and flushed pre-turn on the group's next inbound
        # message — fork 2026-10-06 added the proactive fallback). TTL 0 disables.
        self._group_pending_ttl_seconds = env_float("HERMES_WECOM_GROUP_PENDING_TTL_SECONDS", 21600.0)
        self._group_pending_max = env_int("HERMES_WECOM_GROUP_PENDING_MAX", 5)
        # fork 2026-10-08: dead-window timed retry schedule for parked group sends.
        self._group_retry_delays = _parse_group_retry_delays(os.getenv("HERMES_WECOM_GROUP_RETRY_DELAYS", "30,120"))
        self._group_retry_timers: dict[str, asyncio.TimerHandle] = {}
        self._group_retry_attempts: dict[str, int] = {}
        # fork 2026-10-09: official docs allow ONE live WS subscription per bot — a newer
        # subscribe displaces this one (disconnected_event). Track it to slow our
        # re-subscribe (avoid mutual kicking) and timestamp connection lifetimes for
        # close forensics; see _reconnect_delay / _note_ws_established / _ws_close_detail.
        self._kicked_at_monotonic: Optional[float] = None
        self._connected_at_monotonic: Optional[float] = None
        # fork 2026-10-26: default 60→20 — a displaced subscription's dead window was
        # the dominant cost of the 2026-10 cron-report incident (group retry fired at
        # max(30, 60+5)=65s); 20s keeps the mutual-kick damping while the listen loop
        # reclaims the session in ~20s. Env still overrides for deployments that want
        # the old damping.
        self._kicked_backoff_seconds = max(5.0, env_float("HERMES_WECOM_KICKED_BACKOFF_SECONDS", 20.0))
        # fork 2026-11-16 (DPMS 561213): the server closes the WS at a 600s heartbeat cap
        # (258/265 production closes landed on ~600s) — that close is NOT a displacement.
        # disconnected_event handler exempts connections that held this long.
        self._wecom_heartbeat_cap_seconds = max(300.0, env_float("HERMES_WECOM_HEARTBEAT_CAP_SECONDS", 600.0))
        # fork 2026-10-26 (batch 4B): budgeted fast reconnect — the dead window's bulk
        # was the unconditional listen-loop backoff [2,5,10,30,60]. A connection that
        # held ≥90s earns FAST_RECONNECT_BUDGET quick retries; a flapping link climbs
        # the ladder instead.
        self._fast_reconnect_remaining = self.FAST_RECONNECT_BUDGET
        # fork 2026-10-26 (release fix): the fast tier is granted ONCE per healthy
        # connection — without this flag every failed listen-loop iteration re-granted
        # it and a sustained outage hot-looped at the 1s tier forever.
        self._fast_reconnect_granted = False
        # fork 2026-10-26: did THIS instance take the machine-scoped bot lock? (the
        # process-level set says who may take it; this says who must give it back)
        self._wecom_lock_acquired = False
        # fork 2026-10-26 (release fix): the in-flight parked-queue write tasks — a
        # debounced write that nobody holds can be garbage-collected mid-flight, and
        # the disconnect flush must not race them. A SET, not a single slot: two
        # debounced writes can overlap (the second fires while the first is still in
        # the thread) and a single slot dropped the earlier reference.
        self._pending_write_tasks: set[asyncio.Task] = set()
        # fork 2026-10-26 (release fix): the shutdown flag — during disconnect no new
        # debounced save may be armed (it would die with the loop) and the flush owns
        # the final write.
        self._shutting_down = False
        # fork 2026-10-26 (release fix): bounded retries for a ledger correction the
        # drain had not settled yet (the row is still 'queued' while a multi-chunk
        # report is still being paced out).
        self._pending_correction_timers: dict[str, asyncio.TimerHandle] = {}
        self._pending_correction_attempts: dict[str, int] = {}
        # fork 2026-10-26: the local send relay (out-of-process senders reach THIS
        # gateway's single live subscription instead of opening a competing one)
        self._relay_server = None
        # fork 2026-10-09: pong-verified liveness + subscription recycle, mirroring the
        # official @wecom/aibot-node-sdk WsConnectionManager (maxMissedPong=2, terminate
        # on threshold). A subscription-revoked socket still accepts ping frames at the
        # transport level — production 2026-10-09 08:56 saw 846609 sends on a socket the
        # app-level pings kept "healthy" for hours. See _dispatch_payload pong routing /
        # _heartbeat_loop / _schedule_recycle / _await_resubscribe.
        self._missed_pong_count = 0
        self._max_missed_pong = 2
        self._resubscribe_pending = False
        self._subscribed_gen = 0
        self._subscribed_event: asyncio.Event = asyncio.Event()
        self._dm_resubscribe_timeout = max(5.0, env_float("HERMES_WECOM_DM_RESUBSCRIBE_TIMEOUT", 15.0))
        # Stream keep-alive config (see streaming.py STREAM_* constants).
        self._stream_safe_duration_seconds = _extra_float("stream_safe_duration_seconds", STREAM_SAFE_DURATION_SECONDS)
        self._stream_keepalive_enabled = bool(extra.get("stream_keepalive_enabled", STREAM_KEEPALIVE_ENABLED_DEFAULT))
        self._stream_keepalive_interval_seconds = _extra_float("stream_keepalive_interval_seconds", STREAM_KEEPALIVE_INTERVAL_SECONDS)
        # fork 2026-11-18 (DPMS 561213): send_typing seeds the turn's reply flow at acceptance —
        # the earliest answer a WS callback can get (off by default, like the keep-alive).
        self._stream_early_ack_enabled = bool(extra.get("stream_early_ack_enabled", STREAM_EARLY_ACK_ENABLED_DEFAULT))
        # fork: stable device id across restarts (WECOM_DEVICE_ID) keeps the subscription
        # identity — a fresh random hex per boot can trigger server-side session churn.
        self._device_id = os.getenv("WECOM_DEVICE_ID") or uuid.uuid4().hex
        self._last_chat_req_ids: dict[str, str] = {}
        # Turns keyed f"{chat_id}:{req_id|turn_id}"; expired chats clear on the next inbound req_id.
        self._stream_turns: dict[str, StreamTurn] = {}
        # fork 2026-11-18 (DPMS 561213): chat -> its send_typing seed awaiting the turn's
        # StreamTurn (streaming.py); bounded by the chat count, cleared at the chat's next inbound.
        self._pending_stream_seeds: dict[str, PendingStreamSeed] = {}
        self._stream_expired_chats, self._group_chat_ids = set(), set()  # groups: passive reply first, proactive aibot_send_msg fallback (fork 2026-10-06)
        # fork: (enqueue_time, content) lists per group chat awaiting the next inbound req_id.
        # The learned classification persists to wecom_learned_chats.json (fork 2026-10-08, see
        # learned_chats.py); the pending queue stays in-memory by design (TTL/时效语义).
        self._pending_group_sends: dict[str, list[tuple[float, str]]] = {}
        # fork 2026-10-26 (batch 3): chat -> [(cron execution id, parked_at)] parked in the
        # dead window — a redelivery success corrects their failed ledger rows (see
        # cron/delivery_correction.py); the cron live lane threads the id via send metadata.
        self._pending_group_exec_ids: dict[str, list[tuple[str, float]]] = {}
        # fork 2026-10-26 (release fix): ids whose report was DELIVERED but whose ledger
        # row has not settled yet — the correction is retried from here. Kept apart from
        # the parked ids: a parked report must not be stamped 'delivered' (that would
        # hide a real message loss), while a delivered one must be.
        self._pending_delivered_exec_ids: dict[str, list[tuple[str, float]]] = {}
        # fork 2026-10-26 (batch 4A): debounced disk save for the parked queue (the handle).
        self._pending_save_handle = None
        # fork 2026-10-08: learned classification survives restarts (quiet groups otherwise lose
        # their group semantics and scheduled pushes take the DM branch — 2026-10-08 incident).
        self._learned_save_handle = None
        self._load_learned_chats()
        # fork 2026-10-26 (batch 4A): the parked queue survives restarts — a gateway
        # restart mid-dead-window used to drop every parked report silently.
        self._load_pending()
        # Per-chat FIFO send queues (normal + control lanes) + token buckets — see send_queue.py.
        self._chat_queues, self._chat_workers, self._control_queues, self._control_workers, self._chat_token_usage = {}, {}, {}, {}, {}

    def _startup_failure(self, code: str, message: str, log_msg: str, *args: Any) -> bool:
        self._set_fatal_error(code, message, retryable=True)
        logger.warning(log_msg, self.name, message, *args)
        return False

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        # fork 2026-10-26 (release fix): a fresh session re-opens the parked-queue
        # persistence — the shutdown flag only governs the teardown window.
        self._shutting_down = False
        for available, dep in ((AIOHTTP_AVAILABLE, "aiohttp"), (HTTPX_AVAILABLE, "httpx")):
            if not available:
                return self._startup_failure("wecom_missing_dependency", f"WeCom startup failed: {dep} not installed", "[%s] %s. Run: pip install %s", dep)
        if not self._bot_id or not self._secret:
            return self._startup_failure("wecom_missing_credentials", "WeCom startup failed: WECOM_BOT_ID and WECOM_SECRET are required", "[%s] %s")
        # fork 2026-10-26: machine-scoped bot-identity lock (the platform-lock contract in
        # gateway/AGENTS.md — irc/line/qqbot/signal precedent). The WeCom server allows ONE
        # live WS subscription per bot: a second process (the 2026-10 cron-report incident's
        # external script) displaces the gateway's session and every send in the gap hits the
        # dead window. Fail the second connecter closed instead of fighting over the bot.
        # WECOM_ALLOW_STANDALONE_CONNECT is the operator escape hatch for a script that
        # deliberately accepts the displacement.
        if not self._wecom_lock_escape_allowed():
            lock_key = (_WECOM_LOCK_SCOPE, self._bot_id)
            if getattr(self, "_wecom_lock_acquired", False):
                pass  # our own lock — a same-instance reconnect keeps it
            elif lock_key in _WECOM_LOCKS_HELD:
                # fork 2026-10-26 (release fix): ANOTHER adapter in THIS process holds
                # the bot lock (the live gateway's). Connecting anyway displaces the
                # live subscription in-process — the very incident the lock exists to
                # stop. Fail closed like the out-of-process case; the relay (or the
                # live adapter) is the sanctioned route.
                logger.warning(
                    "[%s] Refusing a second connection for bot %s — this process already "
                    "holds the bot-identity lock (same-PID locks are self-reacquired, so "
                    "the live subscription would be displaced)", self.name, self._bot_id)
                return False
            else:
                if not self._acquire_platform_lock(
                    _WECOM_LOCK_SCOPE, self._bot_id, f"WeCom bot identity {self._bot_id}"
                ):
                    return False
                _WECOM_LOCKS_HELD.add(lock_key)
                self._wecom_lock_acquired = True
        try:
            # Tighter keepalive so idle CLOSE_WAIT drains promptly.
            # See #18451.
            from gateway.platforms.helpers import platform_http_client
            self._http_client = platform_http_client(trust_env=gateway_trust_env())  # must match the redaction below
            await self._open_connection()
            self._mark_connected()
            self._listen_task, self._heartbeat_task = asyncio.create_task(self._listen_loop()), asyncio.create_task(self._heartbeat_loop())
            logger.info("[%s] Connected to %s", self.name, self._ws_url)
            self._wire_plugin_handlers(None)  # ctx.register_platform_handler hooks
            self._start_relay_server()
            return True
        except Exception as exc:  # the raw text may echo an env proxy's secret
            self._set_fatal_error("wecom_connect_error", f"WeCom startup failed: {(shown := describe_proxy_error(exc, env_proxy_for_redaction(self._ws_url, trust_env=gateway_trust_env()))) or exc}", retryable=True)
            logger.error("[%s] Failed to connect: %s", self.name, shown or exc, exc_info=not shown)
            self._release_bot_lock()
            await self._teardown()
            return False

    def _wecom_lock_escape_allowed(self) -> bool:
        """fork 2026-10-26: the operator escape hatch — an intentional ephemeral
        connection (a script that accepts the displacement) may bypass the bot lock."""
        return os.getenv("WECOM_ALLOW_STANDALONE_CONNECT", "").strip().lower() in {
            "1", "true", "yes", "on",
        }

    def _start_relay_server(self) -> None:
        """fork 2026-10-26: publish the local send relay so out-of-process senders (the
        cron worker, an external script, ``hermes send``) reach THIS gateway's single
        live subscription instead of opening a competing one — the bot-identity lock
        refuses the competing connection, so the relay is the sanctioned route. The
        server lives on a daemon thread and dispatches onto the gateway loop."""
        if self._relay_server is not None:
            return
        if os.getenv("WECOM_RELAY", "").strip().lower() in {"0", "false", "off", "no"}:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        from plugins.platforms.wecom.relay_server import start_server

        async def _dispatch(chat_id: str, message: str) -> dict:
            result = await self.send(chat_id, message)
            if getattr(result, "success", False):
                return {"success": True, "platform": "wecom", "chat_id": chat_id,
                        "message_id": getattr(result, "message_id", None)}
            return {"error": str(getattr(result, "error", None) or "WeCom send failed")}

        try:
            self._relay_server = start_server(dispatch=_dispatch, loop=loop, logger_=logger,
                                              bot_id=self._bot_id)
        except Exception as exc:
            # fork 2026-10-26 (release fix): the relay is an OPTIONAL side channel — its
            # failure must never take the (working) platform down at connect time.
            logger.error("[%s] wecom-relay failed to start (%s) — out-of-process senders "
                         "will be refused by the bot-identity lock", self.name, exc)
            self._relay_server = None

    def _stop_relay_server(self) -> None:
        """fork 2026-10-26: take the relay down with the adapter (the port must be free
        for the next connect). fork 2026-10-26 (release fix): also unpublish the
        rendezvous file — a stale file routes later senders to a dead endpoint whose
        error body they would take as the final answer. The rendezvous path is
        MACHINE-scoped, so the file may describe ANOTHER gateway's relay by now:
        unlink it only while it still names THIS process."""
        server = getattr(self, "_relay_server", None)
        if server is None:
            return
        self._relay_server = None
        try:
            server.shutdown()
            server.server_close()
        except Exception as exc:
            logger.debug("[%s] relay server shutdown failed: %s", self.name, exc)
        rendezvous = getattr(server, "relay_rendezvous_path", None)
        if rendezvous is not None:
            self._unpublish_rendezvous(rendezvous)

    @staticmethod
    def _unpublish_rendezvous(path) -> None:
        """Remove the rendezvous file only while it still describes THIS process."""
        try:
            doc = json.loads(path.read_text(encoding="utf-8-sig"))
        except Exception:
            return
        if not isinstance(doc, dict) or doc.get("pid") != os.getpid():
            return  # another gateway owns the file now — leave it alone
        with contextlib.suppress(OSError):
            path.unlink()

    def _release_bot_lock(self) -> None:
        """fork 2026-10-26: hand the bot lock back (connect failure / shutdown). The
        release is PID-guarded in the status module, so a lock this process never took
        is left alone; the process-level set only tracks WHO may acquire."""
        self._release_platform_lock()
        if getattr(self, "_wecom_lock_acquired", False):
            self._wecom_lock_acquired = False
            _WECOM_LOCKS_HELD.discard((_WECOM_LOCK_SCOPE, self._bot_id))

    async def disconnect(self) -> None:
        self._running = False
        # fork 2026-10-26 (release fix): the shutdown flag goes up FIRST — a debounced
        # save armed during the teardown would die with the loop, and the flush below
        # owns the last write.
        self._shutting_down = True
        self._mark_disconnected()
        self._cancel_learned_save()
        # fork 2026-10-26: give the machine-scoped bot lock back so a restarted gateway
        # (or another profile) can connect — a stale lock wedges every later connect.
        self._release_bot_lock()
        self._stop_relay_server()
        # fork 2026-10-26 (release fix): the timers die with the loop anyway, and one
        # firing DURING the flush would mutate the queue while it is being written —
        # cancel them BEFORE the flush, not after.
        for handle in list(getattr(self, "_pending_correction_timers", {}).values()):
            handle.cancel()
        self._pending_correction_timers.clear()
        for handle in list(self._group_retry_timers.values()):
            handle.cancel()
        self._group_retry_timers.clear()
        self._group_retry_attempts.clear()
        # fork 2026-10-26 (batch 4A): a debounced write dropped at exit loses parked
        # content for good — flush it now, awaited (this is the last chance to save).
        # fork 2026-10-26 (release fix): three holes closed — (1) an already-fired
        # debounced write races this flush (last rename wins: the stale snapshot could
        # resurrect delivered entries), so its task is awaited first; (2) a queue drained
        # inside the debounce window left the PRE-drain snapshot on disk because the
        # flush was skipped when the maps were empty — the write runs whenever there is
        # anything to say; (3) a redelivery that lands DURING the write window mutates
        # the queue again — the write repeats until the payload stops changing.
        with contextlib.suppress(Exception):
            await self._flush_pending_to_disk()
        for task in list(self._chat_workers.values()) + list(self._control_workers.values()):
            task.cancel()
        for registry in (self._chat_workers, self._control_workers, self._chat_queues, self._control_queues):
            registry.clear()
        for attr in ("_listen_task", "_heartbeat_task"):
            task = getattr(self, attr)
            if task:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            setattr(self, attr, None)
        self._fail_all(RuntimeError("WeCom adapter disconnected"))
        await self._teardown()
        self._dedup.clear()
        logger.info("[%s] Disconnected", self.name)

    async def _flush_pending_to_disk(self) -> None:
        """fork 2026-10-26 (release fix): the last write of the parked queue.

        The in-flight debounced writes are awaited first (the last rename wins, so a
        stale snapshot must not land after the final one), then the current payload is
        written — repeatedly, until the queue stops changing under us (a redelivery
        that completes during the write window mutates it)."""
        if not self._pending_persist_enabled():
            return
        for task in list(getattr(self, "_pending_write_tasks", None) or ()):
            with contextlib.suppress(Exception):
                await task
        self._cancel_pending_save()
        path = self._pending_queue_path()
        for _ in range(3):
            payload = self._pending_payload()
            if not payload["chats"] and not payload["exec_ids"] and not payload["delivered_ids"] and not path.exists():
                return  # nothing parked and nothing on disk — do not create a junk file
            await self._write_pending(payload, path)
            if payload == self._pending_payload():
                return
        logger.warning("[%s] Parked-group queue kept changing during the disconnect flush — the last write may be stale", self.name)

    def _fail_all(self, exc: Exception) -> None:
        self._fail_pending_responses(exc)
        self._fail_reply_queues(exc)

    async def _cleanup_ws(self) -> None:
        """Close the live websocket, then its session, if any."""
        for attr in ("_ws", "_session"):
            live = getattr(self, attr)
            if live and not live.closed:
                await live.close()
            setattr(self, attr, None)

    async def _teardown(self) -> None:
        """_cleanup_ws, then close the httpx client."""
        await self._cleanup_ws()
        if self._http_client:
            await self._http_client.aclose()
            self._http_client = None

    async def _open_connection(self) -> None:
        await self._cleanup_ws()
        # aiohttp's trust_env does an EXACT scheme match (wss:// needs
        # WSS_PROXY, not HTTP_PROXY), so a deployment that only sets
        # HTTP_PROXY gets NO proxy for the WebSocket and times out behind
        # an HTTP egress proxy (e.g. Tencent Cloud). Resolve the proxy
        # explicitly and pass it to ws_connect; with no proxy configured,
        # fall back to trust_env=True (the previous behavior).
        from gateway.platforms.base import gateway_trust_env, proxy_kwargs_for_aiohttp, resolve_proxy_url
        ws_host = urlparse(self._ws_url).hostname
        proxy_url = resolve_proxy_url(target_hosts=[ws_host] if ws_host else None)
        sess_kw, req_kw = proxy_kwargs_for_aiohttp(proxy_url)
        if not sess_kw:
            # No explicit proxy resolved: honor the gateway.trust_env config gate (upstream).
            sess_kw = {"trust_env": gateway_trust_env() and not bool(proxy_url)}
        # certifi's CA bundle so aiohttp trusts the same roots as urllib/requests (macOS stale OpenSSL path),
        # re-derived when an install-environment rotation deleted the imported one (#137255).
        import ssl as _ssl

        from agent.ssl_verify import certifi_bundle_path
        cafile = certifi_bundle_path()
        _ssl_ctx = _ssl.create_default_context(cafile=cafile)
        _connector = aiohttp.TCPConnector(ssl=_ssl_ctx)
        sess_kw.setdefault("connector", _connector)
        self._session = aiohttp.ClientSession(**sess_kw)
        # Defense-in-depth: if anything between ws_connect and the SUBSCRIBE
        # ack raises (proxy failure, server-side close mid-handshake, errcode
        # on the ack), reset _ws and _session so the next read goes through
        # the "not connected" branch and the listen loop reconnects from a
        # clean state. Without this, a failed handshake leaves _ws pointing
        # at a closed socket, which used to trigger a CPU-spin in the
        # listen loop.
        try:
            self._ws = await self._session.ws_connect(
                self._ws_url,
                heartbeat=HEARTBEAT_INTERVAL_SECONDS * 2,
                timeout=CONNECT_TIMEOUT_SECONDS,
                **req_kw,
            )

            req_id = self._new_req_id("subscribe")
            await self._send_json(
                {
                    "cmd": APP_CMD_SUBSCRIBE,
                    "headers": {"req_id": req_id},
                    "body": {
                        "bot_id": self._bot_id,
                        "secret": self._secret,
                        "device_id": self._device_id,
                    },
                }
            )

            auth_payload = await self._wait_for_handshake(req_id)
            errcode = auth_payload.get("errcode", 0)
            if errcode not in {0, None}:
                errmsg = auth_payload.get("errmsg", "authentication failed")
                raise RuntimeError(f"{errmsg} (errcode={errcode})")
            self._note_ws_established()  # fork 2026-10-09: uptime stamp + displacement flag clear
        except BaseException:
            # Close the session/ws we just opened so a failed handshake
            # doesn't leak an aiohttp ClientSession (seen as "Unclosed
            # client session" warnings during network outages with
            # repeated reconnect attempts). try/except guards against
            # CancelledError during the close itself; aiohttp close() is
            # idempotent so calling on an already-closed object is safe.
            if self._ws:
                try:
                    await self._ws.close()
                except Exception:
                    pass
            self._ws = None
            if self._session:
                try:
                    await self._session.close()
                except Exception:
                    pass
            self._session = None
            raise

    async def _wait_for_handshake(self, req_id: str) -> dict[str, Any]:
        if not self._ws:
            raise RuntimeError("WebSocket not initialized")
        loop = asyncio.get_running_loop()
        deadline = loop.time() + CONNECT_TIMEOUT_SECONDS
        while (remaining := deadline - loop.time()) > 0:
            msg = await asyncio.wait_for(self._ws.receive(), timeout=remaining)
            if msg.type == aiohttp.WSMsgType.TEXT:
                payload = self._parse_json(msg.data)
                if not payload or payload.get("cmd") == APP_CMD_PING:
                    continue
                if self._payload_req_id(payload) == req_id:
                    return payload
                logger.debug("[%s] Ignoring pre-auth payload: %s", self.name, payload.get("cmd"))
            elif msg.type in {aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.ERROR}:
                raise RuntimeError(f"WeCom websocket closed during authentication{self._ws_close_detail()}")
        raise TimeoutError("Timed out waiting for WeCom subscribe acknowledgement")

    async def _listen_loop(self) -> None:
        backoff_idx = 0
        while self._running:
            try:
                await self._read_events()
                backoff_idx = 0
            except asyncio.CancelledError:
                return
            except Exception as exc:
                if not self._running:
                    return
                logger.warning("[%s] WebSocket error: %s", self.name, exc)
                self._fail_all(RuntimeError("WeCom connection interrupted"))
                # fork 2026-10-26 (batch 4B): a connection that held ≥90s earns a fresh
                # fast-tier budget (the stamp still describes the connection that died).
                self._refill_fast_reconnect_budget()
                await asyncio.sleep(self._reconnect_delay(backoff_idx))  # fork 2026-10-09: displacement floors the delay
                backoff_idx += 1
                try:
                    await self._open_connection()
                    backoff_idx = 0
                    self._mark_connected()
                    logger.info("[%s] Reconnected", self.name)
                except Exception as reconnect_exc:
                    logger.warning("[%s] Reconnect failed: %s", self.name, reconnect_exc)

    def _reconnect_delay(self, backoff_idx: int) -> float:
        """fork 2026-10-09: backoff seconds for the next reconnect; a recent displacement
        (disconnected_event) floors the delay — an ephemeral competing connection finishes
        and goes away before we re-subscribe, and each subscribe kicks the other side
        (official exclusivity rule), so an eager retry would start a mutual-kick war and
        hammer the aibot_subscribe rate protection. fork 2026-10-26 (batch 4B): before the
        ladder, a budgeted fast tier (~1s + jitter) covers reconnects after a genuinely
        healthy connection — the kicked floor still wins over everything (and consumes no
        budget); once the budget burns, the ladder takes over."""
        if self._kicked_at_monotonic is not None:
            return self._kicked_backoff_seconds
        if self._fast_reconnect_remaining > 0:
            import random as _random

            self._fast_reconnect_remaining -= 1
            return self.FAST_RECONNECT_DELAY * (1.0 + _random.random() / 10.0)
        return RECONNECT_BACKOFF[min(backoff_idx, len(RECONNECT_BACKOFF) - 1)]

    def _refill_fast_reconnect_budget(self) -> None:
        """fork 2026-10-26 (batch 4B): refill the fast tier only after a connection proved
        healthy (held ≥ FAST_RECONNECT_HOLD_SECONDS) — called from the listen loop BEFORE
        the sleep, when ``_connected_at_monotonic`` still stamps the connection that just
        died. fork 2026-10-26 (release fix): the grant is ONCE per healthy connection —
        the stamp is never cleared, so without the flag every failure iteration of a
        sustained outage re-granted the budget and the reconnect delay was pinned at
        ~1s forever (ladder unreachable, subscribe rate hammered)."""
        if self._fast_reconnect_granted:
            return
        connected_at = self._connected_at_monotonic
        if connected_at is not None and time.monotonic() - connected_at >= self.FAST_RECONNECT_HOLD_SECONDS:
            self._fast_reconnect_granted = True
            self._fast_reconnect_remaining = self.FAST_RECONNECT_BUDGET

    def _note_ws_established(self) -> None:
        """fork 2026-10-09: SUBSCRIBE acked — stamp the connection start (uptime forensics),
        clear the displacement flag (we hold the subscription again) and reset the
        per-connection liveness state (pong counter, recycle-pending marker, resubscribe
        generation for _await_resubscribe waiters)."""
        self._connected_at_monotonic = time.monotonic()
        self._kicked_at_monotonic = None
        self._missed_pong_count = 0
        self._resubscribe_pending = False
        self._subscribed_gen += 1
        self._subscribed_event.set()
        # fork 2026-10-26 (release fix): a NEW connection can earn a fresh fast-tier
        # grant when it dies — the flag is one-grant-per-connection.
        self._fast_reconnect_granted = False
        # fork 2026-10-26: session live again — pull parked-group retry timers forward
        # (never backward) so parked sends go out seconds after the resubscribe instead
        # of riding the schedule they got while kicked/disconnected.
        if self._group_retry_timers:
            loop = asyncio.get_running_loop()
            for chat_id, handle in list(self._group_retry_timers.items()):
                remaining = handle.when() - loop.time()
                handle.cancel()
                self._group_retry_timers[chat_id] = loop.call_later(
                    min(self.RESUBSCRIBE_FLUSH_DELAY, max(0.0, remaining)),
                    lambda cid=chat_id: self._group_retry_fire(cid),
                )
            logger.info("[%s] Subscription re-established — pulled %d parked-group retry timer(s) forward (≤%.0fs)", self.name, len(self._group_retry_timers), self.RESUBSCRIBE_FLUSH_DELAY)
        # fork 2026-10-26 (release fix): a queue restored from disk has NO retry timer —
        # without arming one here the restored report was delivered only if the group
        # happened to post an inbound message before the TTL (the quiet-group case the
        # persistence exists for). Arm timers for parked chats that have none
        # (_schedule_group_retry is idempotent per chat and respects the attempt cap).
        for chat_id in list(getattr(self, "_pending_group_sends", None) or {}):
            if chat_id not in self._group_retry_timers:
                try:
                    self._schedule_group_retry(chat_id)
                except RuntimeError:
                    break  # no running loop (a synchronous caller) — the next connect arms it
        # fork 2026-10-26 (release fix): ids restored from disk whose report was already
        # DELIVERED — nothing will redeliver them, so the correction needs its own retry
        # (the ledger row may settle after the restart).
        for chat_id in list(getattr(self, "_pending_delivered_exec_ids", None) or {}):
            if chat_id in self._pending_correction_timers:
                continue
            try:
                self._rearm_correction_retry(
                    chat_id, list(self._pending_delivered_exec_ids.get(chat_id) or []))
            except RuntimeError:
                break  # no running loop (a synchronous caller) — the next connect arms it

    def _resubscribe_window(self, base: float) -> float:
        """fork 2026-10-09 hotfix: extend a resubscribe-aware wait when the listen loop
        is in the kicked-backoff sleep. Without this, a DM/group retry whose nominal
        timeout is shorter than ``_kicked_backoff_seconds`` (e.g. the 15s DM default
        vs a larger kicked backoff) always times out BEFORE the resubscribe — every kicked+846609
        message is lost. Buffer covers connect+ack after the backoff ends. The base
        value still wins when it's already longer (an operator may have raised the
        retry budget for other reasons)."""
        if self._kicked_at_monotonic is None:
            return base
        return max(base, self._kicked_backoff_seconds + self.KICKED_RESUBSCRIBE_BUFFER)

    def _schedule_recycle(self, reason: str) -> None:
        """fork 2026-10-09: the subscription can die while the socket stays transport-alive
        (app-level pings keep a zombie open — production 2026-10-09 08:56: sends 846609'd
        four minutes BEFORE the server closed the socket). Close it once per episode; the
        listen loop's reconnect path then resubscribes (its backoff floors at the kicked
        backoff when a newer subscription displaced us, so an ephemeral competitor finishes
        first instead of a mutual-kick war). Closing before re-subscribing also keeps us at
        ONE connection — the old "never close, second subscribe kicks the first" fear only
        applies to opening a second connection while the first is still alive."""
        if self._resubscribe_pending or not self._ws or self._ws.closed:
            return
        self._resubscribe_pending = True
        self._subscribed_event.clear()
        logger.warning("[%s] Subscription unusable (%s) — recycling connection to resubscribe", self.name, reason)
        asyncio.ensure_future(self._close_ws_for_recycle())

    async def _close_ws_for_recycle(self) -> None:
        ws = self._ws
        if ws is not None:
            with contextlib.suppress(Exception):
                await ws.close()

    async def _await_resubscribe(self, timeout: float) -> bool:
        """fork 2026-10-09: wait (bounded) for a fresh SUBSCRIBE ack after scheduling a
        connection recycle — the DM dead-window retry uses this so a cron push that hit
        846609 redelivers within seconds instead of being lost outright (groups have the
        timed-retry queue; DMs had nothing before this). fork 2026-10-09 hotfix: when
        kicked, the listen loop is in its backoff sleep so the timeout must ride it out
        — see ``_resubscribe_window``."""
        target_gen = self._subscribed_gen + 1
        self._schedule_recycle("errcode 846609 (awaiting resubscribe)")
        timeout = self._resubscribe_window(timeout)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self._subscribed_gen >= target_gen:
                return True
            try:
                await asyncio.wait_for(self._subscribed_event.wait(), timeout=max(0.01, deadline - time.monotonic()))
            except TimeoutError:
                break
            self._subscribed_event.clear()
        return self._subscribed_gen >= target_gen

    def _ws_close_detail(self, msg: Optional[aiohttp.WSMessage] = None) -> str:
        """fork 2026-10-09: forensic suffix for websocket-close errors — close code/reason,
        transport exception and connection uptime. Without it the close raise sites were
        indistinguishable: a server-side displacement (4xxx) looked exactly like a network
        drop (1006)."""
        code = getattr(self._ws, "close_code", None)
        reason = ""
        if msg is not None and isinstance(msg.data, tuple):
            code = code if code is not None else (msg.data[0] if len(msg.data) > 0 else None)
            reason = str(msg.data[1]) if len(msg.data) > 1 else ""
        parts = []
        if code is not None:
            parts.append(f"code={code}")
        if reason:
            parts.append(f"reason={reason!r}")
        exc = None
        with contextlib.suppress(Exception):
            exc = self._ws.exception() if self._ws else None
        if exc is not None:
            parts.append(f"exc={exc!r}")
        if self._connected_at_monotonic is not None:
            parts.append(f"uptime={time.monotonic() - self._connected_at_monotonic:.0f}s")
        return f" ({', '.join(parts)})" if parts else ""

    async def _read_events(self) -> None:
        if not self._ws:
            raise RuntimeError("WebSocket not connected")
        # Guard against the post-failed-handshake zombie state: ``_ws`` is set
        # but the server closed the socket during ``_wait_for_handshake``,
        # so the while-loop body below would skip and the function would
        # silently return — making ``_listen_loop`` CPU-spin with no reconnect.
        # Raising here routes the failure back through the listen loop's
        # reconnect path with proper backoff and logging.
        if self._ws.closed:
            raise RuntimeError(f"WeCom websocket already closed before read{self._ws_close_detail()}")

        while self._running and self._ws and not self._ws.closed:
            msg = await self._ws.receive()
            if msg.type in (aiohttp.WSMsgType.TEXT, aiohttp.WSMsgType.BINARY):
                await self._handle_frame(msg.data, msg.type == aiohttp.WSMsgType.BINARY)
            elif msg.type in {aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSING}:
                raise RuntimeError(f"WeCom websocket closed{self._ws_close_detail(msg)}")
            else:
                logger.info("[%s] Inbound frame ignored: WSMsgType=%s", self.name, msg.type)

    async def _handle_frame(self, data: Any, is_binary: bool) -> None:
        """Parse one TEXT/BINARY frame and dispatch it; every drop is logged at INFO."""
        data_len = len(data) if isinstance(data, (str, bytes, bytearray)) else -1
        if is_binary:  # WeCom should send TEXT; log a preview so an unhandled transport isn't silently dropped
            decoded = data.decode("utf-8", errors="replace") if isinstance(data, (bytes, bytearray)) else "<undecodable>"
            logger.info("[%s] Inbound BINARY frame received (len=%d) head=%r — attempting JSON parse", self.name, data_len, decoded[:200])
        payload = self._parse_json(data)
        if payload:
            await self._dispatch_payload(payload)
        elif is_binary:
            logger.info("[%s] BINARY frame not parseable as JSON — dropped", self.name)
        else:  # _parse_json logged the detail; make the DROP itself visible at INFO
            logger.info("[%s] Inbound TEXT frame dropped (unparseable/non-dict) len=%d", self.name, data_len)

    async def _heartbeat_loop(self) -> None:
        try:
            while self._running:
                await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)
                try:
                    if self._ws and not self._ws.closed:
                        # fork 2026-10-09: verify pong ACKs before the next ping (official
                        # @wecom/aibot-node-sdk WsConnectionManager semantics, maxMissedPong=2).
                        # A subscription-revoked socket still accepts ping frames at the
                        # transport level, so without ACK counting a zombie stays "healthy"
                        # forever (production 2026-10-09: 846609 at 08:56 on a socket the
                        # server closed only at 09:00).
                        if self._missed_pong_count >= self._max_missed_pong:
                            logger.warning(
                                "[%s] No heartbeat ack for %d consecutive pings — connection considered dead, recycling",
                                self.name, self._missed_pong_count,
                            )
                            self._schedule_recycle(f"no pong for {self._missed_pong_count} heartbeats")
                            continue
                        self._missed_pong_count += 1
                        # Official SDK/doc ping shape is {cmd, headers} — no body (path/101463).
                        await self._send_json({"cmd": APP_CMD_PING, "headers": {"req_id": self._new_req_id("ping")}})
                except Exception as exc:
                    logger.debug("[%s] Heartbeat send failed: %s", self.name, exc)
        except asyncio.CancelledError:
            pass

    async def _dispatch_payload(self, payload: dict[str, Any]) -> None:
        req_id = self._payload_req_id(payload)
        cmd = str(payload.get("cmd") or "")
        body_dict = payload.get("body") if isinstance(payload.get("body"), dict) else None
        if self._reply_queues and cmd != APP_CMD_PING:
            logger.debug("[%s] _dispatch_payload[ALL]: req_id=%s cmd=%r active_queues=%s", self.name, req_id or "(none)", cmd or "(empty)", list(self._reply_queues.keys()))
        if req_id and self._reply_queues.get(req_id):
            logger.debug(
                "[%s] _dispatch_payload: req_id=%s cmd=%r has_pending_ack=%s errcode=%s in_NON_RESPONSE=%s payload_keys=%s", self.name, req_id, cmd,
                self._reply_queues[req_id].pending_ack is not None, body_dict.get("errcode", "N/A") if body_dict is not None else "N/A", cmd in NON_RESPONSE_COMMANDS, list(payload.keys()),
            )
        # fork 2026-10-09: heartbeat acks come back with our "ping-" req_id (the official
        # aibot-node-sdk keys them by req_id prefix, cmd-less or with a pong cmd) — route
        # them BEFORE the reply/pending machinery so the heartbeat loop can count ACKs.
        # errcode!=0 keeps the count (SDK behavior): warn and move on.
        if req_id.startswith("ping"):
            if payload.get("errcode", 0) == 0:
                self._missed_pong_count = 0
            else:
                logger.warning(
                    "[%s] Heartbeat ack error: errcode=%s errmsg=%s",
                    self.name, payload.get("errcode"), payload.get("errmsg"),
                )
            return
        # Reply-queue acks (inbound req_id, no/other cmd) MUST win over _pending_responses.
        if req_id and cmd not in NON_RESPONSE_COMMANDS:
            if self._resolve_reply_ack(req_id, payload):
                return
            if req_id in self._pending_responses:
                future = self._pending_responses[req_id]
                if future and not future.done():
                    future.set_result(payload)
                return
        if cmd in CALLBACK_COMMANDS:
            await self._on_message(payload)
            return
        if cmd == APP_CMD_PING:
            # Answer server pings or the subscription eventually dies with
            # errcode 846609: the server pings the app over the long
            # connection and expects a pong keyed to the same req_id.
            if req_id:
                await self._send_json({
                    "cmd": APP_CMD_PONG,
                    "headers": {"req_id": req_id},
                    "body": {},
                })
            return
        if cmd == APP_CMD_EVENT_CALLBACK:
            # fork 2026-10-09: official schema nests the event type at body.event.eventtype
            # (the earlier flat body.event_type read NEVER matched — the displacement
            # warning below was dead code and every kick sailed past as a DEBUG
            # "Ignoring WeCom event" line). Docs: one live subscription per bot; a newer
            # subscribe (duplicate instance, or an out-of-process standalone/ephemeral
            # send) displaces this one and the server closes us right after.
            body = payload.get("body") or {}
            event = body.get("event") if isinstance(body.get("event"), dict) else {}
            event_type = str(event.get("eventtype") or body.get("event_type") or "")
            if event_type == "disconnected_event":
                # fork 2026-11-16 (DPMS 561213): a connection that held up to the server's
                # heartbeat cap was closed by the server itself, not displaced — no kicked
                # floor, and the req_id maps survive (purging them on every 10-min heartbeat
                # close broke reply routing for long turns: 20min-class delivery delays).
                # Fast reconnect only; the socket is still dead, so the recycle stands.
                connected_at = self._connected_at_monotonic
                uptime = None if connected_at is None else time.monotonic() - connected_at
                if uptime is not None and uptime >= 0.9 * self._wecom_heartbeat_cap_seconds:
                    self._schedule_recycle("server heartbeat-cap close")
                    logger.info(
                        "[%s] WeCom WS closed by server heartbeat cap (uptime≈%.0fs) — "
                        "normal fast reconnect, keeping req_id maps",
                        self.name, uptime,
                    )
                else:
                    self._kicked_at_monotonic = time.monotonic()
                    # fork 2026-10-26: recycle the zombie socket NOW — the server displaces the
                    # subscription before it CLOSEs the socket, and every send in that gap passes
                    # _require_ws and eats a REAL 846609 (2026-10 cron report). Closing here puts
                    # the listen loop on its reconnect path immediately; the kicked floor still
                    # spaces the re-subscribe (mutual-kick damping unchanged). req_id caches die
                    # with the displaced session — purge them too instead of waiting for a send
                    # to discover it (mirror of the 846609 path).
                    self._last_chat_req_ids.clear()
                    self._reply_req_ids.clear()
                    self._schedule_recycle("disconnected_event")
                    logger.warning(
                        "[%s] Displaced by a newer WeCom WS subscription (disconnected_event) — "
                        "official docs allow ONE live connection per bot; a duplicate gateway "
                        "instance or an out-of-process standalone/ephemeral send opened a "
                        "competing connection. Reconnecting no sooner than %.0fs "
                        "(HERMES_WECOM_KICKED_BACKOFF_SECONDS).",
                        self.name, self._kicked_backoff_seconds,
                    )
            # Route aibot events (e.g. enter_chat welcome) to the handler.
            await self._on_event(payload)
            return

        # Unrouted payload — did not match reply-queue, pending-response,
        # callback, ping, or event. If WeCom delivers group messages under a
        # cmd not in CALLBACK_COMMANDS, they land here and are dropped. Log at
        # INFO with cmd + body keys so we can spot an unhandled callback cmd.
        body_keys = list(payload.get("body", {}).keys()) if isinstance(payload.get("body"), dict) else None
        logger.info(
            "[%s] Unrouted websocket payload dropped: cmd=%r req_id=%s body_keys=%s",
            self.name, cmd or "(empty)", req_id or "(none)", body_keys,
        )

    def _fail_pending_responses(self, exc: Exception) -> None:
        for req_id, future in list(self._pending_responses.items()):
            if not future.done():
                future.set_exception(exc)
            self._pending_responses.pop(req_id, None)

    def _require_ws(self) -> None:
        if not self._ws or self._ws.closed:
            raise RuntimeError("WeCom websocket is not connected")

    async def _send_json(self, payload: dict[str, Any]) -> None:
        self._require_ws()
        await self._ws.send_json(payload)

    async def _request(self, cmd: str, req_id: str, body: dict[str, Any], timeout: float) -> dict[str, Any]:
        future = self._pending_responses[req_id] = asyncio.get_running_loop().create_future()
        try:
            await self._send_json({"cmd": cmd, "headers": {"req_id": req_id}, "body": body})
            return await asyncio.wait_for(future, timeout=timeout)
        finally:
            self._pending_responses.pop(req_id, None)

    async def send_welcome(self, reply_req_id: str, content: str) -> None:
        """Send a welcome message via ``aibot_respond_welcome_msg``."""
        try:
            await self._send_reply_request(
                reply_req_id,
                {"msgtype": "text", "text": {"content": content[: self.MAX_MESSAGE_LENGTH]}},
                cmd=APP_CMD_RESPONSE_WELCOME,
            )
        except Exception as exc:
            logger.debug("[%s] welcome send failed: %s", self.name, exc)

    async def _on_event(self, payload: dict[str, Any]) -> None:
        """Handle ``aibot_event_callback`` events (e.g. enter_chat welcome)."""
        body = payload.get("body") or {}
        event = body.get("event") or {}
        eventtype = str(event.get("eventtype") or "")
        req_id = self._payload_req_id(payload)

        if eventtype == "enter_chat" and req_id:
            user_id = str((body.get("from") or {}).get("userid") or "")
            name = user_id or "朋友"
            await self.send_welcome(req_id, f"你好 {name}！我是 AI 助手，有什么可以帮您的吗？")
            return

        logger.debug("[%s] Ignoring WeCom event: %s", self.name, eventtype)

    async def _send_request(self, cmd: str, body: dict[str, Any], timeout: float = REQUEST_TIMEOUT_SECONDS) -> dict[str, Any]:
        self._require_ws()
        return await self._request(cmd, self._new_req_id(cmd), body, timeout)

    async def _send_reply_request(self, reply_req_id: str, body: dict[str, Any], cmd: str = APP_CMD_RESPONSE, timeout: float = REQUEST_TIMEOUT_SECONDS) -> dict[str, Any]:
        """Send a reply frame correlated to an inbound callback req_id."""
        self._require_ws()
        normalized = self._require_reply_req_id(reply_req_id)
        if cmd != APP_CMD_RESPONSE:
            # welcome frames use their own cmd and their own correlation slot
            return await self._request(cmd, normalized, body, timeout)
        # fork 2026-09-30 (audit 2026-09-29 module-1 H2): respond_msg frames share the req_id
        # namespace with stream frames — route through the single reply registry.
        return await self._send_reply_correlated(normalized, body, timeout)

    @staticmethod
    def _require_reply_req_id(reply_req_id: str) -> str:
        normalized = str(reply_req_id or "").strip()
        if not normalized:
            raise ValueError("reply_req_id is required")
        return normalized

    @staticmethod
    def _new_req_id(prefix: str) -> str:
        return f"{prefix}-{uuid.uuid4().hex}"

    @staticmethod
    def _payload_req_id(payload: dict[str, Any]) -> str:
        headers = payload.get("headers")
        return str(headers.get("req_id") or "") if isinstance(headers, dict) else ""

    @staticmethod
    def _parse_json(raw: Any) -> Optional[dict[str, Any]]:
        raw_len = len(raw) if isinstance(raw, (str, bytes)) else -1
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            # WeCom sometimes sends raw control chars inside JSON strings; strict=False accepts them.
            try:
                text = raw if isinstance(raw, str) else raw.decode("utf-8", errors="replace")
                payload = json.JSONDecoder(strict=False).decode(text)
                logger.info("WeCom payload required strict=False fallback (len=%d)", raw_len)
            except Exception as exc2:
                tail = raw[-100:] if isinstance(raw, (str, bytes)) and len(raw) > 100 else raw
                logger.warning("Failed to parse WeCom payload (strict=False also failed): error=%s len=%d tail=%r", exc2, raw_len, tail)
                return None
        except Exception as exc:
            logger.warning("Failed to parse WeCom payload: error=%s len=%d", exc, raw_len)
            return None
        return payload if isinstance(payload, dict) else None

    async def _on_message(self, payload: dict[str, Any]) -> None:
        body = payload.get("body")
        if not isinstance(body, dict):
            return
        req_id = self._payload_req_id(payload)
        sender = _dict_or_empty(body, "from")
        sender_id = str(sender.get("userid") or "").strip()
        chat_id = str(body.get("chatid") or sender_id).strip()
        # fork 2026-11-18 (DPMS 561213): the dedup key of the inbound.
        # A callback WITH a msgid keeps its msgid (the platform's own id — unchanged behaviour).
        # A callback WITHOUT one (the platform's re-delivery shape, production hm-5958d932-1f3) is
        # keyed by its CONTENT, so the re-delivery of ONE user message is recognisable as such
        # instead of running the agent a second time for it.
        raw_msgid = str(body.get("msgid") or "").strip()
        msg_id = raw_msgid or str(req_id or uuid.uuid4().hex)
        content_key = None if raw_msgid else self._content_key_for(body, sender_id, chat_id)
        if content_key is not None:
            if await self._handle_content_keyed_inbound(
                content_key=content_key, msg_id=msg_id, chat_id=chat_id, sender_id=sender_id, req_id=req_id
            ):
                return
        elif self._dedup.is_duplicate(msg_id):
            # INFO: a msgid redelivered after a processing exception is dropped for the TTL.
            logger.info("[%s] Duplicate message %s ignored (dedup drop) req_id=%s sender=%r chattype=%r", self.name, msg_id, req_id, sender.get("userid") if sender else None, body.get("chattype"))
            return
        if req_id:
            bounded_put(self._reply_req_ids, msg_id, req_id, DEDUP_MAX_SIZE)
        logger.info("[%s] Inbound callback: chattype=%r chatid=%r sender=%r msgtype=%r has_chatid=%s", self.name, body.get("chattype"), body.get("chatid"), sender_id, body.get("msgtype"), bool(body.get("chatid")))
        if not chat_id:
            logger.info("[%s] Missing chat id, skipping message; body_keys=%s", self.name, list(body.keys()))
            return
        is_group = str(body.get("chattype") or "").lower() == "group"
        if not self._admit_inbound(is_group, chat_id, sender_id):
            return
        # fork 2026-11-16 (DPMS 561213): a fresh inbound makes the chat's last sealed stream
        # stale — it no longer addresses the authoritative reply slot, so its pending overflow
        # bubbles must not be finished from here any more.
        _last_turn = self._last_stream_turn_by_chat.get(chat_id)
        if _last_turn is not None:
            _last_turn.req_id_fresh = False
        # Post-policy: cache req_id so sends can fall back to passive reply (required in groups).
        self._remember_chat_req_id(chat_id, req_id)
        # fork: flush any pending group redeliveries — pre-turn reply frames on a fresh req_id are
        # legal (welcome + approval-prompt precedents), and this runs before the text-batch/turn so
        # the redelivery is ordered ahead of the reply on the same per-chat normal lane.
        if self._pending_group_sends.get(chat_id):
            self._flush_group_pending(chat_id)
        text, reply_text = self._extract_text(body)
        if is_group and text:
            text = re.sub(r"^@\S+\s*", "", text).strip()  # "@Bot /approve" -> "/approve"
        media_urls, media_types = await self._extract_media(body)
        message_type = self._derive_message_type(body, text, media_types)
        has_reply_context = bool(reply_text and (text or media_urls))
        if reply_text and not has_reply_context:  # quote-only message: the quote becomes the text
            text = reply_text
        if not text and not media_urls:
            logger.info("[%s] Empty WeCom message skipped: is_group=%s chat=%s msgtype=%r", self.name, is_group, chat_id, body.get("msgtype"))
            return
        source = self.build_source(chat_id=chat_id, chat_type="group" if is_group else "dm", user_id=sender_id or None, user_name=sender_id or None,
                                   message_id=msg_id)
        event = MessageEvent(
            text=text, message_type=message_type, source=source, raw_message=payload, message_id=msg_id, media_urls=media_urls, media_types=media_types,
            reply_to_message_id=f"quote:{msg_id}" if has_reply_context else None, reply_to_text=reply_text if has_reply_context else None, timestamp=datetime.now(tz=UTC),
        )
        # Only plain text is batched, EXCEPT attachment-only messages, which are held so the
        # trailing text callback merges instead of "interrupting" a run the attachment spawned.
        has_pending_batch = self._text_batch_key(event) in self._pending_text_batches
        is_attachment_only = bool(media_urls) and not (text or "").strip()
        if (message_type == MessageType.TEXT and (self._text_batch_delay_seconds > 0 or has_pending_batch)) or (is_attachment_only and self._attachment_text_merge_delay_seconds > 0):
            self._enqueue_text_event(event)
        else:
            await self.handle_message(event)

    # ------------------------------------------------------------------
    # Text message aggregation (handles WeCom client-side splits)
    # ------------------------------------------------------------------

    def _text_batch_key(self, event: MessageEvent) -> str:
        """Session-scoped key for text message batching."""
        from gateway.session import build_session_key
        return build_session_key(
            event.source,
            group_sessions_per_user=str(
                self.config.extra.get("group_sessions_per_user")
                or os.getenv("WECOM_GROUP_SESSIONS_PER_USER", "false")
            ).strip().lower() in {"true", "1", "yes", "on"},
            thread_sessions_per_user=self.config.extra.get("thread_sessions_per_user", False),
            profile=self._session_key_profile(event.source),
        )

    def _admit_inbound(self, is_group: bool, chat_id: str, sender_id: str) -> bool:
        """Apply group_policy / dm_policy at intake; logs and returns False when dropped."""
        if not is_group:
            allowed = self._is_dm_intake_allowed(sender_id)
            if not allowed:
                logger.info("[%s] DM sender %s blocked by policy", self.name, sender_id)
            return allowed
        # fork 2026-10-08: classify AND persist — pre-policy by design, so a policy-dropped
        # group still gets group semantics on the send path (passive-first, ⏰ parking).
        self._note_learned_group(chat_id)
        allowed = self._is_group_allowed(chat_id, sender_id)
        if not allowed:
            logger.info(
                "[%s] Group message DROPPED by policy: chat=%s sender=%s group_policy=%r (set group_policy to 'open' or add to group_allow_from to receive)",
                self.name, chat_id, sender_id, self._group_policy,
            )
        return allowed

    def _enqueue_text_event(self, event: MessageEvent) -> None:
        """Buffer + reset the flush timer; real text joining a buffered attachment promotes it to TEXT and inherits the quote context."""
        existing = self._pending_text_batches.get(self._text_batch_key(event))
        super()._enqueue_text_event(event)  # merge text/media + restart the flush timer
        if existing is not None and event.text and event.text.strip():
            existing.message_type = MessageType.TEXT
            if event.reply_to_text and not existing.reply_to_text:
                existing.reply_to_text = event.reply_to_text
                existing.reply_to_message_id = event.reply_to_message_id

    def _text_batch_delay_for(self, pending: Optional[MessageEvent]) -> float:
        if pending is not None and pending.media_urls and not (pending.text or "").strip():
            return self._attachment_text_merge_delay_seconds  # attachment-only: wait for the text frame
        return super()._text_batch_delay_for(pending)

    @staticmethod
    def _extract_text(body: dict[str, Any]) -> tuple[str, Optional[str]]:
        msgtype = str(body.get("msgtype") or "").lower()
        if msgtype == "mixed":
            items = _dict_or_empty(body, "mixed").get("msg_item")
            text_parts = [_content_of(item, "text") for item in (items if isinstance(items, list) else []) if isinstance(item, dict) and str(item.get("msgtype") or "").lower() == "text"]
        else:  # voice transcript / appmsg attachment title (filename) follow the text; empties drop below
            text_parts = [
                _content_of(body, "text"), _content_of(body, "voice") if msgtype == "voice" else "",
                str(_dict_or_empty(body, "appmsg").get("title") or "").strip() if msgtype == "appmsg" else "",
            ]
        quote = _dict_or_empty(body, "quote")
        quote_type = str(quote.get("msgtype") or "").lower()
        reply_text = _content_of(quote, quote_type) or None if quote_type in ("text", "voice") else None
        return "\n".join(part for part in text_parts if part).strip(), reply_text

    @staticmethod
    def _derive_message_type(body: dict[str, Any], text: str, media_types: list[str]) -> MessageType:
        if any(mtype.startswith(("application/", "text/")) for mtype in media_types):
            return MessageType.DOCUMENT
        if any(mtype.startswith("image/") for mtype in media_types):
            return MessageType.TEXT if text else MessageType.PHOTO
        if str(body.get("msgtype") or "").lower() == "voice":
            return MessageType.VOICE
        return MessageType.TEXT

    def _entry_matches(self, entries: list[str], target: str) -> bool:
        return _entry_matches(entries, target)

    def _is_group_allowed(self, chat_id: str, sender_id: str) -> bool:
        """Per-group ``groups.<id>.allow_from`` restricts senders on top of the chat-level policy."""
        if not super()._is_group_allowed(chat_id):
            return False
        group_cfg = self._resolve_group_cfg(chat_id)
        sender_allow = _coerce_list(group_cfg.get("allow_from") or group_cfg.get("allowFrom"))
        return _entry_matches(sender_allow, sender_id) if sender_allow else True

    def _resolve_group_cfg(self, chat_id: str) -> dict[str, Any]:
        """Exact key, then case-insensitive key, then ``"*"``; only dict values count."""
        if not isinstance(self._groups, dict):
            return {}
        lowered = chat_id.lower()
        candidates = (self._groups.get(chat_id), next((v for k, v in self._groups.items() if isinstance(k, str) and k.lower() == lowered and isinstance(v, dict)), None), self._groups.get("*"))
        return next((c for c in candidates if isinstance(c, dict)), {})

    def _remember_chat_req_id(self, chat_id: str, req_id: str) -> None:
        """Cache the chat's latest inbound req_id; a fresh one also resurrects its stream channel."""
        chat_id, req_id = str(chat_id or "").strip(), str(req_id or "").strip()
        if chat_id and req_id:
            bounded_put(self._last_chat_req_ids, chat_id, req_id, DEDUP_MAX_SIZE)
            self._stream_expired_chats.discard(chat_id)

    def _reply_req_id_for_message(self, reply_to: Optional[str]) -> Optional[str]:
        normalized = str(reply_to or "").strip()
        return None if not normalized or normalized.startswith("quote:") else self._reply_req_ids.get(normalized)

    def _cached_reply_req_id(self, chat_id: str, reply_to: Optional[str]) -> Optional[str]:
        """Explicit reply_to mapping, else the chat's last inbound req_id."""
        return self._reply_req_id_for_message(reply_to) or self._last_chat_req_ids.get(chat_id)

    def _stash_group_pending(self, chat_id: str, content: str, execution_id: Optional[str] = None) -> bool:
        """fork: park an undeliverable group send for redelivery on the chat's next inbound req_id.

        Both group channels must be dead to land here (passive req_id gone AND proactive
        aibot_send_msg failed — e.g. a chat that never messaged the bot, the official
        prerequisite); the entry is flushed pre-turn by ``_flush_group_pending``. Returns True when
        the content is parked (or already parked — the live and standalone cron lanes both land
        here with identical content, so exact-content dedup collapses the duplicate attempt
        without dropping the redelivery). ``execution_id`` (fork 2026-10-26, batch 3): the cron
        live lane's execution — a redelivery success corrects its settled-failed ledger row.
        """
        pending = getattr(self, "_pending_group_sends", None)  # bare __new__ test stubs skip queueing
        if pending is None:
            return False
        ttl = getattr(self, "_group_pending_ttl_seconds", 21600.0)
        if ttl <= 0:
            return False
        now = time.time()
        entries = [(ts, text) for ts, text in pending.get(chat_id, []) if now - ts < ttl]
        if not entries:
            self._group_retry_attempts.pop(chat_id, None)  # fork 2026-10-08: fresh parking episode — retry budget restored
        # fork 2026-10-26 (release fix): the duplicate check runs BEFORE the cap — the live
        # and standalone lanes park identical content, and a duplicate must never evict
        # an older undelivered report from a full queue.
        content_ts: Optional[float] = next((ts for ts, text in entries if text == content), None)
        if content_ts is not None:
            logger.info("[%s] Group send already queued for redelivery (chat=%s, queued=%d) — duplicate live/standalone attempt not re-queued", self.name, chat_id, len(entries))
        else:
            max_pending = max(1, int(getattr(self, "_group_pending_max", 5) or 1))
            while len(entries) >= max_pending:  # newest scheduled reports matter more; drop oldest
                dropped_ts, _ = entries.pop(0)
                logger.warning("[%s] Group pending queue full (chat=%s, max=%d) — dropping entry scheduled %s", self.name, chat_id, max_pending, time.strftime("%H:%M", time.localtime(dropped_ts)))
                # fork 2026-10-26 (release fix): the ids and the pending corrections of
                # the dropped content go with it — they can never be delivered now, so a
                # correction for them would stamp a never-delivered report 'delivered'.
                self._drop_exec_ids(chat_id, [eid for eid, ts in self._pending_group_exec_ids.get(chat_id, []) if ts == dropped_ts])
                self._drop_delivered_exec_ids(chat_id, [eid for eid, ts in self._pending_delivered_exec_ids.get(chat_id, []) if ts == dropped_ts])
                self._cancel_pending_retry(chat_id)
            content_ts = now
            entries.append((now, content))
        pending[chat_id] = entries
        if execution_id and getattr(self, "_pending_group_exec_ids", None) is not None:
            # fork 2026-10-26 (release fix): each id rides its CONTENT's park timestamp —
            # the correction then targets exactly the report that was delivered, and an
            # id can never fire for content whose entries expired past the TTL.
            exec_ids = self._pending_group_exec_ids.setdefault(chat_id, [])
            if not any(eid == execution_id for eid, _ts in exec_ids):
                exec_ids.append((execution_id, content_ts))
        self._schedule_pending_save()  # fork 2026-10-26 (batch 4A): parked content must survive a restart
        logger.warning("[%s] Group send queued for redelivery on next group message (chat=%s, queued=%d, ttl=%.0fs)", self.name, chat_id, len(entries), ttl)
        return True

    def _flush_group_pending(self, chat_id: str) -> None:
        """Redeliver parked group sends on the fresh inbound req_id (fire-and-forget).

        Each entry goes through the normal ``send()`` lane so ordering with the upcoming turn reply
        holds; a failed redelivery is dropped (``is_redelivery`` blocks re-stashing — a fresh
        req_id failing means a later one will not help either).
        """
        pending = getattr(self, "_pending_group_sends", None)
        if not pending:
            return
        ttl = getattr(self, "_group_pending_ttl_seconds", 21600.0)
        now = time.time()
        stashed = pending.pop(chat_id, [])
        self._schedule_pending_save()  # fork 2026-10-26 (batch 4A): the queue changed
        entries = [(ts, text) for ts, text in stashed if now - ts < ttl]
        # fork 2026-10-26 (release fix): entries past the TTL are dropped here — so are
        # their correction ids (correcting content that was never delivered would be a
        # false 'delivered').
        expired_ts = {ts for ts, _text in stashed} - {ts for ts, _text in entries}
        for ts in expired_ts:
            self._drop_exec_ids(chat_id, [eid for eid, e_ts in self._pending_group_exec_ids.get(chat_id, []) if e_ts == ts])
        if len(entries) != len(stashed):
            logger.info("[%s] Group redelivery: %d expired of %d stashed entries dropped (chat=%s, ttl=%.0fs)", self.name, len(stashed) - len(entries), len(stashed), chat_id, ttl)
        for ts, content in entries:
            header = f"⏰ 定时补发（原定 {time.strftime('%H:%M', time.localtime(ts))}）"
            # No pre-slice: _send_inner byte-segments downstream; the header rides segment 1.
            # fork 2026-10-26 (release fix): the park timestamp scopes the ledger
            # correction to THIS report — a sibling report still parked on the chat must
            # not be stamped 'delivered'.
            asyncio.ensure_future(self._redeliver_group_pending(chat_id, f"{header}\n---\n{content}", park_ts=ts))

    async def _redeliver_group_pending(self, chat_id: str, composed: str, park_ts: Optional[float] = None) -> None:
        """One flushed entry; never raises into the event loop (fire-and-forget owner)."""
        try:
            result = await self.send(chat_id, composed, metadata={"is_redelivery": True})
        except Exception as exc:
            logger.warning("[%s] Group redelivery raised and was dropped (chat=%s): %s", self.name, chat_id, exc)
            self._forget_lost_content(chat_id, park_ts)
            return
        if not getattr(result, "success", False):
            logger.warning("[%s] Group redelivery failed and was dropped (chat=%s, error=%s)", self.name, chat_id, getattr(result, "error", None))
            self._forget_lost_content(chat_id, park_ts)
            return
        # fork 2026-10-26 (batch 3): the redelivery landed — the cron rows parked with it
        # are no longer failures.
        self._correct_executions_after_redelivery(chat_id, park_ts)

    def _forget_lost_content(self, chat_id: str, park_ts: Optional[float]) -> None:
        """fork 2026-10-26 (release fix): the inbound flush drops a failed redelivery BY
        DESIGN — the content is gone, so its correction ids must go with it. Keeping
        them would let a later sibling delivery stamp the lost report 'delivered'."""
        if park_ts is None:
            return
        self._drop_exec_ids(chat_id, [eid for eid, ts in self._pending_group_exec_ids.get(chat_id, []) if ts == park_ts])
        self._drop_delivered_exec_ids(chat_id, [eid for eid, ts in self._pending_delivered_exec_ids.get(chat_id, []) if ts == park_ts])

    def _schedule_group_retry(self, chat_id: str) -> None:
        """fork 2026-10-08: 846609 dead-window — retry parked group sends after the
        resubscribe instead of only waiting for the group's next inbound. One timer per
        chat (the live+standalone cron lanes stash identical content ~35ms apart and
        coalesce here); attempts are capped at len(_group_retry_delays). fork 2026-10-09
        hotfix: when kicked the first attempt would otherwise fire INSIDE the
        kicked-backoff sleep and 846609 again — extend the delay to ride it out (see
        ``_resubscribe_window``)."""
        if chat_id in self._group_retry_timers:
            return
        delays = getattr(self, "_group_retry_delays", ()) or ()
        attempt = self._group_retry_attempts.get(chat_id, 0)
        if attempt >= len(delays):
            return
        delay = self._resubscribe_window(float(delays[attempt]))
        loop = asyncio.get_running_loop()
        self._group_retry_timers[chat_id] = loop.call_later(
            delay, lambda cid=chat_id: self._group_retry_fire(cid)
        )
        logger.info("[%s] Group send parked in the 846609 dead window — timed retry in %.0fs (chat=%s)", self.name, delay, chat_id)

    def _group_retry_fire(self, chat_id: str) -> None:
        self._group_retry_timers.pop(chat_id, None)
        asyncio.ensure_future(self._group_retry_flush(chat_id))

    async def _group_retry_flush(self, chat_id: str) -> None:
        """Timed flush of parked entries: deliver VERBATIM (on time — no ⏰ header), keep
        entries parked on failure (unlike the inbound flush's drop-on-failure: at +30s the
        req_id cache is still empty and the resubscribe may genuinely not be done)."""
        pending = getattr(self, "_pending_group_sends", None)
        entries = list(pending.get(chat_id, [])) if pending else []
        if not entries:
            self._group_retry_attempts.pop(chat_id, None)
            return
        ttl = getattr(self, "_group_pending_ttl_seconds", 21600.0)
        now = time.time()
        dead_session = False
        delivered_ts: list[float] = []
        for ts, content in entries:
            if now - ts >= ttl:
                self._drop_exec_ids(chat_id, [eid for eid, e_ts in self._pending_group_exec_ids.get(chat_id, []) if e_ts == ts])
                continue
            result = await self.send(chat_id, content, metadata={"is_redelivery": True})
            if getattr(result, "success", False):
                self._unstash_group_pending(chat_id, ts, content)
                delivered_ts.append(ts)
            elif _is_subscription_lost_error(getattr(result, "error", "")):
                dead_session = True
        remaining = [e for e in (pending.get(chat_id) or []) if now - e[0] < ttl]
        # fork 2026-10-26 (release fix): each delivered entry corrects ITS OWN ids — the
        # chat-granular sweep also stamped ids whose report was lost (the inbound flush
        # drops a failed redelivery), booking a never-delivered report 'delivered'.
        for ts in delivered_ts:
            self._correct_executions_after_redelivery(chat_id, ts)
        if not remaining:
            self._group_retry_attempts.pop(chat_id, None)
            return
        if delivered_ts or not dead_session:
            return  # non-dead failures stay parked for the inbound ⏰ flush
        self._group_retry_attempts[chat_id] = self._group_retry_attempts.get(chat_id, 0) + 1
        self._schedule_group_retry(chat_id)

    def _unstash_group_pending(self, chat_id: str, ts: float, content: str) -> None:
        """Remove one delivered entry from the pending queue (timed-retry success path)."""
        pending = getattr(self, "_pending_group_sends", None)
        entries = pending.get(chat_id) if pending else None
        if not entries:
            return
        with contextlib.suppress(ValueError):
            entries.remove((ts, content))
        if not entries:
            pending.pop(chat_id, None)
        self._schedule_pending_save()  # fork 2026-10-26 (batch 4A): the queue changed

    # fork 2026-10-26 (release fix): the drain settles a delivery row only after its
    # WHOLE paced send returns, so a parked redelivery can land while the row is still
    # 'queued' — correct then, the fence refuses, and the correction was lost forever.
    # Retry a bounded number of times instead; ids past the pending TTL are dropped
    # (their content is long gone — correcting them would be a false 'delivered').
    _CORRECTION_RETRY_DELAYS = (30.0, 60.0, 120.0)

    def _correct_executions_after_redelivery(self, chat_id: str, park_ts: Optional[float] = None) -> None:
        """fork 2026-10-26 (batch 3): parked content delivered — correct the settled-failed
        cron ledger rows the parked sends came from (cron/delivery_correction.py; the
        correction is double-fenced and idempotent, so extra calls are no-ops).

        fork 2026-10-26 (release fix): the attempt is scoped to the report that was
        DELIVERED (``park_ts``) — a report still parked on the chat, or one whose content
        was lost, must never be stamped 'delivered' (a false stamp hides a real message
        loss). Every caller knows which entry it delivered; None means "every id of this
        chat" and is reserved for a whole-chat sweep."""
        ids = getattr(self, "_pending_group_exec_ids", None)
        if not ids:
            return
        stored = list(ids.get(chat_id) or [])
        if park_ts is None:
            targets = stored
        else:
            targets = [pair for pair in stored if pair[1] == park_ts]
        if not targets:
            return
        try:
            from cron.delivery_correction import correct_failed_delivery
        except Exception as exc:
            # An embedding that ships the adapter without cron: corrections are
            # unavailable, not pending — drop the ids, never arm a retry for them.
            logger.debug("[%s] Delivery correction unavailable (%s)", self.name, exc)
            self._drop_exec_ids(chat_id, [eid for eid, _ts in targets])
            return
        ttl = getattr(self, "_group_pending_ttl_seconds", 21600.0)
        now = time.time()
        unsettled: list[tuple[str, float]] = []
        for execution_id, parked_at in targets:
            if ttl > 0 and now - parked_at >= ttl:
                logger.info("[%s] Cron delivery %s correction dropped — parked past the %.0fs TTL (chat=%s)", self.name, execution_id, ttl, chat_id)
                continue
            if correct_failed_delivery(execution_id):
                logger.info("[%s] Cron delivery %s corrected to delivered after parked redelivery (chat=%s)", self.name, execution_id, chat_id)
            else:
                unsettled.append((execution_id, parked_at))
        # the attempted ids no longer describe PARKED content — the report went out
        self._drop_exec_ids(chat_id, [eid for eid, _ts in targets])
        self._rearm_correction_retry(chat_id, unsettled)
        # fork 2026-10-26 (release fix): the correction state moved to the delivered map
        # — persist it, a restart must not lose a pending correction.
        self._schedule_pending_save()

    def _drop_exec_ids(self, chat_id: str, execution_ids: list[str]) -> None:
        """Remove settled/attempted cron execution ids from the parked map."""
        ids = getattr(self, "_pending_group_exec_ids", None)
        if not ids or not execution_ids:
            return
        dropped = set(execution_ids)
        remaining = [pair for pair in (ids.get(chat_id) or []) if pair[0] not in dropped]
        if remaining:
            ids[chat_id] = remaining
        else:
            ids.pop(chat_id, None)

    def _drop_delivered_exec_ids(self, chat_id: str, execution_ids: list[str]) -> None:
        """Remove correction ids whose content can never be delivered any more."""
        delivered = getattr(self, "_pending_delivered_exec_ids", None)
        if not delivered or not execution_ids:
            return
        dropped = set(execution_ids)
        remaining = [pair for pair in (delivered.get(chat_id) or []) if pair[0] not in dropped]
        if remaining:
            delivered[chat_id] = remaining
        else:
            delivered.pop(chat_id, None)

    def _rearm_correction_retry(self, chat_id: str, unsettled: list[tuple[str, float]]) -> None:
        """fork 2026-10-26 (release fix): keep the ids the ledger has not settled yet and
        retry a bounded number of times. The unsettled ids move to the DELIVERED map —
        their report went out, so correcting them is right; they wait there for the
        ledger to settle. The DELIVERED map is the single source of truth for "what
        still needs a correction": one timer per chat while it holds something."""
        delivered = getattr(self, "_pending_delivered_exec_ids", None)
        if delivered is None:
            return
        if unsettled:
            merged = delivered.setdefault(chat_id, [])
            for pair in unsettled:
                if not any(eid == pair[0] for eid, _ts in merged):
                    merged.append(pair)
        elif not delivered.get(chat_id):
            self._cancel_correction_retry(chat_id)
            self._pending_correction_attempts.pop(chat_id, None)  # fresh episode next time
            return
        if chat_id in self._pending_correction_timers:
            return  # a retry is already armed for this chat
        attempts = self._pending_correction_attempts.get(chat_id, 0)
        if attempts >= len(self._CORRECTION_RETRY_DELAYS):
            # fork 2026-10-26 (release fix): a give-up is TERMINAL for these ids — leaving
            # them in the map re-armed a fresh budget on every reconnect, forever.
            given_up = delivered.pop(chat_id, [])
            self._pending_correction_attempts.pop(chat_id, None)
            logger.warning("[%s] Cron delivery correction gave up after %d retries (chat=%s) — %d row(s) stay as recorded", self.name, attempts, chat_id, len(given_up))
            self._schedule_pending_save()
            return
        delay = self._CORRECTION_RETRY_DELAYS[attempts]
        self._pending_correction_attempts[chat_id] = attempts + 1
        loop = asyncio.get_running_loop()
        self._pending_correction_timers[chat_id] = loop.call_later(
            delay, lambda cid=chat_id: self._correction_retry_fire(cid))

    def _cancel_pending_retry(self, chat_id: str) -> None:
        """fork 2026-10-26 (release fix): the chat's last parked content was evicted and
        its corrections were dropped — with nothing left to correct, an armed retry would
        only find the chat empty, reset the attempt budget, and re-arm a fresh cycle."""
        if self._pending_delivered_exec_ids.get(chat_id) or self._pending_group_exec_ids.get(chat_id):
            return
        self._cancel_correction_retry(chat_id)
        self._pending_correction_attempts.pop(chat_id, None)

    def _correction_retry_fire(self, chat_id: str) -> None:
        self._pending_correction_timers.pop(chat_id, None)
        with contextlib.suppress(Exception):
            self._retry_delivered_corrections(chat_id)

    def _retry_delivered_corrections(self, chat_id: str) -> None:
        """Retry the corrections for reports that were DELIVERED but whose ledger row
        has not settled yet (the drain settles a row only after its WHOLE paced send
        returns, so a redelivery can land while the row is still 'queued')."""
        delivered = getattr(self, "_pending_delivered_exec_ids", None)
        if not delivered:
            return
        entries = list(delivered.get(chat_id) or [])
        if not entries:
            self._pending_correction_attempts.pop(chat_id, None)
            return
        try:
            from cron.delivery_correction import correct_failed_delivery
        except Exception as exc:
            logger.debug("[%s] Delivery correction unavailable (%s)", self.name, exc)
            return
        ttl = getattr(self, "_group_pending_ttl_seconds", 21600.0)
        now = time.time()
        still_unsettled: list[tuple[str, float]] = []
        for execution_id, parked_at in entries:
            if ttl > 0 and now - parked_at >= ttl:
                logger.info("[%s] Cron delivery %s correction dropped — parked past the %.0fs TTL (chat=%s)", self.name, execution_id, ttl, chat_id)
                continue
            if correct_failed_delivery(execution_id):
                logger.info("[%s] Cron delivery %s corrected to delivered on retry (chat=%s)", self.name, execution_id, chat_id)
            else:
                still_unsettled.append((execution_id, parked_at))
        if still_unsettled:
            delivered[chat_id] = still_unsettled
        else:
            delivered.pop(chat_id, None)
        self._rearm_correction_retry(chat_id, still_unsettled)
        self._schedule_pending_save()  # the correction state changed — persist it

    def _cancel_correction_retry(self, chat_id: str) -> None:
        handle = self._pending_correction_timers.pop(chat_id, None)
        if handle is not None:
            handle.cancel()

    async def _force_reconnect_on_stale_subscription(self, errcode: int) -> None:
        """On 846609 (subscription lost) drop req_ids bound to the dead session AND recycle
        the connection: the socket can outlive the subscription by hours (app-level pings
        keep a zombie open — production 2026-10-09 08:56 saw 846609 four minutes before the
        server closed the socket), so without an explicit close every later send keeps
        failing until the server acts. The reconnect's subscribe reclaims the session
        unless a newer connection holds it — that case is the displacement path (warning +
        elevated backoff, see _reconnect_delay); we close our socket BEFORE subscribing, so
        we never hold two live connections."""
        if errcode != STREAM_NOT_SUBSCRIBED_ERRCODE:
            return
        logger.warning("[%s] Got errcode %d (subscription lost) — clearing stale state", self.name, errcode)
        self._last_chat_req_ids.clear()
        self._reply_req_ids.clear()
        self._schedule_recycle(f"errcode {errcode}")

    @staticmethod
    def _response_error(response: dict[str, Any]) -> Optional[str]:
        errcode = response.get("errcode", 0)
        return None if errcode in {0, None} else f"WeCom errcode {errcode}: {response.get('errmsg') or 'unknown error'}"

    @classmethod
    def _raise_for_wecom_error(cls, response: dict[str, Any], operation: str) -> None:
        error = cls._response_error(response)
        if error:
            raise RuntimeError(f"{operation} failed: {error}")

    async def _send_reply_markdown(self, reply_req_id: str, content: str) -> dict[str, Any]:
        # fork 2026-09-30: sequential segments on one req_id — same multi-frame
        # precedent the stream path set (APP_CMD_RESPONSE frames are versioned per
        # req_id). NOTE production watchpoint: if WeCom ever replaces (errcode 6000)
        # instead of stacking markdown reply frames, segment tails will vanish —
        # watch agent.log for 6000 on multi-segment sends after rollout.
        segments = _markdown_segments(content)
        if not segments:
            # 注意：不要用 "send reply markdown failed:" 前缀——那是生产旧镜像的判别指纹
            raise RuntimeError("send reply markdown: empty content")
        response: dict[str, Any] = {}
        for segment in segments:
            response = await self._send_reply_request(reply_req_id, {"msgtype": "markdown", "markdown": {"content": segment}})
            # "segment" 措辞同样是反指纹：错误串前缀绝不能是 "send reply markdown failed:"
            self._raise_for_wecom_error(response, "send reply markdown segment")
        return response

    async def _send_proactive_markdown(self, chat_id: str, content: str, chat_type: Optional[int] = None) -> dict[str, Any]:
        segments = _markdown_segments(content)
        if not segments:
            raise RuntimeError("send proactive markdown: empty content")
        response: dict[str, Any] = {}
        for segment in segments:
            # fork 2026-10-06: chat_type only sent when explicit — DMs keep the historical unset
            # body (0/absent = compat mode); groups pass 2 per official aibot_send_msg docs.
            body: dict[str, Any] = {"chatid": chat_id, "msgtype": "markdown", "markdown": {"content": segment}}
            if chat_type is not None:
                body["chat_type"] = chat_type
            response = await self._send_request(APP_CMD_SEND, body)
            # 质量评审 C-1：非末段 errcode 曾被后续成功段覆盖 → 静默部分丢失 + 假成功
            self._raise_for_wecom_error(response, "send proactive markdown segment")
        return response

    async def _group_proactive_send(self, chat_id: str, content: str) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        """fork 2026-10-06: official aibot_send_msg accepts group chatids (chat_type=2; docs:
        群聊填回调事件中获取的 chatid, prerequisite = the chat has messaged the bot before).
        Passive reply stays first choice; this is the fallback when no live req_id exists
        (scheduled pushes, post-846609 purge). Returns (response, None) or (None, error)."""
        try:
            response = await self._send_proactive_markdown(chat_id, content, chat_type=2)
        except (TimeoutError, RuntimeError) as exc:
            return None, str(exc)
        error = self._response_error(response)
        return (response, None) if error is None else (None, error)

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None, metadata: Optional[dict[str, Any]] = None) -> SendResult:
        """Send standalone markdown (never touches active streams); serialized per chat for the 30 msgs/min
        limit (846607). ``metadata["is_approval_prompt"]`` uses the control lane."""
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        metadata = metadata or {}  # pops mutate the caller's dict on purpose (consumed flags)
        is_control = metadata.pop("is_approval_prompt", False)
        # Approval *confirmations* must not consume the req_id the stream consumer still needs.
        force_proactive = bool(metadata.pop("force_proactive_send", False))
        # fork: a flushed pending entry must never re-stash on failure (redelivery loop guard).
        is_redelivery = bool(metadata.pop("is_redelivery", False))
        # fork 2026-11-18 (DPMS 561213): an overflow bubble is a PART of a reply the stream already
        # presented — that reply is already on file, and a fragment must not overwrite it.
        is_reply_overflow = bool(metadata.pop("is_reply_overflow", False))
        # fork 2026-10-26 (batch 3): a cron queued delivery carries its execution id — a
        # parked redelivery that later succeeds corrects the settled-failed ledger row.
        execution_id = str(metadata.pop("execution_id", "") or "") or None
        # One queued send per chunk so each one draws a token from the 30 msgs/min bucket.
        chunks = self.truncate_message(content, self.MAX_MESSAGE_LENGTH)
        # fork 2026-10-26 (release fix): one execution id belongs to the WHOLE report, but
        # each chunk parks separately and the chunks go out independently (one can be
        # redelivered while a sibling is still parked, and a lost chunk is dropped). Only
        # a single-chunk report may be corrected off one chunk's delivery — otherwise a
        # 1-of-N delivery would stamp the execution 'delivered' and hide the lost chunks.
        chunk_execution_id = execution_id if len(chunks) == 1 else None
        # fork 2026-11-16 (DPMS 561213): every part of ONE reply queues in the same order on the
        # per-chat queue; the reply lane keeps this reply's sends from being overtaken by another
        # reply to the same chat, and letting queued overflow bubbles go first (see reply_lane.py).
        async with reply_lane(chat_id):
            result = await send_chunks(chunks, lambda chunk: self._send_reply_part(chat_id, chunk, reply_to, force_proactive=force_proactive, is_control=is_control, is_redelivery=is_redelivery, execution_id=chunk_execution_id))
        # fork 2026-11-18 (DPMS 561213): remember the reply that was delivered, so a re-delivery
        # of the SAME inbound can be answered with this text instead of running the agent again.
        # ``reply_to`` is the inbound's own message id (the gateway's reply anchor), so the reply
        # is filed under its own message and never under another one's. A re-delivery's own send
        # (is_redelivery) records nothing: its text is already on file under its key.
        if result.success and not is_redelivery and not is_reply_overflow:
            self._record_delivered_reply(chat_id, content, req_id=reply_to)
        return result

    async def _send_reply_part(self, chat_id: str, content: str, reply_to: Optional[str], *, force_proactive: bool = False, is_control: bool = False, is_redelivery: bool = False, execution_id: Optional[str] = None) -> SendResult:
        """fork 2026-11-16 (DPMS 561213): one queued part of a reply — behind its overflow bubbles.

        When the stream delivery of THIS turn queued overflow bubbles (the reply overflowed the
        frame), they go out before this part, in order (a refused bubble and every bubble after it
        are regular-sent by the adapter's seal). The gateway sends the body only when it was
        not handed to those bubbles (no overflow claim), so a part is never filtered against them:
        a short part that merely appears inside the reply text is still the gateway's own content."""
        chat = str(chat_id or "").strip()
        consumer = self._overflow_drain_target(chat)
        if consumer is not None:
            pending = await consumer.harvest_overflow()
            if pending:
                await self.send_overflow_bubbles(chat, pending)
        return await send_chunks([content], lambda chunk: self._enqueue_chat_send(
            chat, lambda: self._send_inner(chat, chunk, reply_to, force_proactive=force_proactive, is_control=is_control, is_redelivery=is_redelivery, execution_id=execution_id), is_control=is_control))

    # ------------------------------------------------------------------
    # Overflow bubbles (fork 2026-11-16, DPMS 561213)
    # ------------------------------------------------------------------
    # A reply too long for the final stream frame is sent as sealed follow-up bubbles of its
    # bubble (WeComStreamDelivery.attach_overflow). Its sends carry them first; the consumer's
    # run loop flushes whatever a send did not take once the reply is finished.

    @staticmethod
    def _overflow_drain_target(chat_id: str) -> Optional[Any]:
        """The reply consumer published for the turn this send belongs to (StreamConsumerPublication)."""
        from gateway.platforms.helpers import current_stream_consumer
        consumer = current_stream_consumer()
        if consumer is None or getattr(consumer, "chat_id", None) != chat_id:
            return None
        return consumer if isinstance(getattr(consumer, "overflow_parts", None), list) else None

    async def send_overflow_bubbles(self, chat_id: str, pending: list) -> None:
        """Seal already-taken overflow bubbles (bytes) of a reply, oldest first. The first the
        stream refuses, and every bubble after it, goes out through the regular send as
        segments, in order and numbered."""
        draft = getattr(self, "extend_stream_bubble", None)
        for index, part in enumerate(pending):
            async with reply_lane(chat_id):  # one lane entry per bubble: never overtakes a frame
                sealed = callable(draft) and await draft(chat_id, _overflow_bubble_body(part))
            if sealed:
                continue
            logger.warning("[%s] overflow bubble %d/%d refused for chat %s — regular-sending it and the rest",
                           self.name, index + 1, len(pending), chat_id)
            rest = pending[index:]
            for offset, remaining in enumerate(rest):
                body = _overflow_bubble_body(remaining)
                marker = overflow_indicator(offset + 1, len(rest)) + "\n" if len(rest) > 1 else ""
                for segment in self._markdown_segments(body) or [body]:
                    # fork 2026-11-18 (DPMS 561213): is_reply_overflow — a bubble of a reply
                    # already on file; never recorded, or the fragment would overwrite the full
                    # reply the re-delivery replay waits for.
                    await self.send(chat_id, marker + segment, metadata={"is_reply_overflow": True})
            return

    def _is_group_chat(self, chat_id: str) -> bool:
        """fork: single source of truth for group-ness — inbound-learned set UNION
        operator-configured groups. The learned set persists to
        ``<HERMES_HOME>/wecom_learned_chats.json`` (fork 2026-10-08) so a restart no
        longer wipes it; a configured group keeps its group semantics (passive-first
        reply, redelivery parking, no agent fallback) across restarts either way.
        (getattr: bare __new__ test stubs drive send paths without __init__.)
        (audit 2026-09-29 module-1 M1.7)"""
        return chat_id in self._group_chat_ids or chat_id in getattr(self, "_groups", {})

    async def _send_inner(self, chat_id: str, content: str, reply_to: Optional[str] = None, *, force_proactive: bool = False, is_control: bool = False, is_redelivery: bool = False, execution_id: Optional[str] = None) -> SendResult:
        """Send under the per-chat queue; force_proactive skips passive reply except in groups."""
        is_group_chat = self._is_group_chat(chat_id)
        try:
            reply_req_id = None if force_proactive and not is_group_chat else self._cached_reply_req_id(chat_id, reply_to)
            if reply_req_id:
                try:
                    response = await self._send_reply_markdown(reply_req_id, content)
                except TimeoutError:
                    # fork 2026-11-18 (DPMS 561213): TimeoutError here is ONLY the ack wait
                    # (_send_reply_correlated raises past asyncio.wait_for AFTER _send_json put
                    # the bytes on the wire) — WeCom rendered the reply and the ack is merely
                    # late/never (official late-ack semantics; the stream final already treats
                    # it as delivered, streaming._send_reply_queued). A proactive fallback
                    # re-send would be the same reply a SECOND time (14 historical "Passive
                    # reply failed ()" DMs). Report delivered-assumed; a real loss is the
                    # redelivery ledger's to catch. RuntimeError (an errcode refusal —
                    # 846604/846608 expired, nothing delivered) keeps the fallback below.
                    logger.warning(
                        "[%s] Passive reply ack timeout (chat=%s req_id=%s) — bytes already sent, treating as delivered (no proactive fallback)",
                        self.name, chat_id, reply_req_id,
                    )
                    return SendResult(success=True, message_id=uuid.uuid4().hex[:12], raw_response={"errcode": 0, "errmsg": "ack_timeout_assumed_delivered", "ack_pending": True})
                except RuntimeError as passive_err:
                    if is_group_chat:
                        # fork 2026-10-06: passive reply died (stale req_id after a resubscribe) — the
                        # official aibot_send_msg delivers to groups too (chat_type=2); try it, then park.
                        logger.warning("[%s] Passive reply failed for group chat %s (%s) — trying proactive aibot_send_msg", self.name, chat_id, passive_err)
                        response, proactive_error = await self._group_proactive_send(chat_id, content)
                        if proactive_error is None:
                            logger.info("[%s] Group send delivered via proactive aibot_send_msg after passive failure (chat=%s)", self.name, chat_id)
                            return SendResult(success=True, message_id=self._payload_req_id(response) or uuid.uuid4().hex[:12], raw_response=response)
                        stashed = not is_control and not is_redelivery and self._stash_group_pending(chat_id, content, execution_id=execution_id)
                        combined = f"Group send failed (passive: {passive_err}; proactive: {proactive_error})" + (" (queued for redelivery on next group message)" if stashed else "")
                        if stashed and _is_subscription_lost_error(combined):
                            self._schedule_group_retry(chat_id)
                        return self._send_failure(combined, _is_subscription_lost_error(combined))
                    # req_id may be stale after a reconnect — proactive send needs none.
                    logger.warning("[%s] Passive reply failed (%s), falling back to proactive send", self.name, passive_err)
                    response = await self._send_proactive_markdown(chat_id, content)
            elif is_group_chat:
                # fork 2026-10-06: quiet group at fire time (no live req_id) — official aibot_send_msg
                # supports group chatids; deliver proactively instead of parking for the next inbound.
                logger.info("[%s] No cached req_id for group chat %s — sending via proactive aibot_send_msg", self.name, chat_id)
                response, proactive_error = await self._group_proactive_send(chat_id, content)
                if proactive_error is None:
                    return SendResult(success=True, message_id=self._payload_req_id(response) or uuid.uuid4().hex[:12], raw_response=response)
                logger.warning("[%s] Group proactive send failed (chat=%s): %s", self.name, chat_id, proactive_error)
                stashed = not is_control and not is_redelivery and self._stash_group_pending(chat_id, content, execution_id=execution_id)
                message = f"Group proactive send failed: {proactive_error}" + (" (queued for redelivery on next group message)" if stashed else "")
                if stashed and _is_subscription_lost_error(proactive_error):
                    self._schedule_group_retry(chat_id)
                # 846609 schedules the stale-req_id purge even when stashed — the cache holds dead req_ids.
                return self._send_failure(message, _is_subscription_lost_error(proactive_error))
            else:
                try:
                    response = await self._send_proactive_markdown(chat_id, content)
                except Exception as exc:
                    # fork 2026-10-09: 846609 on a live-but-unsubscribed socket — recycle the
                    # connection and retry once after the resubscribe (recovery is seconds; the
                    # cron delivery would otherwise be lost outright — production 2026-10-09
                    # 08:56, DM target, both live and standalone lanes failed). Redeliveries
                    # skip this (loop guard); a multi-segment partial may duplicate an already
                    # delivered head segment — accepted, same tradeoff as the group timed retry.
                    if not _is_subscription_lost_error(exc) or is_redelivery:
                        raise
                    if not await self._await_resubscribe(timeout=self._dm_resubscribe_timeout):
                        raise
                    response = await self._send_proactive_markdown(chat_id, content)
        except TimeoutError:
            return SendResult(success=False, error="Timeout sending message to WeCom")
        except Exception as exc:
            logger.error("[%s] Send failed: %s", self.name, exc)
            return self._send_failure(str(exc), _is_subscription_lost_error(exc))
        if error := self._response_error(response):
            return self._send_failure(error, response.get("errcode", 0) == STREAM_NOT_SUBSCRIBED_ERRCODE)
        return SendResult(success=True, message_id=self._payload_req_id(response) or uuid.uuid4().hex[:12], raw_response=response)

    def _send_failure(self, error: str, subscription_lost: bool) -> SendResult:
        """Failed SendResult; on 846609 schedule the stale-req_id purge so later sends recover."""
        if subscription_lost:
            asyncio.ensure_future(self._force_reconnect_on_stale_subscription(STREAM_NOT_SUBSCRIBED_ERRCODE))
        return SendResult(success=False, error=error)

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        return {"name": chat_id, "type": "group" if chat_id and chat_id.lower().startswith("group") else "dm"}


_QR_GENERATE_URL = "https://work.weixin.qq.com/ai/qc/generate"
_QR_QUERY_URL = "https://work.weixin.qq.com/ai/qc/query_result"
_QR_CODE_PAGE = "https://work.weixin.qq.com/ai/qc/gen?source=hermes&scode="
_QR_POLL_INTERVAL, _QR_POLL_TIMEOUT = 3, 300  # seconds (poll every 3s, give up after 5 minutes)


def qr_scan_for_bot_info(*, timeout_seconds: int = _QR_POLL_TIMEOUT) -> Optional[dict[str, str]]:
    """Fetch a WeCom QR code, render it, poll until scanned or timeout; ``{"bot_id", "secret"}`` or None.
    The ``ai/qc/*`` endpoints back the admin console, not the public API, and may change."""
    import urllib.request
    import urllib.parse

    def _get_json(url: str, timeout: int) -> dict[str, Any]:
        req = urllib.request.Request(url, headers={"User-Agent": "HermesAgent/1.0"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def _fail(log_msg: str, detail: Any, shown: Any) -> None:
        logger.error(log_msg, detail)
        print(f" failed: {shown}")

    print("  Connecting to WeCom...", end="", flush=True)
    try:
        raw = _get_json(f"{_QR_GENERATE_URL}?source=hermes", 15)
    except Exception as exc:
        return _fail("WeCom QR: failed to fetch QR code: %s", exc, exc)
    scode, auth_url = (str((raw.get("data") or {}).get(k) or "").strip() for k in ("scode", "auth_url"))
    if not scode or not auth_url:
        return _fail("WeCom QR: unexpected response format: %s", raw, "unexpected response format")
    print(" done.\n")
    page_url = f"{_QR_CODE_PAGE}{urllib.parse.quote(scode)}"
    try:
        import qrcode as _qrcode
        qr = _qrcode.QRCode()
        qr.add_data(auth_url)
        qr.make(fit=True)
        qr.print_ascii(invert=True)
        print(f"\n  Scan the QR code above, or open this URL directly:\n  {page_url}")
    except Exception:
        print(f"  Open this URL in WeCom on your phone:\n\n  {page_url}\n")
        print("  Tip: from the Hermes environment, run: "
              f"{install_hint('messaging')} "
              "to display a scannable QR code here next time")
    print("\n  Fetching configuration results...", end="", flush=True)
    deadline = time.monotonic() + timeout_seconds
    query_url = f"{_QR_QUERY_URL}?scode={urllib.parse.quote(scode)}"
    while time.monotonic() < deadline:
        try:
            result = _get_json(query_url, 10)
            print(".", end="", flush=True)  # progress dot on every poll
        except Exception as exc:
            logger.debug("WeCom QR poll error: %s", exc)
            result = {}
        result_data = result.get("data") or {}
        if str(result_data.get("status") or "").lower() != "success":
            time.sleep(_QR_POLL_INTERVAL)
            continue
        bot_info = result_data.get("bot_info") or {}
        bot_id, secret = str(bot_info.get("botid") or bot_info.get("bot_id") or "").strip(), str(bot_info.get("secret") or "").strip()
        if bot_id and secret:
            print()
            return {"bot_id": bot_id, "secret": secret}
        logger.warning("WeCom QR: scan reported success but bot_info missing or incomplete: %s", result_data)
        print("\n  QR scan reported success but no bot credentials were returned.\n  This usually means the bot was not actually created on the WeCom side.\n  Falling back to manual credential entry.")
        return None
    print(f"\n  QR scan timed out ({timeout_seconds // 60} minutes). Please try again.")
    return None


async def _send_via(adapter, chat_id, message, *, live: bool):
    try:
        result = await adapter.send(chat_id, message)
    except Exception as e:
        return send_error(f"WeCom{' live adapter' if live else ''} send failed: {describe_proxy_error(e, env_proxy_for_redaction(adapter._ws_url, trust_env=gateway_trust_env())) or e}")
    if result.success:
        return {"success": True, "platform": "wecom", "chat_id": chat_id, "message_id": result.message_id}
    return send_error(f"WeCom send failed: {result.error}")


def _markdown_segments(content: str) -> list:
    """Byte-accurate markdown segments for aibot reply/proactive frames."""
    return _split_markdown_bytes(str(content or ""), max_bytes=AIBOT_MARKDOWN_MAX_BYTES)


def _split_markdown_bytes(content: str, max_bytes: int) -> list[str]:
    """Split markdown into ≤max_bytes UTF-8 segments, preferring line breaks.

    Kept for the aibot stream/proactive frames path (adapter._markdown_segments,
    v2026.10.6-fork1 生产观察线 — errcode 6000 归因不混入新分段实现);
    send()/send_markdown() 已换轨上游 truncate_message+send_chunks (resync 2026-10-07).
    Moved here from the deleted callback_adapter (fork 2026-10-10: WECOM_CALLBACK_
    capability removed — no self-built-app fallback/channel in this deployment family).
    """
    if not content:
        return []
    if len(content.encode("utf-8")) <= max_bytes:
        return [content]
    segments: list[str] = []
    current = ""
    for line in content.splitlines(keepends=True):
        while len(line.encode("utf-8")) > max_bytes:  # pathological no-newline line
            if current:  # 硬切前先冲刷已累积行，保住内容顺序（audit 2026-09-29 module-1 H1 addendum）
                segments.append(current)
                current = ""
            cut = max_bytes
            while len(line[:cut].encode("utf-8")) > max_bytes:
                cut -= 1
            segments.append(line[:cut])
            line = line[cut:]
        if current and len((current + line).encode("utf-8")) > max_bytes:
            segments.append(current)
            current = ""
        current += line
    if current:
        segments.append(current)
    return segments


def _consume_cross_loop_result(future) -> None:
    """Absorb the outcome of a cross-loop send abandoned at timeout (shielded, still running on
    the gateway loop) so its result/exception is observed — the consume_detached_task_result
    pattern; without this the executor logs "exception was never retrieved"."""
    try:
        future.result()
    except Exception:
        pass


def _standalone_bot_id(pconfig) -> Optional[str]:
    """The bot this out-of-process sender speaks for.

    fork 2026-10-26 (release fix): the relay rendezvous file is MACHINE-scoped — a
    second gateway (another bot) can own it. The sender scopes the lookup to its own
    bot so it never posts through another bot's subscription. Unknown (None) means the
    sender cannot scope the lookup; the relay then answers for whichever bot it serves
    (the bot-identity lock still guards the fallback path).
    """
    extra = getattr(pconfig, "extra", None)
    bot_id = ""
    if isinstance(extra, dict):
        bot_id = str(extra.get("bot_id") or extra.get("botId") or "").strip()
    if bot_id:
        return bot_id
    try:
        return str(_get_scoped_secret("WECOM_BOT_ID", "") or "").strip() or None
    except Exception:
        return str(os.getenv("WECOM_BOT_ID") or "").strip() or None


async def _standalone_send(

    pconfig,
    chat_id,
    message,
    *,
    thread_id=None,
    media_files=None,
    force_document=False,
):
    """Out-of-process WeCom delivery via the adapter's WebSocket send pipeline.

    Implements the standalone_sender_fn contract so deliver=wecom cron jobs
    succeed when cron runs separately from the gateway. When a live in-process
    adapter is reachable (``_live_adapter``), it is reused directly — no
    competing WebSocket. Otherwise opens an ephemeral WeComAdapter, connects,
    sends, and disconnects. Replaces the legacy _send_wecom helper.

    .. note::
       WeCom's server only allows one active WebSocket session per
       ``bot_id``.  An ephemeral connection (the no-runner fallback) will
       **displace** any existing gateway session on the same bot.  The
       gateway detects the resulting ``errcode 846609`` and clears stale
       session state (see ``_force_reconnect_on_stale_subscription``), but
       operators should be aware that a cron job firing mid-conversation
       may cause a brief interruption.
    """
    # Reuse the gateway's live in-process adapter when available. Opening an
    # ephemeral WS here would displace the gateway's sole subscription
    # (errcode 846609); this mirrors _send_via_adapter's live-first path so a
    # direct in-process caller never opens a competing connection. Only true
    # out-of-process callers (no runner) fall through to the ephemeral connect.
    # _live_adapter resolves the ACTIVE profile's adapter under multiplex — a
    # bare ``runner.adapters`` hit would leave with the default profile's
    # identity — and returns (runner, None) on lookup failure, falling through
    # to the agent-fallback/ephemeral paths below.
    try:
        # Upstream v0.23.2 moved the outbound send layer from tools/send_message_senders.py to
        # gateway/outbound/senders.py (the old module was deleted upstream) — follow the move.
        from gateway.outbound.senders import _live_adapter
        _runner, _live = _live_adapter(Platform.WECOM, chat_id, thread_id)
    except PermissionError as e:  # SharedBotTargetRefused: not a routed target for this profile
        # Upstream v0.23.2 refuses the send outright: falling through to the ephemeral connect
        # would displace the primary bot's sole WeCom WebSocket (errcode 846609).
        return send_error(str(e))
    except Exception:
        _runner = None
    if _runner is not None and _live is not None:
        # fork: awaiting the live adapter off the gateway loop parks the per-chat queue's future
        # on THIS loop while the gateway worker completes it cross-thread via plain call_soon —
        # the wakeup never reaches our selector, so a failure known in ~100ms only surfaces at the
        # caller's 60s wait_for (observed in prod: the "delivery error" logged exactly +60s).
        # Detect the foreign loop up front and go straight to the threadsafe dispatch.
        _gateway_loop = getattr(_runner, "_gateway_loop", None)
        _off_loop = _gateway_loop is not None and _gateway_loop.is_running() and asyncio.get_running_loop() is not _gateway_loop
        _live_error: Optional[str] = None
        _need_cross_loop = _off_loop
        if not _off_loop:
            try:
                _result = await _live.send(chat_id, message)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                _live_error = f"WeCom send failed: {e}"
            else:
                if getattr(_result, "success", False):
                    return {
                        "success": True,
                        "platform": "wecom",
                        "chat_id": chat_id,
                        "message_id": getattr(_result, "message_id", None),
                    }
                _live_error = f"WeCom send failed: {getattr(_result, 'error', None)}"
            # Genuine send errors (expired req_id, group policy, etc.) return
            # immediately — an ephemeral path won't help.
            if _live_error and "different loop" not in _live_error.lower():
                return {"error": _live_error}
            # Cross-loop: the live adapter failed because we're on a different
            # event loop (cron's asyncio.run fallback creates a new loop, but
            # the adapter's websocket futures are bound to the gateway loop).
            # Schedule the send back onto the gateway loop via
            # safe_schedule_threadsafe instead of opening an ephemeral WS —
            # an ephemeral connection would displace the gateway's sole
            # subscription (errcode 846609), disrupting all live traffic.
            _need_cross_loop = True
        if _need_cross_loop:
            if _gateway_loop is not None and _gateway_loop.is_running():
                try:
                    from agent.async_utils import safe_schedule_threadsafe
                    _future = safe_schedule_threadsafe(
                        _live.send(chat_id, message),
                        _gateway_loop,
                    )
                except Exception as _sched_err:
                    logger.debug(
                        "[%s] standalone_send: cross-loop schedule failed (%s)",
                        "wecom", _sched_err,
                    )
                    return {"error": _live_error}
                if _future is not None:
                    try:
                        # wrap_future bridges the concurrent future with call_soon_threadsafe (a
                        # correct cross-thread wakeup); shield keeps the gateway-loop send
                        # un-cancelled on timeout (#115469; mirrors _dispatch_on_gateway_loop).
                        _cross_result = await asyncio.wait_for(
                            asyncio.shield(asyncio.wrap_future(_future)), timeout=30)
                    except TimeoutError:
                        _future.add_done_callback(_consume_cross_loop_result)
                        return {"error": "WeCom cross-loop send failed: timeout"}
                    except Exception as _cross_err:
                        logger.debug(
                            "[%s] standalone_send: cross-loop send failed (%s)",
                            "wecom", _cross_err,
                        )
                        return {"error": f"WeCom cross-loop send failed: {_cross_err}"}
                    if getattr(_cross_result, "success", False):
                        return {
                            "success": True,
                            "platform": "wecom",
                            "chat_id": chat_id,
                            "message_id": getattr(_cross_result, "message_id", None),
                        }
                    return {
                        "error": f"WeCom send failed: {getattr(_cross_result, 'error', None)}",
                    }
            # No reachable gateway loop: do NOT open an ephemeral WS here —
            # it would displace the live subscription (846609). Return the
            # original error; the caller may retry.
            return {"error": _live_error or "WeCom send failed: no reachable gateway loop"}

    # fork 2026-10-26: out-of-process, the relay is the sanctioned route — the gateway's
    # single live WS delivers (and its parked-group queue owns dead-window recovery).
    # A relay ANSWER is final (success or error): the gateway owned the attempt, and
    # retrying through our own connection is exactly what displaces the gateway. Only
    # "no relay" (unreachable/unconfigured) falls through to the ephemeral connect
    # below, which the bot-identity lock refuses while the gateway holds the bot.
    try:
        from plugins.platforms.wecom.relay_client import try_relay_send

        relayed = try_relay_send(chat_id, message, bot_id=_standalone_bot_id(pconfig))
    except Exception as exc:
        logger.debug("[wecom] relay attempt failed (%s)", exc)
        relayed = None
    if relayed is not None:
        return relayed

    if not check_wecom_requirements():
        return send_error("WeCom requirements not met. Need aiohttp + WECOM_BOT_ID/SECRET.")
    try:
        adapter = WeComAdapter(pconfig)
        if not await adapter.connect():
            return send_error(f"WeCom: failed to connect - {getattr(adapter, 'fatal_error_message', None) or 'unknown error'}")
        try:
            return await _send_via(adapter, chat_id, message, live=False)
        finally:
            await adapter.disconnect()
    except Exception as e:
        return send_error(f"WeCom send failed: {describe_proxy_error(e, env_proxy_for_redaction(getattr(adapter, '_ws_url', DEFAULT_WS_URL), trust_env=gateway_trust_env())) or e}")


_MANUAL_SETUP_STEPS = (
    "1. Go to WeCom Application → Workspace → Smart Robot -> Create smart robots",
    "2. Select API Mode",
    "3. Copy the Bot ID and Secret from the bot's credentials info",
    "4. The bot connects via WebSocket — no public endpoint needed",
)
# (menu label, env saves, (print level, message)...) per unauthorized-user choice; index 3 = skip
_ACCESS_CHOICES = (
    ("Enable open access (anyone can message the bot)", (("WECOM_DM_POLICY", "open"), ("GATEWAY_ALLOW_ALL_USERS", "true")),
     (("warning", "Open access enabled — anyone can use your bot!"),)),
    ("Use DM pairing (unknown users request access, you approve with 'hermes pairing approve')", (("WECOM_DM_POLICY", "pairing"),),
     (("success", "DM pairing mode — users will receive a code to request access."), ("info", "Approve with: hermes pairing approve <platform> <code>"))),
    ("Disable direct messages", (("WECOM_DM_POLICY", "disabled"),), (("warning", "Direct messages disabled."),)),
    ("Skip for now (bot will deny all users until configured)", (), (("info", "Skipped — configure later with 'hermes gateway setup'"),)),
)


def interactive_setup() -> None:
    from hermes_cli.config import remove_env_value, save_env_value
    from hermes_cli.setup import prompt_choice
    from hermes_cli.cli_output import prompt, print_header, print_info, print_success, print_warning
    from hermes_cli.setup_platforms import declines_reconfigure
    print_header("WeCom (Enterprise WeChat)")
    if declines_reconfigure("WeCom", "Reconfigure WeCom?", "WECOM_BOT_ID"):
        return
    method_idx = prompt_choice("How would you like to set up WeCom?", ["Scan QR code to obtain Bot ID and Secret automatically (recommended)", "Enter existing Bot ID and Secret manually"], 0)
    bot_id = secret = None
    if method_idx == 0:
        try:
            credentials = qr_scan_for_bot_info() or {}
        except KeyboardInterrupt:
            print_warning("WeCom setup cancelled.")
            return
        except Exception as exc:
            print_warning(f"QR scan failed: {exc}")
            credentials = {}
        if credentials:
            bot_id, secret = credentials.get("bot_id", ""), credentials.get("secret", "")
            print_success("✔ QR scan successful! Bot ID and Secret obtained.")
        if not bot_id or not secret:
            print_info("QR scan did not complete. Continuing with manual input.")
            bot_id = secret = None
    if not bot_id or not secret:
        for line in _MANUAL_SETUP_STEPS:
            print_info(line)
        creds = []
        for label, password in (("Bot ID", False), ("Secret", True)):
            creds.append(prompt(label, password=password))
            if not creds[-1]:
                print_warning(f"Skipped — WeCom won't work without a {label}.")
                return
        bot_id, secret = creds
    save_env_value("WECOM_BOT_ID", bot_id)
    save_env_value("WECOM_SECRET", secret)
    print_info("The gateway DENIES all users by default for security.")
    print_info("Enter user IDs to create an allowlist, or leave empty.")
    allowed = prompt("Allowed user IDs (comma-separated, or empty)", password=False)
    if allowed:
        save_env_value("WECOM_ALLOWED_USERS", allowed.replace(" ", ""))
        print_success("Saved — only these users can interact with the bot.")
    else:
        access_idx = prompt_choice("How should unauthorized users be handled?", [label for label, _, _ in _ACCESS_CHOICES], 1)
        _, saves, messages = _ACCESS_CHOICES[access_idx if access_idx in (0, 1, 2) else 3]
        for key, value in saves:
            save_env_value(key, value)
        for level, message in messages:
            {"warning": print_warning, "success": print_success, "info": print_info}[level](message)
    if home := prompt("Home chat ID (optional, for cron/notifications)", password=False).strip():
        save_env_value("WECOM_HOME_CHANNEL", home)
        print_success(f"Home channel set to {home}")
    elif remove_env_value("WECOM_HOME_CHANNEL"):
        print_info("Home channel cleared.")
    print_success("💬 WeCom configured!")


def _is_connected(config) -> bool:
    return bool((getattr(config, "extra", {}) or {}).get("bot_id"))


# System-prompt platform hint (PlatformEntry.platform_hint); cached-prompt bytes, keep stable.
_WECOM_PLATFORM_HINT = (
    "You are on WeCom (\u4f01\u4e1a\u5fae\u4fe1). Markdown is supported. "
    "You can send files natively: write MEDIA:/absolute/path/to/file in your response. "
    "Images (.jpg, .png, .webp) send as photos (\u226410 MB), other files as documents (\u226420 MB), videos "
    "(.mp4) play inline. Voice messages must be AMR \u2014 other audio formats send as file attachments. Image "
    "URLs via ![alt](url) are downloaded and sent as photos. Never claim you lack file-sending."
)


def register(ctx) -> None:
    """Plugin entry point — registers the WeCom Smart-Robot platform.

    (fork 2026-10-10: the wecom_callback self-built-app platform and the Bot→Agent
    WECOM_CALLBACK_* fallback were removed — this deployment family has no fallback
    interface; dead surface only produced misleading setup prompts and warnings.)"""
    # wecom-cli business tools (docs/sheets/calendar/todo/mail/contact/…).
    # Registered first so they exist even when the WS platform never
    # materialises; discovery also pre-registers them via provides_tools.
    try:
        from plugins.platforms.wecom.tools import register_tools
        register_tools(ctx)
    except Exception:
        logger.warning("[wecom] failed to register wecom-cli business tools", exc_info=True)

    common = dict(install_hint="Run `hermes setup` to install WeCom support.", emoji="💼", allow_update_command=True)
    from . import gateway_env  # env -> GatewayConfig bridge (gateway.config_env)
    ctx.register_platform(
        target_ref_syntax_fn=parse_nonempty,
        # fork: media_via_adapter=True — upstream dropped wecom from _CHUNKED_ROUTES when it
        # extracted the plugin, so without this flag WeCom MEDIA attachments degrade to
        # "MEDIA attachments were omitted" on the standalone send path.
        standalone_send=StandaloneSendPolicy(text_direct=True, media_via_adapter=True),
        name="wecom", label="WeCom (Enterprise WeChat)", adapter_factory=WeComAdapter, check_fn=check_wecom_requirements,
        dashboard_label="WeCom (group bot)",
        dashboard_description="Send-only WeCom group bot via webhook.",
        docs_url="https://developer.work.weixin.qq.com/document/path/91770",
        dashboard_env_vars=("WECOM_BOT_ID", "WECOM_SECRET"),
        dashboard_required_env=("WECOM_BOT_ID",),
        is_connected=_is_connected, validate_config=_is_connected, required_env=["WECOM_BOT_ID", "WECOM_SECRET"],
        setup_fn=interactive_setup,
        cron_deliver_env_var="WECOM_HOME_CHANNEL", standalone_sender_fn=_standalone_send, max_message_length=4000, **common,
        platform_hint=_WECOM_PLATFORM_HINT,
        display_tier="low",
        # Non-editable, but its native "stream" msgtype gives a typing animation + cumulative updates.
        display_overrides={"streaming": True},
        env_overrides=gateway_env.ENV_OVERRIDES,
        env_enable_credentials=gateway_env.ENV_ENABLE_CREDENTIALS, **gateway_env.AUTHZ,
    )
