"""High-level shared WeChat OneBot v11 client for MaiBot, AstrBot, and Hermes plugins."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
import inspect
import logging
import time
from typing import Any, Literal, TypeVar

import httpx

from .constants import (
    ACTION_CAN_SEND_IMAGE,
    ACTION_CAN_SEND_RECORD,
    ACTION_DELETE_MSG,
    ACTION_GET_FILE,
    ACTION_GET_FRIEND_LIST,
    ACTION_GET_GROUP_FILE_URL,
    ACTION_GET_GROUP_INFO,
    ACTION_GET_GROUP_LIST,
    ACTION_GET_GROUP_MEMBER_INFO,
    ACTION_GET_GROUP_MEMBER_LIST,
    ACTION_GET_IMAGE,
    ACTION_GET_LOGIN_INFO,
    ACTION_GET_MSG,
    ACTION_GET_PRIVATE_FILE_URL,
    ACTION_GET_RECORD,
    ACTION_GET_STATUS,
    ACTION_GET_STRANGER_INFO,
    ACTION_GET_VERSION_INFO,
    ACTION_SEND_GROUP_MSG,
    ACTION_SEND_MSG,
    ACTION_SEND_PRIVATE_MSG,
    ACTION_SET_FRIEND_ADD_REQUEST,
    ACTION_SET_GROUP_CARD,
    ACTION_SET_GROUP_KICK,
    ACTION_SET_GROUP_LEAVE,
    ACTION_SET_GROUP_NAME,
    DEFAULT_EXTENSION_ACTIONS,
    EXPECTED_PLATFORM,
    RETCODE_SEND_PENDING,
    RETCODE_TRANSIENT_UNAVAILABLE,
    SEND_STATE_INFLIGHT,
    SEND_STATE_NEEDS_REVIEW,
    SEND_TERMINAL_CONFIRMED_STATES,
    SEND_TERMINAL_FAILED_STATES,
    ExtensionActionNames,
)
from .errors import (
    ActionTimeoutError,
    PlatformMismatchError,
    SendFailedAfterPollError,
    TransientGatewayError,
    UnsupportedActionError,
    action_error_from_response,
)
from .idempotency import (
    derive_idempotency_key,
    new_fallback_idempotency_key,
)
from .media import (
    DownloadedMedia,
    MediaDownloadOptions,
    MediaSource,
    download_media,
)
from .models import (
    ActionResponse,
    Capabilities,
    FriendInfo,
    GroupInfo,
    GroupMemberInfo,
    HeartbeatMetaEvent,
    LifecycleMetaEvent,
    LoginInfo,
    MediaCapabilities,
    MediaResult,
    MessageEvent,
    MessageInfo,
    MetaEvent,
    NoticeEvent,
    OneBotEvent,
    OneBotStatus,
    RecordResult,
    RequestEvent,
    ResolvedId,
    SendOutcome,
    SendStatusResult,
    VersionInfo,
    parse_event,
)
from .segments import (
    FileSegment,
    ImageSegment,
    OutgoingMessageInput,
    RecordSegment,
    serialize_message,
)
from .transport import (
    ConnectionSlot,
    ForwardWsConfig,
    OneBotTransport,
    ReverseWsConfig,
)

logger = logging.getLogger("wechat_onebot_client")

E = TypeVar("E", bound=OneBotEvent)
EventHandler = Callable[[Any], Awaitable[None] | None]


@dataclass(frozen=True, slots=True)
class SendRetryPolicy:
    """Retry and 1504 inflight polling parameters for send_* methods."""

    max_transient_retries: int = 2
    transient_initial_delay: float = 0.2
    transient_max_delay: float = 2.0
    transient_multiplier: float = 2.0
    inflight_poll_interval: float = 0.25
    inflight_poll_max_interval: float = 2.0
    inflight_poll_timeout: float = 60.0
    inflight_max_polls: int | None = None


def _opt_positive_int(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return None


class WechatOneBotClient:
    """Shared async client speaking OneBot v11 over forward or reverse WebSocket to SolWind."""

    def __init__(
        self,
        transport_config: ForwardWsConfig | ReverseWsConfig,
        *,
        namespace: str = "wechat",
        action_timeout: float = 10.0,
        verify_platform_on_connect: bool = True,
        auto_discover_capabilities: bool = True,
        heartbeat_timeout_multiplier: float | None = 3.0,
        send_retry_policy: SendRetryPolicy | None = None,
        extension_actions: ExtensionActionNames = DEFAULT_EXTENSION_ACTIONS,
        media_options: MediaDownloadOptions | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._namespace = namespace
        self._action_timeout = action_timeout
        self._verify_platform_on_connect = verify_platform_on_connect
        self._auto_discover_capabilities = auto_discover_capabilities
        self._send_retry_policy = send_retry_policy or SendRetryPolicy()
        self._extension_actions = extension_actions
        self._media_options = media_options or MediaDownloadOptions()

        self._owns_http_client = http_client is None
        self._http_client = http_client or httpx.AsyncClient(
            follow_redirects=False,
            trust_env=self._media_options.trust_env,
        )

        self._transport = OneBotTransport(
            transport_config,
            on_handshake=self._handle_slot_handshake
            if (verify_platform_on_connect or auto_discover_capabilities)
            else None,
            on_raw_event=self._handle_raw_event,
            heartbeat_timeout_multiplier=heartbeat_timeout_multiplier,
        )

        self._version_info: VersionInfo | None = None
        self._capabilities: Capabilities | None = None
        self._self_id: int | None = None
        self._online: bool | None = None
        self._good: bool | None = None
        self._last_status: OneBotStatus | None = None
        self._last_lifecycle: str | None = None
        self._heartbeat_interval_ms: int | None = None
        self._last_heartbeat_at: float | None = None

        # Session-scoped native <-> numeric ID cache (cleared on reconnect)
        self._native_to_num: dict[tuple[str, str], int] = {}
        self._num_to_native: dict[tuple[str, int], str] = {}

        # Event handlers and broadcast subscriber queues
        self._event_handlers: list[EventHandler] = []
        self._message_handlers: list[Callable[[MessageEvent], Awaitable[None] | None]] = []
        self._notice_handlers: list[Callable[[NoticeEvent], Awaitable[None] | None]] = []
        self._request_handlers: list[Callable[[RequestEvent], Awaitable[None] | None]] = []
        self._meta_handlers: list[Callable[[MetaEvent], Awaitable[None] | None]] = []
        self._subscribers: set[asyncio.Queue[OneBotEvent]] = set()

    @classmethod
    def forward(
        cls,
        url: str,
        *,
        access_token: str = "",
        reconnect_initial_delay: float = 0.5,
        reconnect_max_delay: float = 30.0,
        reconnect_multiplier: float = 2.0,
        reconnect_jitter: float = 0.0,
        open_timeout: float = 10.0,
        ping_interval: float | None = 20.0,
        ping_timeout: float | None = 20.0,
        namespace: str = "wechat",
        action_timeout: float = 10.0,
        verify_platform_on_connect: bool = True,
        auto_discover_capabilities: bool = True,
        heartbeat_timeout_multiplier: float | None = 3.0,
        send_retry_policy: SendRetryPolicy | None = None,
        extension_actions: ExtensionActionNames = DEFAULT_EXTENSION_ACTIONS,
        media_options: MediaDownloadOptions | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> WechatOneBotClient:
        """Create a forward WebSocket client connecting to a SolWind `wsServer` endpoint."""
        cfg = ForwardWsConfig(
            url=url,
            access_token=access_token,
            reconnect_initial_delay=reconnect_initial_delay,
            reconnect_max_delay=reconnect_max_delay,
            reconnect_multiplier=reconnect_multiplier,
            reconnect_jitter=reconnect_jitter,
            open_timeout=open_timeout,
            ping_interval=ping_interval,
            ping_timeout=ping_timeout,
        )
        return cls(
            cfg,
            namespace=namespace,
            action_timeout=action_timeout,
            verify_platform_on_connect=verify_platform_on_connect,
            auto_discover_capabilities=auto_discover_capabilities,
            heartbeat_timeout_multiplier=heartbeat_timeout_multiplier,
            send_retry_policy=send_retry_policy,
            extension_actions=extension_actions,
            media_options=media_options,
            http_client=http_client,
        )

    @classmethod
    def reverse(
        cls,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        path: str = "/",
        access_token: str = "",
        allow_query_token: bool = True,
        open_timeout: float = 10.0,
        ping_interval: float | None = 20.0,
        ping_timeout: float | None = 20.0,
        namespace: str = "wechat",
        action_timeout: float = 10.0,
        verify_platform_on_connect: bool = True,
        auto_discover_capabilities: bool = True,
        heartbeat_timeout_multiplier: float | None = 3.0,
        send_retry_policy: SendRetryPolicy | None = None,
        extension_actions: ExtensionActionNames = DEFAULT_EXTENSION_ACTIONS,
        media_options: MediaDownloadOptions | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> WechatOneBotClient:
        """Create a reverse WebSocket server accepting a SolWind `wsClient` endpoint."""
        cfg = ReverseWsConfig(
            host=host,
            port=port,
            path=path,
            access_token=access_token,
            allow_query_token=allow_query_token,
            open_timeout=open_timeout,
            ping_interval=ping_interval,
            ping_timeout=ping_timeout,
        )
        return cls(
            cfg,
            namespace=namespace,
            action_timeout=action_timeout,
            verify_platform_on_connect=verify_platform_on_connect,
            auto_discover_capabilities=auto_discover_capabilities,
            heartbeat_timeout_multiplier=heartbeat_timeout_multiplier,
            send_retry_policy=send_retry_policy,
            extension_actions=extension_actions,
            media_options=media_options,
            http_client=http_client,
        )

    # Connection state & metadata properties
    @property
    def mode(self) -> Literal["forward", "reverse"]:
        return self._transport.mode

    @property
    def is_ready(self) -> bool:
        return self._transport.is_ready

    @property
    def reconnect_count(self) -> int:
        return self._transport.reconnect_count

    @property
    def bound_address(self) -> tuple[str, int] | None:
        return self._transport.bound_address

    @property
    def bound_port(self) -> int | None:
        return self._transport.bound_port

    @property
    def bound_url(self) -> str | None:
        return self._transport.bound_url

    @property
    def version_info(self) -> VersionInfo | None:
        return self._version_info

    @property
    def app_name(self) -> str | None:
        return self._version_info.app_name if self._version_info is not None else None

    @property
    def app_version(self) -> str | None:
        return self._version_info.app_version if self._version_info is not None else None

    @property
    def platform(self) -> str | None:
        return self._version_info.platform if self._version_info is not None else None

    @property
    def capabilities(self) -> Capabilities | None:
        return self._capabilities

    @property
    def self_id(self) -> int | None:
        return self._self_id

    @property
    def online(self) -> bool | None:
        return self._online

    @property
    def good(self) -> bool | None:
        return self._good

    @property
    def last_status(self) -> OneBotStatus | None:
        return self._last_status

    @property
    def last_lifecycle(self) -> str | None:
        return self._last_lifecycle

    @property
    def heartbeat_interval_ms(self) -> int | None:
        return self._heartbeat_interval_ms

    @property
    def last_heartbeat_at(self) -> float | None:
        return self._last_heartbeat_at

    @property
    def extension_actions(self) -> ExtensionActionNames:
        return self._extension_actions

    # Lifecycle management
    async def start(
        self,
        *,
        wait_ready: bool | None = None,
        ready_timeout: float = 10.0,
    ) -> None:
        """Start the transport.

        Defaults to waiting until ready in forward mode, and returning once listening
        in reverse mode (where SolWind connects asynchronously afterwards).
        """
        await self._transport.start()
        should_wait = (self.mode == "forward") if wait_ready is None else wait_ready
        if should_wait:
            await self.wait_until_ready(timeout=ready_timeout)

    async def wait_until_ready(self, timeout: float | None = 10.0) -> None:
        await self._transport.wait_until_ready(timeout=timeout)

    async def close(self) -> None:
        await self._transport.close()
        if self._owns_http_client:
            await self._http_client.aclose()

    async def __aenter__(self) -> WechatOneBotClient:
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    # Event registration & subscription
    def on_event(self, handler: Callable[[OneBotEvent], Awaitable[None] | None]) -> EventHandler:
        self._event_handlers.append(handler)
        return handler

    def on_message(
        self, handler: Callable[[MessageEvent], Awaitable[None] | None]
    ) -> Callable[[MessageEvent], Awaitable[None] | None]:
        self._message_handlers.append(handler)
        return handler

    def on_notice(
        self, handler: Callable[[NoticeEvent], Awaitable[None] | None]
    ) -> Callable[[NoticeEvent], Awaitable[None] | None]:
        self._notice_handlers.append(handler)
        return handler

    def on_request(
        self, handler: Callable[[RequestEvent], Awaitable[None] | None]
    ) -> Callable[[RequestEvent], Awaitable[None] | None]:
        self._request_handlers.append(handler)
        return handler

    def on_meta_event(
        self, handler: Callable[[MetaEvent], Awaitable[None] | None]
    ) -> Callable[[MetaEvent], Awaitable[None] | None]:
        self._meta_handlers.append(handler)
        return handler

    @asynccontextmanager
    async def subscribe(self, *, maxsize: int = 256) -> AsyncIterator[asyncio.Queue[OneBotEvent]]:
        """Subscribe to a bounded async queue of parsed OneBot events."""
        queue: asyncio.Queue[OneBotEvent] = asyncio.Queue(maxsize=maxsize)
        self._subscribers.add(queue)
        try:
            yield queue
        finally:
            self._subscribers.discard(queue)

    # Internal handshake & event processing
    async def _handle_slot_handshake(self, slot: ConnectionSlot) -> None:
        self._native_to_num.clear()
        self._num_to_native.clear()
        if slot.self_id_header is not None:
            self._self_id = slot.self_id_header

        if self._verify_platform_on_connect:
            await self._verify_platform_on_slot(slot)

        if self._auto_discover_capabilities:
            resp = await self._transport.send_action(
                self._extension_actions.get_capabilities,
                {},
                timeout=self._action_timeout,
                _handshake_slot=slot,
            )
            if resp.ok and isinstance(resp.data, Mapping):
                self._capabilities = Capabilities.from_mapping(resp.data)

    async def _verify_platform_on_slot(self, slot: ConnectionSlot | None = None) -> VersionInfo:
        resp = await self._transport.send_action(
            ACTION_GET_VERSION_INFO,
            {},
            timeout=self._action_timeout,
            _handshake_slot=slot,
        )
        if not resp.ok or not isinstance(resp.data, Mapping):
            raise action_error_from_response(
                ACTION_GET_VERSION_INFO,
                retcode=resp.retcode,
                message=resp.message,
                wording=resp.wording,
                data=resp.data,
            )
        info = VersionInfo.from_mapping(resp.data)
        if info.platform != EXPECTED_PLATFORM:
            raise PlatformMismatchError(
                info.platform or None,
                app_name=info.app_name or None,
            )
        self._version_info = info
        return info

    def _record_mapping(self, kind: str, native_id: str | None, numeric_id: int | None) -> None:
        if not native_id or numeric_id is None or numeric_id <= 0:
            return
        self._native_to_num[(kind, native_id)] = numeric_id
        self._num_to_native[(kind, numeric_id)] = native_id

    def _harvest_event_mappings(self, event: OneBotEvent) -> None:
        if event.self_id > 0:
            self._self_id = event.self_id

        if isinstance(event, MessageEvent):
            self._record_mapping("user", event.native_user_id, event.user_id)
            self._record_mapping("group", event.native_group_id, event.group_id)
            self._record_mapping("message", event.native_message_id, event.message_id)
        elif isinstance(event, NoticeEvent):
            self._record_mapping("user", event.native_user_id, event.user_id)
            self._record_mapping("group", event.native_group_id, event.group_id)
            msg_id = getattr(event, "message_id", None)
            self._record_mapping("message", event.native_message_id, _opt_positive_int(msg_id))
        elif isinstance(event, RequestEvent):
            user_id = getattr(event, "user_id", None)
            self._record_mapping("user", event.native_user_id, _opt_positive_int(user_id))

    async def _invoke_handler(self, handler: Callable[[Any], Any], event: Any) -> None:
        try:
            res = handler(event)
            if inspect.isawaitable(res):
                await res
        except Exception:
            logger.exception("Unhandled exception in OneBot event handler")

    async def _handle_raw_event(self, raw: dict[str, Any], slot: ConnectionSlot) -> None:
        event = parse_event(raw)
        self._harvest_event_mappings(event)

        if isinstance(event, LifecycleMetaEvent):
            self._last_lifecycle = event.sub_type
            if event.sub_type == "enable":
                self._online = True
            elif event.sub_type == "disable":
                self._online = False
        elif isinstance(event, HeartbeatMetaEvent):
            self._last_status = event.status
            self._online = event.status.online
            self._good = event.status.good
            self._heartbeat_interval_ms = event.interval
            self._last_heartbeat_at = time.monotonic()
            if event.interval > 0:
                self._transport.configure_heartbeat_watchdog(slot, event.interval)

        for q in list(self._subscribers):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                pass

        for h in list(self._event_handlers):
            await self._invoke_handler(h, event)

        if isinstance(event, MessageEvent):
            for mh in list(self._message_handlers):
                await self._invoke_handler(mh, event)
        elif isinstance(event, NoticeEvent):
            for nh in list(self._notice_handlers):
                await self._invoke_handler(nh, event)
        elif isinstance(event, RequestEvent):
            for rh in list(self._request_handlers):
                await self._invoke_handler(rh, event)
        elif isinstance(event, MetaEvent):
            for mth in list(self._meta_handlers):
                await self._invoke_handler(mth, event)

    # Low-level action invocation
    async def call_action_raw(
        self,
        action: str,
        params: Mapping[str, Any] | None = None,
        *,
        echo: Any = None,
        timeout: float | None = None,
        idempotency_key: str | None = None,
    ) -> ActionResponse[Any]:
        """Send an echo-matched action request and return the raw ActionResponse."""
        effective_timeout = self._action_timeout if timeout is None else timeout
        return await self._transport.send_action(
            action,
            params,
            echo=echo,
            timeout=effective_timeout,
            idempotency_key=idempotency_key,
        )

    async def call_action(
        self,
        action: str,
        params: Mapping[str, Any] | None = None,
        *,
        echo: Any = None,
        timeout: float | None = None,
        idempotency_key: str | None = None,
    ) -> Any:
        """Send an echo-matched action request and raise OneBotActionError on non-OK status."""
        resp = await self.call_action_raw(
            action,
            params,
            echo=echo,
            timeout=timeout,
            idempotency_key=idempotency_key,
        )
        if not resp.ok:
            raise action_error_from_response(
                action,
                retcode=resp.retcode,
                message=resp.message,
                wording=resp.wording,
                data=resp.data,
                idempotency_key=idempotency_key,
            )
        return resp.data

    # Platform check, status, and capability discovery
    async def get_version_info(self, *, verify_wechat: bool = True) -> VersionInfo:
        """Fetch get_version_info; when verify_wechat=True, enforce platform == 'wechat'."""
        data = await self.call_action(ACTION_GET_VERSION_INFO, {})
        info = VersionInfo.from_mapping(data if isinstance(data, Mapping) else {})
        if verify_wechat and info.platform != EXPECTED_PLATFORM:
            raise PlatformMismatchError(
                info.platform or None,
                app_name=info.app_name or None,
            )
        self._version_info = info
        return info

    async def verify_platform(self) -> VersionInfo:
        """Verify that the connected peer reports platform == 'wechat' and update app_name."""
        return await self.get_version_info(verify_wechat=True)

    async def get_status(self) -> OneBotStatus:
        data = await self.call_action(ACTION_GET_STATUS, {})
        status = OneBotStatus.from_mapping(data)
        self._last_status = status
        self._online = status.online
        self._good = status.good
        return status

    async def get_login_info(self) -> LoginInfo:
        data = await self.call_action(ACTION_GET_LOGIN_INFO, {})
        info = LoginInfo.from_mapping(data if isinstance(data, Mapping) else {})
        if info.user_id > 0:
            self._self_id = info.user_id
        self._record_mapping("user", info.native_user_id, info.user_id)
        return info

    async def get_capabilities(self) -> Capabilities:
        """Call SolWind's capability discovery extension action (`wechat_get_capabilities`)."""
        data = await self.call_action(self._extension_actions.get_capabilities, {})
        caps = Capabilities.from_mapping(data if isinstance(data, Mapping) else {})
        self._capabilities = caps
        return caps

    async def discover_capabilities(
        self,
        *,
        refresh: bool = False,
        fallback_on_unsupported: bool = False,
    ) -> Capabilities:
        """Return cached or freshly queried gateway capabilities.

        If `fallback_on_unsupported=True` and the peer returns 1404 (e.g. a P1-only build
        before capability action wiring), probes `can_send_image` / `can_send_record` and
        synthesizes a conservative baseline.
        """
        if self._capabilities is not None and not refresh:
            return self._capabilities
        try:
            return await self.get_capabilities()
        except UnsupportedActionError:
            if not fallback_on_unsupported:
                raise
            can_img = await self.can_send_image()
            can_rec = await self.can_send_record()
            segments = ["text", "at"]
            if can_img:
                segments.append("image")
            if can_rec:
                segments.append("record")
            baseline = Capabilities(
                platform=EXPECTED_PLATFORM,
                actions=(
                    ACTION_GET_VERSION_INFO,
                    ACTION_GET_STATUS,
                    ACTION_GET_LOGIN_INFO,
                    ACTION_SEND_PRIVATE_MSG,
                    ACTION_SEND_GROUP_MSG,
                    ACTION_SEND_MSG,
                    ACTION_GET_MSG,
                    ACTION_GET_FRIEND_LIST,
                    ACTION_GET_GROUP_LIST,
                ),
                segments=tuple(segments),
                media=MediaCapabilities(image=can_img, record=can_rec),
            )
            self._capabilities = baseline
            return baseline

    # Identity resolution (native wxid / @chatroom <-> mapped numeric OneBot ID)
    async def resolve_id(
        self,
        *,
        kind: Literal["user", "group", "message"],
        wechat_id: str | None = None,
        numeric_id: int | None = None,
    ) -> ResolvedId:
        """Bidirectionally resolve native WeChat IDs and mapped OneBot numeric IDs."""
        if (wechat_id is None) == (numeric_id is None):
            raise ValueError("Specify exactly one of wechat_id or numeric_id")
        params: dict[str, Any] = {"kind": kind}
        if wechat_id is not None:
            params["wechat_id"] = wechat_id
        else:
            params["id"] = numeric_id
        data = await self.call_action(self._extension_actions.resolve_id, params)
        resolved = ResolvedId.from_mapping(data if isinstance(data, Mapping) else {})
        self._record_mapping(resolved.kind or kind, resolved.wechat_id, resolved.id)
        return resolved

    async def resolve_to_numeric_id(
        self,
        kind: Literal["user", "group", "message"],
        wechat_id: str,
        *,
        use_cache: bool = True,
    ) -> int:
        """Resolve a long-lived native ID (wxid / @chatroom / msg id) to a numeric action ID."""
        if use_cache:
            cached = self._native_to_num.get((kind, wechat_id))
            if cached is not None:
                return cached
        resolved = await self.resolve_id(kind=kind, wechat_id=wechat_id)
        return resolved.id

    async def resolve_to_native_id(
        self,
        kind: Literal["user", "group", "message"],
        numeric_id: int,
        *,
        use_cache: bool = True,
    ) -> str:
        """Resolve a mapped numeric OneBot ID back to its native WeChat string ID."""
        if use_cache:
            cached = self._num_to_native.get((kind, numeric_id))
            if cached is not None:
                return cached
        resolved = await self.resolve_id(kind=kind, numeric_id=numeric_id)
        return resolved.wechat_id

    # Sending & 1504 status reconciliation (README 2026-11-30 sign-off §4)
    def derive_send_key(
        self,
        request_id: str,
        *,
        target: str | int | None = None,
        message: OutgoingMessageInput | None = None,
        step: int | str | None = None,
    ) -> str:
        """Derive a stable idempotency key under this client's namespace."""
        return derive_idempotency_key(
            request_id=request_id,
            namespace=self._namespace,
            target=target,
            message=message,
            step=step,
        )

    async def get_send_status(
        self,
        idempotency_key: str,
        *,
        timeout: float | None = None,
    ) -> SendStatusResult:
        """Query read-only send status via SolWind's `wechat_get_send_status` action."""
        key = idempotency_key
        data = await self.call_action(
            self._extension_actions.get_send_status,
            {"idempotency_key": key},
            timeout=timeout,
            idempotency_key=key,
        )
        return SendStatusResult.from_mapping(data if isinstance(data, Mapping) else {})

    async def _poll_inflight_send(
        self,
        *,
        action: str,
        idempotency_key: str,
        partial_ids: tuple[int, ...],
        initial_message: str,
        initial_wording: str,
        policy: SendRetryPolicy,
        action_timeout: float,
    ) -> SendOutcome:
        deadline = time.monotonic() + max(0.0, policy.inflight_poll_timeout)
        interval = max(0.01, policy.inflight_poll_interval)
        polls = 0
        last_status: SendStatusResult | None = None

        while time.monotonic() < deadline and (
            policy.inflight_max_polls is None or polls < policy.inflight_max_polls
        ):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(interval, remaining))
            if time.monotonic() >= deadline:
                break

            polls += 1
            poll_call_timeout = min(action_timeout, deadline - time.monotonic())
            try:
                status_res = await self.get_send_status(
                    idempotency_key,
                    timeout=poll_call_timeout,
                )
            except (TransientGatewayError, ActionTimeoutError):
                interval = min(policy.inflight_poll_max_interval, interval * 1.5)
                continue

            last_status = status_res
            merged_ids = status_res.wechat_message_ids or partial_ids

            if status_res.needs_review or status_res.state == SEND_STATE_NEEDS_REVIEW:
                return SendOutcome(
                    status="uncertain",
                    idempotency_key=idempotency_key,
                    message_id=status_res.final_message_id,
                    wechat_message_ids=merged_ids,
                    needs_review=True,
                    still_inflight=False,
                    message=initial_message,
                    wording=initial_wording,
                    send_status=status_res,
                )

            if status_res.state in SEND_TERMINAL_CONFIRMED_STATES:
                return SendOutcome(
                    status="confirmed",
                    idempotency_key=idempotency_key,
                    message_id=status_res.final_message_id,
                    wechat_message_ids=merged_ids,
                    needs_review=False,
                    still_inflight=False,
                    message=initial_message,
                    wording=initial_wording,
                    send_status=status_res,
                )

            if status_res.state in SEND_TERMINAL_FAILED_STATES:
                raise SendFailedAfterPollError(
                    action=action,
                    idempotency_key=idempotency_key,
                    terminal_state=status_res.state,
                    error_code=status_res.first_error_code,
                    data=status_res,
                )

            interval = min(policy.inflight_poll_max_interval, interval * 1.5)

        merged_ids = (
            last_status.wechat_message_ids
            if last_status and last_status.wechat_message_ids
            else partial_ids
        )
        return SendOutcome(
            status="uncertain",
            idempotency_key=idempotency_key,
            message_id=last_status.final_message_id if last_status else None,
            wechat_message_ids=merged_ids,
            needs_review=False,
            still_inflight=True,
            message=initial_message,
            wording=initial_wording,
            send_status=last_status,
        )

    async def _execute_send(
        self,
        action: str,
        base_params: dict[str, Any],
        *,
        idempotency_key: str | None = None,
        request_id: str | None = None,
        target_for_key: str | int | None = None,
        message_for_key: OutgoingMessageInput | None = None,
        step: int | str | None = None,
        timeout: float | None = None,
        retry_policy: SendRetryPolicy | None = None,
    ) -> SendOutcome:
        policy = retry_policy or self._send_retry_policy
        effective_timeout = self._action_timeout if timeout is None else timeout

        if idempotency_key is not None:
            key = idempotency_key
        elif request_id is not None:
            key = derive_idempotency_key(
                request_id=request_id,
                namespace=self._namespace,
                target=target_for_key,
                message=message_for_key,
                step=step,
            )
        else:
            key = new_fallback_idempotency_key(self._namespace)

        params = {**base_params, "idempotency_key": key}

        for attempt in range(policy.max_transient_retries + 1):
            resp = await self.call_action_raw(
                action,
                params,
                timeout=effective_timeout,
                idempotency_key=key,
            )

            if resp.ok:
                data = resp.data if isinstance(resp.data, Mapping) else {}
                msg_id = _opt_positive_int(data.get("message_id"))
                raw_ids = data.get("wechat_message_ids")
                if isinstance(raw_ids, list):
                    wx_ids = tuple(
                        int(x) for x in raw_ids if isinstance(x, int) and not isinstance(x, bool)
                    )
                elif msg_id is not None:
                    wx_ids = (msg_id,)
                else:
                    wx_ids = ()

                raw_dropped = data.get("dropped_segments")
                dropped = (
                    tuple(str(x) for x in raw_dropped) if isinstance(raw_dropped, list) else ()
                )
                return SendOutcome(
                    status="confirmed",
                    idempotency_key=key,
                    message_id=msg_id,
                    wechat_message_ids=wx_ids,
                    dropped_segments=dropped,
                    message=resp.message,
                    wording=resp.wording,
                )

            if resp.retcode == RETCODE_TRANSIENT_UNAVAILABLE:
                if attempt < policy.max_transient_retries:
                    delay = min(
                        policy.transient_max_delay,
                        policy.transient_initial_delay * (policy.transient_multiplier**attempt),
                    )
                    await asyncio.sleep(max(0.0, delay))
                    continue
                raise action_error_from_response(
                    action,
                    retcode=resp.retcode,
                    message=resp.message,
                    wording=resp.wording,
                    data=resp.data,
                    idempotency_key=key,
                )

            if resp.retcode == RETCODE_SEND_PENDING:
                pending_data = resp.data if isinstance(resp.data, Mapping) else {}
                status_key = str(pending_data.get("idempotency_key") or key)
                raw_state = str(pending_data.get("state") or "")
                raw_ids = pending_data.get("wechat_message_ids")
                partial_ids = (
                    tuple(
                        int(x) for x in raw_ids if isinstance(x, int) and not isinstance(x, bool)
                    )
                    if isinstance(raw_ids, list)
                    else ()
                )

                if raw_state == SEND_STATE_INFLIGHT:
                    return await self._poll_inflight_send(
                        action=action,
                        idempotency_key=status_key,
                        partial_ids=partial_ids,
                        initial_message=resp.message,
                        initial_wording=resp.wording,
                        policy=policy,
                        action_timeout=effective_timeout,
                    )

                # state == "needs_review" (or any non-inflight 1504): return uncertain, never resend
                return SendOutcome(
                    status="uncertain",
                    idempotency_key=status_key,
                    message_id=None,
                    wechat_message_ids=partial_ids,
                    needs_review=True,
                    still_inflight=False,
                    message=resp.message,
                    wording=resp.wording,
                )

            raise action_error_from_response(
                action,
                retcode=resp.retcode,
                message=resp.message,
                wording=resp.wording,
                data=resp.data,
                idempotency_key=key,
            )

        raise RuntimeError("Unreachable send retry loop exit")

    async def send_private_msg(
        self,
        user_id: int,
        message: OutgoingMessageInput,
        *,
        auto_escape: bool | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
        target_key: str | None = None,
        step: int | str | None = None,
        timeout: float | None = None,
        retry_policy: SendRetryPolicy | None = None,
    ) -> SendOutcome:
        params: dict[str, Any] = {
            "user_id": user_id,
            "message": serialize_message(message),
        }
        if auto_escape is not None:
            params["auto_escape"] = auto_escape
        native_hint = target_key or f"user:{user_id}"
        return await self._execute_send(
            ACTION_SEND_PRIVATE_MSG,
            params,
            idempotency_key=idempotency_key,
            request_id=request_id,
            target_for_key=native_hint,
            message_for_key=message,
            step=step,
            timeout=timeout,
            retry_policy=retry_policy,
        )

    async def send_group_msg(
        self,
        group_id: int,
        message: OutgoingMessageInput,
        *,
        auto_escape: bool | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
        target_key: str | None = None,
        step: int | str | None = None,
        timeout: float | None = None,
        retry_policy: SendRetryPolicy | None = None,
    ) -> SendOutcome:
        params: dict[str, Any] = {
            "group_id": group_id,
            "message": serialize_message(message),
        }
        if auto_escape is not None:
            params["auto_escape"] = auto_escape
        native_hint = (
            target_key or f"group:{group_id}"
        )
        return await self._execute_send(
            ACTION_SEND_GROUP_MSG,
            params,
            idempotency_key=idempotency_key,
            request_id=request_id,
            target_for_key=native_hint,
            message_for_key=message,
            step=step,
            timeout=timeout,
            retry_policy=retry_policy,
        )

    async def send_msg(
        self,
        message: OutgoingMessageInput,
        *,
        user_id: int | None = None,
        group_id: int | None = None,
        message_type: Literal["private", "group"] | None = None,
        auto_escape: bool | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
        target_key: str | None = None,
        step: int | str | None = None,
        timeout: float | None = None,
        retry_policy: SendRetryPolicy | None = None,
    ) -> SendOutcome:
        if (user_id is None) == (group_id is None):
            raise ValueError("Specify exactly one of user_id or group_id for send_msg")
        params: dict[str, Any] = {"message": serialize_message(message)}
        if message_type is not None:
            params["message_type"] = message_type
        if user_id is not None:
            params["user_id"] = user_id
            native_hint = (
                target_key or f"user:{user_id}"
            )
        else:
            assert group_id is not None
            params["group_id"] = group_id
            native_hint = (
                target_key or f"group:{group_id}"
            )
        if auto_escape is not None:
            params["auto_escape"] = auto_escape
        return await self._execute_send(
            ACTION_SEND_MSG,
            params,
            idempotency_key=idempotency_key,
            request_id=request_id,
            target_for_key=native_hint,
            message_for_key=message,
            step=step,
            timeout=timeout,
            retry_policy=retry_policy,
        )

    async def send_to_native_user(
        self,
        wechat_user_id: str,
        message: OutgoingMessageInput,
        *,
        auto_escape: bool | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
        step: int | str | None = None,
        timeout: float | None = None,
        retry_policy: SendRetryPolicy | None = None,
    ) -> SendOutcome:
        """Resolve native `wxid` to its current numeric ID and send a private message."""
        numeric_id = await self.resolve_to_numeric_id("user", wechat_user_id)
        return await self.send_private_msg(
            numeric_id,
            message,
            auto_escape=auto_escape,
            idempotency_key=idempotency_key,
            request_id=request_id,
            target_key=wechat_user_id,
            step=step,
            timeout=timeout,
            retry_policy=retry_policy,
        )

    async def send_to_native_group(
        self,
        wechat_group_id: str,
        message: OutgoingMessageInput,
        *,
        auto_escape: bool | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
        step: int | str | None = None,
        timeout: float | None = None,
        retry_policy: SendRetryPolicy | None = None,
    ) -> SendOutcome:
        """Resolve native `@chatroom` ID to its current numeric ID and send a group message."""
        numeric_id = await self.resolve_to_numeric_id("group", wechat_group_id)
        return await self.send_group_msg(
            numeric_id,
            message,
            auto_escape=auto_escape,
            idempotency_key=idempotency_key,
            request_id=request_id,
            target_key=wechat_group_id,
            step=step,
            timeout=timeout,
            retry_policy=retry_policy,
        )

    async def send_share(
        self,
        *,
        url: str,
        title: str,
        content: str | None = None,
        image: str | None = None,
        user_id: int | None = None,
        group_id: int | None = None,
        message_type: Literal["private", "group"] | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
        target_key: str | None = None,
        step: int | str | None = None,
        timeout: float | None = None,
        retry_policy: SendRetryPolicy | None = None,
    ) -> SendOutcome:
        """Send a WeChat link card via SolWind's `wechat_send_share` extension action."""
        if (user_id is None) == (group_id is None):
            raise ValueError("Specify exactly one of user_id or group_id for send_share")
        params: dict[str, Any] = {"url": url, "title": title}
        if content is not None:
            params["content"] = content
        if image is not None:
            params["image"] = image
        if message_type is not None:
            params["message_type"] = message_type
        if user_id is not None:
            params["user_id"] = user_id
            native_hint = (
                target_key or f"user:{user_id}"
            )
        else:
            assert group_id is not None
            params["group_id"] = group_id
            native_hint = (
                target_key or f"group:{group_id}"
            )

        share_key_repr = [
            {
                "type": "share",
                "data": {
                    k: v
                    for k, v in {
                        "url": url,
                        "title": title,
                        "content": content,
                        "image": image,
                    }.items()
                    if v is not None
                },
            }
        ]
        return await self._execute_send(
            self._extension_actions.send_share,
            params,
            idempotency_key=idempotency_key,
            request_id=request_id,
            target_for_key=native_hint,
            message_for_key=share_key_repr,
            step=step,
            timeout=timeout,
            retry_policy=retry_policy,
        )

    # Directory, message, history, media, and group/friend management actions
    async def get_msg(self, message_id: int) -> MessageInfo:
        data = await self.call_action(ACTION_GET_MSG, {"message_id": message_id})
        info = MessageInfo.from_mapping(data if isinstance(data, Mapping) else {})
        self._record_mapping("message", info.native_message_id, info.message_id)
        self._record_mapping("user", info.sender.native_user_id, info.sender.user_id)
        if info.group_id is not None and info.wechat.group:
            self._record_mapping("group", info.wechat.group, info.group_id)
        return info

    async def delete_msg(self, message_id: int) -> None:
        await self.call_action(ACTION_DELETE_MSG, {"message_id": message_id})

    async def get_friend_list(self) -> list[FriendInfo]:
        data = await self.call_action(ACTION_GET_FRIEND_LIST, {})
        if not isinstance(data, list):
            return []
        friends = [FriendInfo.from_mapping(item) for item in data if isinstance(item, Mapping)]
        for f in friends:
            self._record_mapping("user", f.native_user_id, f.user_id)
        return friends

    async def get_stranger_info(
        self, user_id: int, *, no_cache: bool | None = None
    ) -> FriendInfo:
        params: dict[str, Any] = {"user_id": user_id}
        if no_cache is not None:
            params["no_cache"] = no_cache
        data = await self.call_action(ACTION_GET_STRANGER_INFO, params)
        info = FriendInfo.from_mapping(data if isinstance(data, Mapping) else {})
        self._record_mapping("user", info.native_user_id, info.user_id)
        return info

    async def get_group_list(self) -> list[GroupInfo]:
        data = await self.call_action(ACTION_GET_GROUP_LIST, {})
        if not isinstance(data, list):
            return []
        groups = [GroupInfo.from_mapping(item) for item in data if isinstance(item, Mapping)]
        for g in groups:
            self._record_mapping("group", g.native_group_id, g.group_id)
        return groups

    async def get_group_info(
        self, group_id: int, *, no_cache: bool | None = None
    ) -> GroupInfo:
        params: dict[str, Any] = {"group_id": group_id}
        if no_cache is not None:
            params["no_cache"] = no_cache
        data = await self.call_action(ACTION_GET_GROUP_INFO, params)
        info = GroupInfo.from_mapping(data if isinstance(data, Mapping) else {})
        self._record_mapping("group", info.native_group_id, info.group_id)
        return info

    async def get_group_member_list(self, group_id: int) -> list[GroupMemberInfo]:
        data = await self.call_action(ACTION_GET_GROUP_MEMBER_LIST, {"group_id": group_id})
        if not isinstance(data, list):
            return []
        members = [
            GroupMemberInfo.from_mapping(item) for item in data if isinstance(item, Mapping)
        ]
        for m in members:
            self._record_mapping("user", m.native_user_id, m.user_id)
            self._record_mapping("group", m.native_group_id, m.group_id)
        return members

    async def get_group_member_info(
        self,
        group_id: int,
        user_id: int,
        *,
        no_cache: bool | None = None,
    ) -> GroupMemberInfo:
        params: dict[str, Any] = {"group_id": group_id, "user_id": user_id}
        if no_cache is not None:
            params["no_cache"] = no_cache
        data = await self.call_action(ACTION_GET_GROUP_MEMBER_INFO, params)
        info = GroupMemberInfo.from_mapping(data if isinstance(data, Mapping) else {})
        self._record_mapping("user", info.native_user_id, info.user_id)
        self._record_mapping("group", info.native_group_id, info.group_id)
        return info

    async def get_group_msg_history(
        self,
        group_id: int,
        *,
        message_seq: int | None = None,
        count: int | None = None,
    ) -> list[MessageInfo]:
        params: dict[str, Any] = {"group_id": group_id}
        if message_seq is not None:
            params["message_seq"] = message_seq
        if count is not None:
            params["count"] = count
        data = await self.call_action(self._extension_actions.get_group_msg_history, params)
        raw_msgs = data.get("messages") if isinstance(data, Mapping) else None
        if not isinstance(raw_msgs, list):
            return []
        return [MessageInfo.from_mapping(m) for m in raw_msgs if isinstance(m, Mapping)]

    async def get_friend_msg_history(
        self,
        user_id: int,
        *,
        message_seq: int | None = None,
        count: int | None = None,
    ) -> list[MessageInfo]:
        params: dict[str, Any] = {"user_id": user_id}
        if message_seq is not None:
            params["message_seq"] = message_seq
        if count is not None:
            params["count"] = count
        data = await self.call_action(self._extension_actions.get_friend_msg_history, params)
        raw_msgs = data.get("messages") if isinstance(data, Mapping) else None
        if not isinstance(raw_msgs, list):
            return []
        return [MessageInfo.from_mapping(m) for m in raw_msgs if isinstance(m, Mapping)]

    async def get_image(self, file: str) -> MediaResult:
        data = await self.call_action(ACTION_GET_IMAGE, {"file": file})
        return MediaResult.from_mapping(data if isinstance(data, Mapping) else {})

    async def get_record(
        self,
        file: str,
        *,
        out_format: Literal["mp3", "wav", "ogg", "amr", "raw"] | str | None = None,
    ) -> RecordResult:
        params: dict[str, Any] = {"file": file}
        if out_format is not None:
            params["out_format"] = out_format
        data = await self.call_action(ACTION_GET_RECORD, params)
        return RecordResult.from_mapping(data if isinstance(data, Mapping) else {})

    async def get_file(self, file_id: str) -> MediaResult:
        data = await self.call_action(ACTION_GET_FILE, {"file_id": file_id})
        return MediaResult.from_mapping(data if isinstance(data, Mapping) else {})

    async def get_group_file_url(
        self,
        file_id: str,
        *,
        group_id: int | None = None,
        busid: int | None = None,
    ) -> str:
        params: dict[str, Any] = {"file_id": file_id}
        if group_id is not None:
            params["group_id"] = group_id
        if busid is not None:
            params["busid"] = busid
        data = await self.call_action(ACTION_GET_GROUP_FILE_URL, params)
        return str(data.get("url") or "") if isinstance(data, Mapping) else ""

    async def get_private_file_url(
        self,
        file_id: str,
        *,
        user_id: int | None = None,
    ) -> str:
        params: dict[str, Any] = {"file_id": file_id}
        if user_id is not None:
            params["user_id"] = user_id
        data = await self.call_action(ACTION_GET_PRIVATE_FILE_URL, params)
        return str(data.get("url") or "") if isinstance(data, Mapping) else ""

    async def can_send_image(self) -> bool:
        data = await self.call_action(ACTION_CAN_SEND_IMAGE, {})
        return bool(data.get("yes", False)) if isinstance(data, Mapping) else False

    async def can_send_record(self) -> bool:
        data = await self.call_action(ACTION_CAN_SEND_RECORD, {})
        return bool(data.get("yes", False)) if isinstance(data, Mapping) else False

    async def download_media(
        self,
        source: MediaSource,
        *,
        group_id: int | None = None,
        user_id: int | None = None,
        out_format: Literal["mp3", "wav", "ogg", "amr", "raw"] | str | None = None,
        options: MediaDownloadOptions | None = None,
    ) -> DownloadedMedia:
        """Download media from a URL, MediaResult/RecordResult, or inbound segment.

        Automatically wires OneBot media resolution (`get_private_file_url` / `get_group_file_url`
        / `get_file`) when a `FileSegment` carries only `file_id`, and refreshes expired proxy
        token URLs once via `get_image` / `get_record` / `get_file`.
        """
        resolve_cb: Callable[[], Awaitable[str | MediaResult | RecordResult]] | None = None
        refresh_cb: Callable[[], Awaitable[str | MediaResult | RecordResult]] | None = None

        if isinstance(source, ImageSegment) and source.file:
            refresh_cb = lambda: self.get_image(source.file)
        elif isinstance(source, RecordSegment) and source.file:
            resolve_cb = lambda: self.get_record(source.file, out_format=out_format)
            refresh_cb = resolve_cb
        elif isinstance(source, FileSegment) and source.file_id:
            file_id = source.file_id

            async def _resolve_file() -> str | MediaResult:
                try:
                    if group_id is not None:
                        url = await self.get_group_file_url(file_id, group_id=group_id)
                    else:
                        url = await self.get_private_file_url(file_id, user_id=user_id)
                    if url:
                        return url
                except UnsupportedActionError:
                    pass
                return await self.get_file(file_id)

            resolve_cb = _resolve_file
            refresh_cb = _resolve_file

        return await download_media(
            source,
            options=options or self._media_options,
            http_client=self._http_client,
            resolve_url=resolve_cb,
            refresh_url=refresh_cb,
        )

    async def set_group_name(self, group_id: int, group_name: str) -> None:
        await self.call_action(
            ACTION_SET_GROUP_NAME,
            {"group_id": group_id, "group_name": group_name},
        )

    async def set_group_leave(
        self, group_id: int, *, is_dismiss: bool | None = None
    ) -> None:
        params: dict[str, Any] = {"group_id": group_id}
        if is_dismiss is not None:
            params["is_dismiss"] = is_dismiss
        await self.call_action(ACTION_SET_GROUP_LEAVE, params)

    async def set_group_kick(
        self,
        group_id: int,
        user_id: int,
        *,
        reject_add_request: bool | None = None,
    ) -> None:
        params: dict[str, Any] = {"group_id": group_id, "user_id": user_id}
        if reject_add_request is not None:
            params["reject_add_request"] = reject_add_request
        await self.call_action(ACTION_SET_GROUP_KICK, params)

    async def set_group_card(
        self,
        group_id: int,
        *,
        user_id: int | None = None,
        card: str | None = None,
    ) -> None:
        params: dict[str, Any] = {"group_id": group_id}
        if user_id is not None:
            params["user_id"] = user_id
        if card is not None:
            params["card"] = card
        await self.call_action(ACTION_SET_GROUP_CARD, params)

    async def set_friend_add_request(
        self,
        flag: str,
        *,
        approve: bool = True,
        remark: str | None = None,
    ) -> None:
        params: dict[str, Any] = {"flag": flag, "approve": approve}
        if remark is not None:
            params["remark"] = remark
        await self.call_action(ACTION_SET_FRIEND_ADD_REQUEST, params)
