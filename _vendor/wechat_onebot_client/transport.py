"""Forward WebSocket client and Reverse WebSocket server transports for OneBot v11."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
import hmac
from http import HTTPStatus
import json
import logging
import random
import time
from typing import Any, Literal
from urllib.parse import parse_qs, urlsplit

import websockets.asyncio.client as ws_client
import websockets.asyncio.server as ws_server
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request, Response

from .errors import (
    ActionTimeoutError,
    PlatformMismatchError,
    TransportDisconnectedError,
)
from .models import ActionResponse

logger = logging.getLogger("wechat_onebot_client.transport")

ConnectionRole = Literal["universal", "api", "event"]


@dataclass(frozen=True, slots=True)
class ForwardWsConfig:
    """Configuration for connecting as a forward WS client to a SolWind `wsServer` endpoint."""

    url: str
    access_token: str = ""
    reconnect_initial_delay: float = 0.5
    reconnect_max_delay: float = 30.0
    reconnect_multiplier: float = 2.0
    reconnect_jitter: float = 0.0
    open_timeout: float = 10.0
    ping_interval: float | None = 20.0
    ping_timeout: float | None = 20.0
    close_timeout: float = 5.0
    max_size: int | None = 16 * 1024 * 1024
    proxy: str | Literal[True] | None = None


@dataclass(frozen=True, slots=True)
class ReverseWsConfig:
    """Configuration for listening as a reverse WS server for a SolWind `wsClient` endpoint."""

    host: str = "127.0.0.1"
    port: int = 0
    path: str = "/"
    access_token: str = ""
    allow_query_token: bool = True
    open_timeout: float = 10.0
    ping_interval: float | None = 20.0
    ping_timeout: float | None = 20.0
    close_timeout: float = 5.0
    max_size: int | None = 16 * 1024 * 1024


@dataclass(slots=True, eq=False)
class ConnectionSlot:
    ws: ws_client.ClientConnection | ws_server.ServerConnection
    role: ConnectionRole
    self_id_header: int | None = None
    verified: bool = False
    buffered_events: list[dict[str, Any]] = field(default_factory=list)
    events: asyncio.Queue[dict[str, Any]] = field(default_factory=asyncio.Queue)
    last_activity_monotonic: float = field(default_factory=time.monotonic)
    heartbeat_interval_ms: int | None = None
    watchdog_task: asyncio.Task[None] | None = None

    @property
    def can_send_actions(self) -> bool:
        return self.role in ("universal", "api")

    @property
    def receives_events(self) -> bool:
        return self.role in ("universal", "event")


@dataclass(slots=True, eq=False)
class _PendingActionCall:
    future: asyncio.Future[ActionResponse[Any]]
    slot: ConnectionSlot
    action: str
    echo: Any
    idempotency_key: str | None = None


def _normalize_base_path(path: str) -> str:
    if not path or path == "/":
        return "/"
    normalized = "/" + path.strip("/")
    return normalized


def _match_reverse_path(configured_path: str, request_pathname: str) -> ConnectionRole | None:
    """Match incoming reverse WS request path against configured base path.

    Returns an explicit role override if `/api` or `/event` suffix was used,
    `"universal"` when matching base path (resolved further by X-Client-Role),
    or `None` if the path does not match.
    """
    base = _normalize_base_path(configured_path)
    req = request_pathname or "/"
    if base == "/":
        if req == "/":
            return "universal"
        if req in ("/api", "/api/"):
            return "api"
        if req in ("/event", "/event/"):
            return "event"
        return None

    if req in (base, f"{base}/"):
        return "universal"
    if req in (f"{base}/api", f"{base}/api/"):
        return "api"
    if req in (f"{base}/event", f"{base}/event/"):
        return "event"
    return None


def _verify_reverse_token(
    request: Request,
    expected_token: str,
    *,
    allow_query_token: bool,
) -> bool:
    if not expected_token:
        return True

    auth_headers = request.headers.get_all("Authorization")
    supplied: str | None = None
    if auth_headers:
        if len(auth_headers) != 1:
            return False
        raw_auth = auth_headers[0].strip()
        if not raw_auth.lower().startswith("bearer "):
            return False
        candidate = raw_auth[7:].strip()
        if not candidate or " " in candidate:
            return False
        supplied = candidate
    elif allow_query_token:
        parsed = urlsplit(request.path)
        tokens = parse_qs(parsed.query, keep_blank_values=True).get("access_token", [])
        if len(tokens) != 1:
            return False
        supplied = tokens[0]
    else:
        return False

    return hmac.compare_digest(supplied.encode("utf-8"), expected_token.encode("utf-8"))


def _parse_client_role(header_val: str | None, path_hint: ConnectionRole) -> ConnectionRole:
    if path_hint in ("api", "event"):
        return path_hint
    if not header_val:
        return "universal"
    lowered = header_val.strip().lower()
    if lowered == "api":
        return "api"
    if lowered == "event":
        return "event"
    return "universal"


class OneBotTransport:
    """Manages WebSocket connectivity (forward or reverse), echo-matching, and heartbeats."""

    def __init__(
        self,
        config: ForwardWsConfig | ReverseWsConfig,
        *,
        on_handshake: Callable[[ConnectionSlot], Awaitable[None]] | None = None,
        on_raw_event: Callable[[dict[str, Any], ConnectionSlot], Awaitable[None]] | None = None,
        heartbeat_timeout_multiplier: float | None = 3.0,
    ) -> None:
        self._config = config
        self._on_handshake = on_handshake
        self._on_raw_event = on_raw_event
        self._heartbeat_timeout_multiplier = heartbeat_timeout_multiplier

        self._slots: set[ConnectionSlot] = set()
        self._active_api_slot: ConnectionSlot | None = None
        self._pending_calls: dict[Any, _PendingActionCall] = {}
        self._echo_seq = 0

        self._ready_event = asyncio.Event()
        self._fatal_event = asyncio.Event()
        self._fatal_error: BaseException | None = None
        self._closed = False
        self._started = False

        self._forward_task: asyncio.Task[None] | None = None
        self._reverse_server: ws_server.Server | None = None
        self._reverse_conn_meta: dict[int, tuple[ConnectionRole, int | None]] = {}
        self._reconnect_count = 0
        self._connected_once = False

    @property
    def mode(self) -> Literal["forward", "reverse"]:
        return "forward" if isinstance(self._config, ForwardWsConfig) else "reverse"

    @property
    def is_ready(self) -> bool:
        return self._ready_event.is_set() and not self._closed and self._fatal_error is None

    @property
    def reconnect_count(self) -> int:
        return self._reconnect_count

    @property
    def bound_address(self) -> tuple[str, int] | None:
        if self._reverse_server is None or not self._reverse_server.sockets:
            return None
        sockname = self._reverse_server.sockets[0].getsockname()
        return (str(sockname[0]), int(sockname[1]))

    @property
    def bound_port(self) -> int | None:
        addr = self.bound_address
        return addr[1] if addr is not None else None

    @property
    def bound_url(self) -> str | None:
        if not isinstance(self._config, ReverseWsConfig):
            return None
        addr = self.bound_address
        if addr is None:
            return None
        host, port = addr
        host_part = f"[{host}]" if ":" in host else host
        path = _normalize_base_path(self._config.path)
        return f"ws://{host_part}:{port}{path}"

    async def start(self) -> None:
        if self._started:
            return
        if self._closed:
            raise RuntimeError("Cannot restart a closed OneBotTransport")
        self._started = True

        if isinstance(self._config, ForwardWsConfig):
            self._forward_task = asyncio.create_task(
                self._run_forward_loop(self._config),
                name="wechat-onebot-forward-ws",
            )
        else:
            self._reverse_server = await ws_server.serve(
                self._handle_reverse_connection,
                self._config.host,
                self._config.port,
                compression=None,
                process_request=self._process_reverse_request,
                open_timeout=self._config.open_timeout,
                ping_interval=self._config.ping_interval,
                ping_timeout=self._config.ping_timeout,
                close_timeout=self._config.close_timeout,
                max_size=self._config.max_size,
            )

    async def wait_until_ready(self, timeout: float | None = 10.0) -> None:
        if self._fatal_error is not None:
            raise self._fatal_error
        if self._ready_event.is_set():
            return

        ready_waiter = asyncio.create_task(self._ready_event.wait())
        fatal_waiter = asyncio.create_task(self._fatal_event.wait())
        try:
            done, pending = await asyncio.wait(
                {ready_waiter, fatal_waiter},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

            if self._fatal_error is not None:
                raise self._fatal_error
            if not done:
                raise TimeoutError(
                    f"Timed out after {timeout}s waiting for OneBot {self.mode} WS connection"
                )
        finally:
            if not ready_waiter.done():
                ready_waiter.cancel()
            if not fatal_waiter.done():
                fatal_waiter.cancel()

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._ready_event.clear()

        if self._forward_task is not None:
            self._forward_task.cancel()

        slots = list(self._slots)
        for slot in slots:
            if slot.watchdog_task is not None:
                slot.watchdog_task.cancel()
            self._fail_pending_for_slot(slot, "Transport closing")
            try:
                await slot.ws.close(1000, "Client shutdown")
            except Exception:
                pass

        if self._reverse_server is not None:
            self._reverse_server.close()
            await self._reverse_server.wait_closed()
            self._reverse_server = None

        if self._forward_task is not None:
            await asyncio.gather(self._forward_task, return_exceptions=True)
            self._forward_task = None

    def configure_heartbeat_watchdog(self, slot: ConnectionSlot, interval_ms: int) -> None:
        slot.heartbeat_interval_ms = interval_ms
        slot.last_activity_monotonic = time.monotonic()
        if (
            self._heartbeat_timeout_multiplier is None
            or self._heartbeat_timeout_multiplier <= 0
            or interval_ms <= 0
        ):
            return
        if slot.watchdog_task is None or slot.watchdog_task.done():
            slot.watchdog_task = asyncio.create_task(
                self._run_heartbeat_watchdog(slot),
                name="wechat-onebot-heartbeat-watchdog",
            )

    async def _run_heartbeat_watchdog(self, slot: ConnectionSlot) -> None:
        try:
            while not self._closed and slot in self._slots:
                interval_ms = slot.heartbeat_interval_ms or 0
                multiplier = self._heartbeat_timeout_multiplier or 0.0
                if interval_ms <= 0 or multiplier <= 0:
                    return
                deadline_sec = max(0.1, (interval_ms / 1000.0) * multiplier)
                elapsed = time.monotonic() - slot.last_activity_monotonic
                remaining = deadline_sec - elapsed
                if remaining <= 0:
                    logger.warning(
                        "OneBot heartbeat timeout exceeded (%.2fs without frame); closing socket",
                        deadline_sec,
                    )
                    try:
                        await slot.ws.close(1011, "Heartbeat timeout")
                    except Exception:
                        pass
                    return
                await asyncio.sleep(min(remaining + 0.01, 1.0))
        except asyncio.CancelledError:
            return

    def _next_echo(self) -> str:
        self._echo_seq += 1
        return f"ob-{self._echo_seq}"

    async def send_action(
        self,
        action: str,
        params: Mapping[str, Any] | None = None,
        *,
        echo: Any = None,
        timeout: float = 10.0,
        idempotency_key: str | None = None,
        _handshake_slot: ConnectionSlot | None = None,
    ) -> ActionResponse[Any]:
        if self._fatal_error is not None:
            raise self._fatal_error
        if self._closed:
            raise TransportDisconnectedError(
                "OneBot client is closed",
                action=action,
                idempotency_key=idempotency_key,
            )

        slot = _handshake_slot or self._active_api_slot
        if slot is None or not slot.can_send_actions:
            raise TransportDisconnectedError(
                "No active OneBot API WebSocket connection",
                action=action,
                idempotency_key=idempotency_key,
            )

        echo_val = self._next_echo() if echo is None else echo
        echo_key = self._echo_key(echo_val)
        if echo_key in self._pending_calls:
            raise ValueError("An action with this echo is already pending")

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[ActionResponse[Any]] = loop.create_future()
        pending = _PendingActionCall(
            future=fut,
            slot=slot,
            action=action,
            echo=echo_val,
            idempotency_key=idempotency_key,
        )
        self._pending_calls[echo_key] = pending

        wire_frame = json.dumps(
            {
                "action": action,
                "params": dict(params) if params is not None else {},
                "echo": echo_val,
            },
            separators=(",", ":"),
            ensure_ascii=False,
        )

        try:
            await slot.ws.send(wire_frame)
        except Exception as exc:
            self._pending_calls.pop(echo_key, None)
            raise TransportDisconnectedError(
                f"Failed to write action {action!r} to WebSocket: {exc}",
                action=action,
                echo=str(echo_val),
                idempotency_key=idempotency_key,
            ) from exc

        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        except TimeoutError as exc:
            self._pending_calls.pop(echo_key, None)
            raise ActionTimeoutError(
                f"OneBot action {action!r} timed out after {timeout}s",
                action=action,
                echo=str(echo_val),
                idempotency_key=idempotency_key,
            ) from exc
        finally:
            self._pending_calls.pop(echo_key, None)

    @staticmethod
    def _echo_key(echo: Any) -> str:
        return json.dumps(echo, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    async def _dispatch_events(self, slot: ConnectionSlot) -> None:
        while True:
            event = await slot.events.get()
            if self._on_raw_event is not None:
                await self._on_raw_event(event, slot)

    def _fail_pending_for_slot(self, slot: ConnectionSlot, reason: str) -> None:
        to_fail = [
            (echo, entry)
            for echo, entry in self._pending_calls.items()
            if entry.slot is slot
        ]
        for echo, entry in to_fail:
            self._pending_calls.pop(echo, None)
            if not entry.future.done():
                entry.future.set_exception(
                    TransportDisconnectedError(
                        reason,
                        action=entry.action,
                        echo=str(entry.echo),
                        idempotency_key=entry.idempotency_key,
                    )
                )

    def _refresh_active_api_slot(self) -> None:
        for candidate in self._slots:
            if candidate.can_send_actions and candidate.verified:
                self._active_api_slot = candidate
                self._ready_event.set()
                return
        self._active_api_slot = None
        self._ready_event.clear()

    async def _read_slot(self, slot: ConnectionSlot) -> None:
        try:
            async for raw_frame in slot.ws:
                slot.last_activity_monotonic = time.monotonic()
                if isinstance(raw_frame, bytes):
                    try:
                        text = raw_frame.decode("utf-8")
                    except UnicodeDecodeError:
                        continue
                else:
                    text = raw_frame

                try:
                    payload = json.loads(text)
                except json.JSONDecodeError:
                    logger.warning("Ignoring malformed JSON frame from OneBot peer")
                    continue

                if not isinstance(payload, dict):
                    continue

                post_type = payload.get("post_type")
                if isinstance(post_type, str) and post_type:
                    if not slot.receives_events or self._fatal_error is not None:
                        continue
                    if not slot.verified:
                        if len(slot.buffered_events) < 1024:
                            slot.buffered_events.append(payload)
                        continue
                    slot.events.put_nowait(payload)
                else:
                    resp = ActionResponse.from_mapping(payload)
                    pending = self._pending_calls.get(self._echo_key(resp.echo))
                    if pending is not None and pending.slot is slot and not pending.future.done():
                        pending.future.set_result(resp)
        except ConnectionClosed:
            return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Unexpected error reading OneBot WebSocket frame: %s", exc)

    async def _manage_slot(
        self,
        ws: ws_client.ClientConnection | ws_server.ServerConnection,
        *,
        role: ConnectionRole,
        self_id_header: int | None = None,
    ) -> bool:
        """Run reader + handshake for one connected socket. Returns True if handshake succeeded."""
        needs_handshake = role in ("universal", "api") and self._on_handshake is not None
        slot = ConnectionSlot(
            ws=ws,
            role=role,
            self_id_header=self_id_header,
            verified=not needs_handshake,
        )
        self._slots.add(slot)
        reader_task = asyncio.create_task(
            self._read_slot(slot),
            name="wechat-onebot-slot-reader",
        )
        handshake_succeeded = False
        event_task: asyncio.Task[None] | None = None
        try:
            if needs_handshake and self._on_handshake is not None:
                await self._on_handshake(slot)

            # Drain any events that arrived during handshake in exact FIFO order
            if self._on_raw_event is not None:
                while slot.buffered_events:
                    batch = list(slot.buffered_events)
                    slot.buffered_events.clear()
                    for ev in batch:
                        slot.events.put_nowait(ev)
            else:
                slot.buffered_events.clear()

            slot.verified = True
            event_task = asyncio.create_task(self._dispatch_events(slot))
            handshake_succeeded = True
            if slot.can_send_actions:
                self._active_api_slot = slot
                self._ready_event.set()
            elif self._on_handshake is None:
                self._ready_event.set()

            await reader_task
            return True
        except PlatformMismatchError as exc:
            slot.buffered_events.clear()
            self._fatal_error = exc
            self._fatal_event.set()
            try:
                await ws.close(1008, "Platform mismatch")
            except Exception:
                pass
            raise
        finally:
            if event_task is not None:
                event_task.cancel()
                await asyncio.gather(event_task, return_exceptions=True)
            if slot.watchdog_task is not None:
                slot.watchdog_task.cancel()
            if not reader_task.done():
                reader_task.cancel()
            await asyncio.gather(reader_task, return_exceptions=True)
            self._slots.discard(slot)
            self._fail_pending_for_slot(slot, "OneBot WebSocket connection closed")
            self._refresh_active_api_slot()
            if handshake_succeeded:
                self._connected_once = True

    async def _run_forward_loop(self, config: ForwardWsConfig) -> None:
        reconnect_delay = config.reconnect_initial_delay
        headers: dict[str, str] = {}
        if config.access_token:
            headers["Authorization"] = f"Bearer {config.access_token}"

        while not self._closed and self._fatal_error is None:
            try:
                async with ws_client.connect(
                    config.url,
                    compression=None,
                    additional_headers=headers or None,
                    proxy=config.proxy,
                    open_timeout=config.open_timeout,
                    ping_interval=config.ping_interval,
                    ping_timeout=config.ping_timeout,
                    close_timeout=config.close_timeout,
                    max_size=config.max_size,
                ) as ws:
                    if self._connected_once:
                        self._reconnect_count += 1
                    await self._manage_slot(ws, role="universal")
                    reconnect_delay = config.reconnect_initial_delay
            except PlatformMismatchError:
                return
            except asyncio.CancelledError:
                return
            except Exception as exc:
                if self._closed or self._fatal_error is not None:
                    return
                logger.debug("Forward OneBot WS disconnected (%s)", type(exc).__name__)
            delay = min(config.reconnect_max_delay, reconnect_delay)
            if config.reconnect_jitter > 0:
                delay *= 1.0 + random.uniform(-config.reconnect_jitter, config.reconnect_jitter)
            try:
                await asyncio.sleep(max(0.0, delay))
            except asyncio.CancelledError:
                return
            reconnect_delay = min(config.reconnect_max_delay, reconnect_delay * config.reconnect_multiplier)

    def _process_reverse_request(
        self,
        connection: ws_server.ServerConnection,
        request: Request,
    ) -> Response | None:
        assert isinstance(self._config, ReverseWsConfig)
        if self._closed:
            return connection.respond(HTTPStatus.SERVICE_UNAVAILABLE, "Shutting down")

        parsed = urlsplit(request.path)
        role_hint = _match_reverse_path(self._config.path, parsed.path)
        if role_hint is None:
            return connection.respond(HTTPStatus.NOT_FOUND, "Not Found")

        if not _verify_reverse_token(
            request,
            self._config.access_token,
            allow_query_token=self._config.allow_query_token,
        ):
            return connection.respond(HTTPStatus.UNAUTHORIZED, "Unauthorized")

        role = _parse_client_role(request.headers.get("X-Client-Role"), role_hint)
        raw_self_id = request.headers.get("X-Self-ID")
        self_id = int(raw_self_id) if raw_self_id and raw_self_id.strip().isdigit() else None
        self._reverse_conn_meta[id(connection)] = (role, self_id)
        return None

    async def _handle_reverse_connection(
        self,
        connection: ws_server.ServerConnection,
    ) -> None:
        role, self_id = self._reverse_conn_meta.pop(id(connection), ("universal", None))
        if self._connected_once and role in ("universal", "api"):
            self._reconnect_count += 1
        try:
            await self._manage_slot(connection, role=role, self_id_header=self_id)
        except PlatformMismatchError:
            return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("Reverse OneBot WS connection ended with error: %s", exc)
