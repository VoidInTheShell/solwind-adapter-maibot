"""Error hierarchy for WeChat OneBot v11 transport, actions, sends, and media."""

from __future__ import annotations

from typing import Any

from .constants import (
    EXPECTED_PLATFORM,
    RETCODE_BAD_REQUEST,
    RETCODE_FORBIDDEN,
    RETCODE_FORBIDDEN_ORIGIN,
    RETCODE_INTERNAL_ERROR,
    RETCODE_NOT_FOUND,
    RETCODE_SEND_PENDING,
    RETCODE_TRANSIENT_UNAVAILABLE,
    RETCODE_UNAUTHORIZED,
)


class WechatOneBotError(Exception):
    """Base error for wechat_onebot_client."""


class TransportError(WechatOneBotError):
    """WebSocket connection or framing failure."""

    def __init__(
        self,
        message: str,
        *,
        action: str | None = None,
        echo: str | None = None,
        idempotency_key: str | None = None,
    ) -> None:
        super().__init__(message)
        self.action = action
        self.echo = echo
        self.idempotency_key = idempotency_key


class TransportDisconnectedError(TransportError):
    """Raised when an action cannot be sent or completed because no active API socket is open."""


class ActionTimeoutError(TransportError, TimeoutError):
    """Raised when an echo-matched OneBot action call exceeds its deadline."""


class PlatformMismatchError(WechatOneBotError):
    """Raised when get_version_info does not report platform == 'wechat'."""

    def __init__(
        self,
        actual_platform: Any,
        *,
        app_name: str | None = None,
        expected_platform: str = EXPECTED_PLATFORM,
    ) -> None:
        self.expected_platform = expected_platform
        self.actual_platform = actual_platform
        self.app_name = app_name
        super().__init__(
            f"Expected OneBot platform {expected_platform!r}, got {actual_platform!r}"
            + (f" (app_name={app_name!r})" if app_name else "")
        )


class OneBotActionError(WechatOneBotError):
    """Raised when an OneBot action returns status != 'ok' or non-zero retcode."""

    retryable: bool = False

    def __init__(
        self,
        *,
        action: str,
        retcode: int,
        message: str = "",
        wording: str = "",
        data: Any = None,
        idempotency_key: str | None = None,
    ) -> None:
        self.action = action
        self.retcode = retcode
        self.error_message = message
        self.wording = wording
        self.data = data
        self.idempotency_key = idempotency_key
        detail = wording or message or "action failed"
        super().__init__(f"OneBot action {action!r} failed (retcode={retcode}): {detail}")


class BadRequestActionError(OneBotActionError):
    """Retcode 1400: invalid parameters or idempotency conflict."""


class UnauthorizedActionError(OneBotActionError):
    """Retcode 1401: missing or invalid access token."""


class ForbiddenActionError(OneBotActionError):
    """Retcode 1402 / 1403: rejected by endpoint policy, scope, or origin check."""


class UnsupportedActionError(OneBotActionError):
    """Retcode 1404: unknown/unsupported action or missing entity."""


class InternalGatewayError(OneBotActionError):
    """Retcode 1500: internal gateway or terminal upstream failure."""

    retryable = False


class TransientGatewayError(OneBotActionError):
    """Retcode 1503: account not ready or transport busy; safe to retry with same key."""

    retryable = True


class SendPendingError(OneBotActionError):
    """Retcode 1504 when surfaced from raw call_action; send_* helpers handle 1504 directly."""

    retryable = False


class SendFailedAfterPollError(OneBotActionError):
    """Raised when a 1504 inflight send settles into a terminal failure state during polling."""

    retryable = False

    def __init__(
        self,
        *,
        action: str,
        idempotency_key: str,
        terminal_state: str,
        error_code: str | None = None,
        data: Any = None,
    ) -> None:
        self.terminal_state = terminal_state
        self.error_code = error_code
        super().__init__(
            action=action,
            retcode=RETCODE_INTERNAL_ERROR,
            message=f"Send settled in terminal failure state {terminal_state!r}",
            wording=error_code or terminal_state,
            data=data,
            idempotency_key=idempotency_key,
        )


def action_error_from_response(
    action: str,
    *,
    retcode: int,
    message: str = "",
    wording: str = "",
    data: Any = None,
    idempotency_key: str | None = None,
) -> OneBotActionError:
    """Construct the matching OneBotActionError subclass for a non-OK response."""
    cls: type[OneBotActionError]
    if retcode == RETCODE_BAD_REQUEST:
        cls = BadRequestActionError
    elif retcode == RETCODE_UNAUTHORIZED:
        cls = UnauthorizedActionError
    elif retcode in (RETCODE_FORBIDDEN, RETCODE_FORBIDDEN_ORIGIN):
        cls = ForbiddenActionError
    elif retcode == RETCODE_NOT_FOUND:
        cls = UnsupportedActionError
    elif retcode == RETCODE_TRANSIENT_UNAVAILABLE:
        cls = TransientGatewayError
    elif retcode == RETCODE_SEND_PENDING:
        cls = SendPendingError
    elif retcode == RETCODE_INTERNAL_ERROR:
        cls = InternalGatewayError
    else:
        cls = OneBotActionError
    return cls(
        action=action,
        retcode=retcode,
        message=message,
        wording=wording,
        data=data,
        idempotency_key=idempotency_key,
    )


class MediaDownloadError(WechatOneBotError):
    """Failed to download or read media from a URL, base64 payload, or file reference."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_code: str | None = None,
        wording: str | None = None,
        source: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code
        self.wording = wording
        self.source = source


class MediaExpiredError(MediaDownloadError):
    """Media proxy token or temporary asset has expired; caller may refresh URL via get_*."""


class MediaNotReadyError(MediaDownloadError):
    """Media transfer is still in progress or upstream media queue is temporarily full."""


class MediaTooLargeError(MediaDownloadError):
    """Media payload exceeds the configured max_bytes download limit."""
