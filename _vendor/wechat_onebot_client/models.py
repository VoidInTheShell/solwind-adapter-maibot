"""Typed OneBot v11 events, WeChat native identity extensions, and action DTOs (onebot.ts)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Generic, Literal, TypeAlias, TypeVar

from .constants import EXPECTED_PLATFORM
from .segments import (
    MessageSegment,
    extract_mentions,
    extract_plain_text,
    extract_reply_id,
    parse_message,
)

T = TypeVar("T")


def _as_str_id(value: Any) -> str | None:
    """Preserve native IDs (including large server_id values) strictly as strings."""
    if value is None or isinstance(value, bool):
        return None
    text = str(value)
    return text if text else None


def _as_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool) or value is None:
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.lstrip("-").isdigit():
            return int(stripped)
    return default


def _as_opt_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        return int(value.strip())
    return None


def _as_opt_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    return None


@dataclass(frozen=True, slots=True)
class WechatExtension:
    """Native WeChat identity envelope attached to events, senders, and directory objects.

    Long-lived identities in backend plugins (session keys, admin allowlists, memories)
    must use `user` (wxid) / `group` (@chatroom) / `thread_id`, never numeric OneBot IDs.
    """

    platform: str = EXPECTED_PLATFORM
    user: str | None = None
    group: str | None = None
    message_id: str | None = None
    server_id: str | None = None
    thread_id: str | None = None
    role_known: bool | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_mapping(cls, raw: Any) -> WechatExtension:
        if not isinstance(raw, Mapping):
            return cls()
        known_keys = {
            "platform",
            "user",
            "group",
            "message_id",
            "server_id",
            "thread_id",
            "role_known",
            "native_id",
            "native_message_id",
        }
        # Support canonical onebot.ts keys while tolerating prototype aliases gracefully
        native_id = _as_str_id(raw.get("native_id"))
        user = _as_str_id(raw.get("user"))
        group = _as_str_id(raw.get("group"))
        if native_id and not user and not group:
            if native_id.endswith("@chatroom"):
                group = native_id
            else:
                user = native_id
        message_id = _as_str_id(raw.get("message_id")) or _as_str_id(
            raw.get("native_message_id")
        )
        extra = {str(k): v for k, v in raw.items() if k not in known_keys}
        return cls(
            platform=str(raw.get("platform") or EXPECTED_PLATFORM),
            user=user,
            group=group,
            message_id=message_id,
            server_id=_as_str_id(raw.get("server_id")),
            thread_id=_as_str_id(raw.get("thread_id")),
            role_known=_as_opt_bool(raw.get("role_known")),
            extra=extra,
        )


@dataclass(frozen=True, slots=True)
class Sender:
    user_id: int
    nickname: str
    sex: str | None = None
    age: int | None = None
    card: str | None = None
    area: str | None = None
    role: str | None = None
    wechat: WechatExtension = field(default_factory=WechatExtension)

    @property
    def native_user_id(self) -> str | None:
        return self.wechat.user

    @property
    def display_name(self) -> str:
        """Group card with fallback to nickname per design rules."""
        return self.card if self.card else self.nickname

    @classmethod
    def from_mapping(cls, raw: Any, *, fallback_user_id: int = 0) -> Sender:
        if not isinstance(raw, Mapping):
            return cls(user_id=fallback_user_id, nickname="")
        return cls(
            user_id=_as_int(raw.get("user_id"), fallback_user_id),
            nickname=str(raw.get("nickname") or ""),
            sex=_as_str_id(raw.get("sex")),
            age=_as_opt_int(raw.get("age")),
            card=str(raw["card"]) if raw.get("card") is not None else None,
            area=_as_str_id(raw.get("area")),
            role=_as_str_id(raw.get("role")),
            wechat=WechatExtension.from_mapping(raw.get("wechat")),
        )


@dataclass(frozen=True, slots=True)
class EventBase:
    time: int
    self_id: int
    post_type: str
    wechat: WechatExtension = field(default_factory=WechatExtension)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @property
    def native_user_id(self) -> str | None:
        return self.wechat.user

    @property
    def native_group_id(self) -> str | None:
        if self.wechat.group:
            return self.wechat.group
        if self.wechat.thread_id and self.wechat.thread_id.endswith("@chatroom"):
            return self.wechat.thread_id
        return None

    @property
    def native_message_id(self) -> str | None:
        return self.wechat.message_id

    @property
    def native_server_id(self) -> str | None:
        return self.wechat.server_id

    @property
    def native_thread_id(self) -> str | None:
        return self.wechat.thread_id or self.native_group_id or self.native_user_id


@dataclass(frozen=True, slots=True)
class MessageEvent(EventBase):
    message_type: str = "private"
    sub_type: str = "friend"
    message_id: int = 0
    user_id: int = 0
    segments: tuple[MessageSegment, ...] = ()
    raw_message: str = ""
    font: int = 0
    sender: Sender = field(default_factory=lambda: Sender(user_id=0, nickname=""))
    group_id: int | None = None
    anonymous: Any = None

    @property
    def is_self_sent(self) -> bool:
        return self.post_type == "message_sent"

    @property
    def is_group(self) -> bool:
        return self.message_type == "group"

    @property
    def is_private(self) -> bool:
        return self.message_type == "private"

    @property
    def native_user_id(self) -> str | None:
        return self.wechat.user or self.sender.wechat.user

    @property
    def session_key(self) -> str | None:
        """Long-lived native conversation identifier (room ID for groups, wxid for private)."""
        if self.is_group:
            return self.native_group_id
        return self.native_user_id or self.wechat.thread_id

    @property
    def plain_text(self) -> str:
        return extract_plain_text(self.segments)

    @property
    def mentions(self) -> list[int | str]:
        return extract_mentions(self.segments)

    @property
    def reply_to_message_id(self) -> int | str | None:
        return extract_reply_id(self.segments)


@dataclass(frozen=True, slots=True)
class PrivateMessageEvent(MessageEvent):
    pass


@dataclass(frozen=True, slots=True)
class GroupMessageEvent(MessageEvent):
    group_id: int = 0


@dataclass(frozen=True, slots=True)
class NoticeEvent(EventBase):
    notice_type: str = ""
    user_id: int | None = None
    group_id: int | None = None


@dataclass(frozen=True, slots=True)
class FriendRecallNoticeEvent(NoticeEvent):
    user_id: int = 0
    message_id: int = 0


@dataclass(frozen=True, slots=True)
class GroupRecallNoticeEvent(NoticeEvent):
    group_id: int = 0
    user_id: int = 0
    operator_id: int = 0
    message_id: int = 0


@dataclass(frozen=True, slots=True)
class WechatSystemNoticeEvent(NoticeEvent):
    message_id: int = 0
    segments: tuple[MessageSegment, ...] = ()
    raw_message: str = ""


@dataclass(frozen=True, slots=True)
class GroupMemberChangeNoticeEvent(NoticeEvent):
    sub_type: str = ""
    group_id: int = 0
    user_id: int = 0
    operator_id: int = 0


@dataclass(frozen=True, slots=True)
class UnknownNoticeEvent(NoticeEvent):
    pass


@dataclass(frozen=True, slots=True)
class RequestEvent(EventBase):
    request_type: str = ""


@dataclass(frozen=True, slots=True)
class FriendRequestEvent(RequestEvent):
    user_id: int = 0
    comment: str = ""
    flag: str = ""


@dataclass(frozen=True, slots=True)
class UnknownRequestEvent(RequestEvent):
    pass


@dataclass(frozen=True, slots=True)
class OneBotStatus:
    online: bool
    good: bool
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_mapping(cls, raw: Any) -> OneBotStatus:
        if not isinstance(raw, Mapping):
            return cls(online=False, good=False)
        extra = {str(k): v for k, v in raw.items() if k not in ("online", "good")}
        return cls(
            online=bool(raw.get("online", False)),
            good=bool(raw.get("good", False)),
            extra=extra,
        )


@dataclass(frozen=True, slots=True)
class MetaEvent(EventBase):
    meta_event_type: str = ""


@dataclass(frozen=True, slots=True)
class LifecycleMetaEvent(MetaEvent):
    sub_type: str = ""


@dataclass(frozen=True, slots=True)
class HeartbeatMetaEvent(MetaEvent):
    status: OneBotStatus = field(default_factory=lambda: OneBotStatus(online=False, good=False))
    interval: int = 0


@dataclass(frozen=True, slots=True)
class UnknownMetaEvent(MetaEvent):
    pass


@dataclass(frozen=True, slots=True)
class UnknownEvent(EventBase):
    """Graceful fallback for unrecognized OneBot post_type values."""


OneBotEvent: TypeAlias = (
    PrivateMessageEvent
    | GroupMessageEvent
    | MessageEvent
    | FriendRecallNoticeEvent
    | GroupRecallNoticeEvent
    | WechatSystemNoticeEvent
    | GroupMemberChangeNoticeEvent
    | UnknownNoticeEvent
    | FriendRequestEvent
    | UnknownRequestEvent
    | LifecycleMetaEvent
    | HeartbeatMetaEvent
    | UnknownMetaEvent
    | UnknownEvent
)


def parse_event(raw: Mapping[str, Any]) -> OneBotEvent:
    """Parse an OneBot v11 JSON event payload into a typed event model.

    Unknown fields, notice/request/meta kinds, and post_types pass through cleanly.
    """
    raw_copy = dict(raw)
    time = _as_int(raw.get("time"))
    self_id = _as_int(raw.get("self_id"))
    post_type = str(raw.get("post_type") or "")
    wechat = WechatExtension.from_mapping(raw.get("wechat"))

    if post_type in ("message", "message_sent"):
        msg_type = str(raw.get("message_type") or "private")
        user_id = _as_int(raw.get("user_id"))
        sender = Sender.from_mapping(raw.get("sender"), fallback_user_id=user_id)
        segments = tuple(parse_message(raw.get("message")))
        raw_message = str(raw.get("raw_message") or "")
        font = _as_int(raw.get("font"))
        message_id = _as_int(raw.get("message_id"))
        sub_type = str(raw.get("sub_type") or ("normal" if msg_type == "group" else "friend"))
        if msg_type == "group":
            return GroupMessageEvent(
                time=time,
                self_id=self_id,
                post_type=post_type,
                wechat=wechat,
                raw=raw_copy,
                message_type=msg_type,
                sub_type=sub_type,
                message_id=message_id,
                user_id=user_id,
                segments=segments,
                raw_message=raw_message,
                font=font,
                sender=sender,
                group_id=_as_int(raw.get("group_id")),
                anonymous=raw.get("anonymous"),
            )
        return PrivateMessageEvent(
            time=time,
            self_id=self_id,
            post_type=post_type,
            wechat=wechat,
            raw=raw_copy,
            message_type=msg_type,
            sub_type=sub_type,
            message_id=message_id,
            user_id=user_id,
            segments=segments,
            raw_message=raw_message,
            font=font,
            sender=sender,
            group_id=_as_opt_int(raw.get("group_id")),
            anonymous=raw.get("anonymous"),
        )

    if post_type == "notice":
        notice_type = str(raw.get("notice_type") or "")
        if notice_type == "friend_recall":
            return FriendRecallNoticeEvent(
                time=time,
                self_id=self_id,
                post_type=post_type,
                wechat=wechat,
                raw=raw_copy,
                notice_type=notice_type,
                user_id=_as_int(raw.get("user_id")),
                message_id=_as_int(raw.get("message_id")),
            )
        if notice_type == "group_recall":
            return GroupRecallNoticeEvent(
                time=time,
                self_id=self_id,
                post_type=post_type,
                wechat=wechat,
                raw=raw_copy,
                notice_type=notice_type,
                group_id=_as_int(raw.get("group_id")),
                user_id=_as_int(raw.get("user_id")),
                operator_id=_as_int(raw.get("operator_id")),
                message_id=_as_int(raw.get("message_id")),
            )
        if notice_type in ("wechat_system", "wechat_official_message"):
            return WechatSystemNoticeEvent(
                time=time,
                self_id=self_id,
                post_type=post_type,
                wechat=wechat,
                raw=raw_copy,
                notice_type=notice_type,
                message_id=_as_int(raw.get("message_id")),
                segments=tuple(parse_message(raw.get("message"))),
                raw_message=str(raw.get("raw_message") or ""),
                user_id=_as_opt_int(raw.get("user_id")),
                group_id=_as_opt_int(raw.get("group_id")),
            )
        if notice_type in ("group_increase", "group_decrease"):
            return GroupMemberChangeNoticeEvent(
                time=time,
                self_id=self_id,
                post_type=post_type,
                wechat=wechat,
                raw=raw_copy,
                notice_type=notice_type,
                sub_type=str(raw.get("sub_type") or ""),
                group_id=_as_int(raw.get("group_id")),
                user_id=_as_int(raw.get("user_id")),
                operator_id=_as_int(raw.get("operator_id")),
            )
        return UnknownNoticeEvent(
            time=time,
            self_id=self_id,
            post_type=post_type,
            wechat=wechat,
            raw=raw_copy,
            notice_type=notice_type,
            user_id=_as_opt_int(raw.get("user_id")),
            group_id=_as_opt_int(raw.get("group_id")),
        )

    if post_type == "request":
        request_type = str(raw.get("request_type") or "")
        if request_type == "friend":
            return FriendRequestEvent(
                time=time,
                self_id=self_id,
                post_type=post_type,
                wechat=wechat,
                raw=raw_copy,
                request_type=request_type,
                user_id=_as_int(raw.get("user_id")),
                comment=str(raw.get("comment") or ""),
                flag=str(raw.get("flag") or ""),
            )
        return UnknownRequestEvent(
            time=time,
            self_id=self_id,
            post_type=post_type,
            wechat=wechat,
            raw=raw_copy,
            request_type=request_type,
        )

    if post_type == "meta_event":
        meta_type = str(raw.get("meta_event_type") or "")
        if meta_type == "lifecycle":
            return LifecycleMetaEvent(
                time=time,
                self_id=self_id,
                post_type=post_type,
                wechat=wechat,
                raw=raw_copy,
                meta_event_type=meta_type,
                sub_type=str(raw.get("sub_type") or ""),
            )
        if meta_type == "heartbeat":
            return HeartbeatMetaEvent(
                time=time,
                self_id=self_id,
                post_type=post_type,
                wechat=wechat,
                raw=raw_copy,
                meta_event_type=meta_type,
                status=OneBotStatus.from_mapping(raw.get("status")),
                interval=_as_int(raw.get("interval")),
            )
        return UnknownMetaEvent(
            time=time,
            self_id=self_id,
            post_type=post_type,
            wechat=wechat,
            raw=raw_copy,
            meta_event_type=meta_type,
        )

    return UnknownEvent(
        time=time,
        self_id=self_id,
        post_type=post_type,
        wechat=wechat,
        raw=raw_copy,
    )


# Action response and result DTOs (server/src/contract/onebot.ts)
@dataclass(frozen=True, slots=True)
class ActionResponse(Generic[T]):
    status: str
    retcode: int
    data: T
    message: str = ""
    wording: str = ""
    echo: Any = None

    @property
    def ok(self) -> bool:
        return self.status == "ok" and self.retcode == 0

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> ActionResponse[Any]:
        return cls(
            status=str(raw.get("status") or ""),
            retcode=_as_int(raw.get("retcode"), -1),
            data=raw.get("data"),
            message=str(raw.get("message") or ""),
            wording=str(raw.get("wording") or ""),
            echo=raw.get("echo"),
        )


@dataclass(frozen=True, slots=True)
class VersionInfo:
    app_name: str
    app_version: str
    protocol_version: str
    platform: str
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> VersionInfo:
        known = {"app_name", "app_version", "protocol_version", "platform"}
        return cls(
            app_name=str(raw.get("app_name") or ""),
            app_version=str(raw.get("app_version") or ""),
            protocol_version=str(raw.get("protocol_version") or ""),
            platform=str(raw.get("platform") or ""),
            extra={str(k): v for k, v in raw.items() if k not in known},
        )


@dataclass(frozen=True, slots=True)
class LoginInfo:
    user_id: int
    nickname: str
    wechat: WechatExtension = field(default_factory=WechatExtension)

    @property
    def native_user_id(self) -> str | None:
        return self.wechat.user

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> LoginInfo:
        return cls(
            user_id=_as_int(raw.get("user_id")),
            nickname=str(raw.get("nickname") or ""),
            wechat=WechatExtension.from_mapping(raw.get("wechat")),
        )


@dataclass(frozen=True, slots=True)
class FriendInfo:
    user_id: int
    nickname: str
    remark: str = ""
    wechat: WechatExtension = field(default_factory=WechatExtension)

    @property
    def native_user_id(self) -> str | None:
        return self.wechat.user

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> FriendInfo:
        return cls(
            user_id=_as_int(raw.get("user_id")),
            nickname=str(raw.get("nickname") or ""),
            remark=str(raw.get("remark") or ""),
            wechat=WechatExtension.from_mapping(raw.get("wechat")),
        )


@dataclass(frozen=True, slots=True)
class GroupInfo:
    group_id: int
    group_name: str
    member_count: int | None = None
    wechat: WechatExtension = field(default_factory=WechatExtension)

    @property
    def native_group_id(self) -> str | None:
        return self.wechat.group

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> GroupInfo:
        return cls(
            group_id=_as_int(raw.get("group_id")),
            group_name=str(raw.get("group_name") or ""),
            member_count=_as_opt_int(raw.get("member_count")),
            wechat=WechatExtension.from_mapping(raw.get("wechat")),
        )


@dataclass(frozen=True, slots=True)
class GroupMemberInfo:
    group_id: int
    user_id: int
    nickname: str
    card: str = ""
    role: str = "member"
    wechat: WechatExtension = field(default_factory=WechatExtension)

    @property
    def native_user_id(self) -> str | None:
        return self.wechat.user

    @property
    def native_group_id(self) -> str | None:
        return self.wechat.group

    @property
    def display_name(self) -> str:
        return self.card if self.card else self.nickname

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> GroupMemberInfo:
        return cls(
            group_id=_as_int(raw.get("group_id")),
            user_id=_as_int(raw.get("user_id")),
            nickname=str(raw.get("nickname") or ""),
            card=str(raw.get("card") or ""),
            role=str(raw.get("role") or "member"),
            wechat=WechatExtension.from_mapping(raw.get("wechat")),
        )


@dataclass(frozen=True, slots=True)
class MessageInfo:
    time: int
    message_type: str
    message_id: int
    sender: Sender
    segments: tuple[MessageSegment, ...]
    raw_message: str
    real_id: str | None = None
    group_id: int | None = None
    wechat: WechatExtension = field(default_factory=WechatExtension)

    @property
    def native_message_id(self) -> str | None:
        return self.wechat.message_id

    @property
    def native_server_id(self) -> str | None:
        return self.wechat.server_id

    @property
    def native_thread_id(self) -> str | None:
        return self.wechat.thread_id

    @property
    def plain_text(self) -> str:
        return extract_plain_text(self.segments)

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> MessageInfo:
        return cls(
            time=_as_int(raw.get("time")),
            message_type=str(raw.get("message_type") or "private"),
            message_id=_as_int(raw.get("message_id")),
            real_id=_as_str_id(raw.get("real_id")),
            sender=Sender.from_mapping(raw.get("sender")),
            segments=tuple(parse_message(raw.get("message"))),
            raw_message=str(raw.get("raw_message") or ""),
            group_id=_as_opt_int(raw.get("group_id")),
            wechat=WechatExtension.from_mapping(raw.get("wechat")),
        )


@dataclass(frozen=True, slots=True)
class MediaResult:
    file: str
    url: str
    file_size: int | None = None
    file_name: str | None = None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> MediaResult:
        return cls(
            file=str(raw.get("file") or ""),
            url=str(raw.get("url") or ""),
            file_size=_as_opt_int(raw.get("file_size")),
            file_name=_as_str_id(raw.get("file_name")),
        )


@dataclass(frozen=True, slots=True)
class RecordResult(MediaResult):
    base64: str = ""

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> RecordResult:
        return cls(
            file=str(raw.get("file") or ""),
            url=str(raw.get("url") or ""),
            file_size=_as_opt_int(raw.get("file_size")),
            file_name=_as_str_id(raw.get("file_name")),
            base64=str(raw.get("base64") or ""),
        )


@dataclass(frozen=True, slots=True)
class ResolvedId:
    id: int
    wechat_id: str
    kind: str
    name: str | None = None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> ResolvedId:
        return cls(
            id=_as_int(raw.get("id")),
            wechat_id=str(raw.get("wechat_id") or ""),
            kind=str(raw.get("kind") or ""),
            name=_as_str_id(raw.get("name")),
        )


@dataclass(frozen=True, slots=True)
class SendPartStatus:
    key: str
    state: str
    native_send_id: str | None = None
    job_id: str | None = None
    message_id: int | None = None
    error_code: str | None = None
    progress: float | None = None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> SendPartStatus:
        prog = raw.get("progress")
        progress = float(prog) if isinstance(prog, (int, float)) and not isinstance(prog, bool) else None
        return cls(
            key=str(raw.get("key") or ""),
            state=str(raw.get("state") or ""),
            native_send_id=_as_str_id(raw.get("native_send_id")),
            job_id=_as_str_id(raw.get("job_id")),
            message_id=_as_opt_int(raw.get("message_id")),
            error_code=_as_str_id(raw.get("error_code")),
            progress=progress,
        )


@dataclass(frozen=True, slots=True)
class SendStatusResult:
    idempotency_key: str
    state: str
    needs_review: bool
    parts: tuple[SendPartStatus, ...] = ()
    message_id: int | None = None

    @property
    def wechat_message_ids(self) -> tuple[int, ...]:
        ids = tuple(p.message_id for p in self.parts if p.message_id is not None)
        if ids:
            return ids
        if self.message_id is not None:
            return (self.message_id,)
        return ()

    @property
    def final_message_id(self) -> int | None:
        if self.parts:
            ids = [p.message_id for p in self.parts if p.message_id is not None]
            if ids:
                return ids[-1]
        return self.message_id

    @property
    def first_error_code(self) -> str | None:
        for p in self.parts:
            if p.error_code:
                return p.error_code
        return None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> SendStatusResult:
        raw_parts = raw.get("parts")
        parts: list[SendPartStatus] = []
        if isinstance(raw_parts, list):
            for item in raw_parts:
                if isinstance(item, Mapping):
                    parts.append(SendPartStatus.from_mapping(item))
        return cls(
            idempotency_key=str(raw.get("idempotency_key") or ""),
            state=str(raw.get("state") or ""),
            needs_review=bool(raw.get("needs_review", False)),
            parts=tuple(parts),
            message_id=_as_opt_int(raw.get("message_id")),
        )


@dataclass(frozen=True, slots=True)
class SendOutcome:
    """Result of a send_* call, distinguishing confirmed acceptance from uncertain 1504 states.

    Callers must never resend with a new idempotency_key when `is_uncertain` is True.
    """

    status: Literal["confirmed", "uncertain"]
    idempotency_key: str
    message_id: int | None = None
    wechat_message_ids: tuple[int, ...] = ()
    dropped_segments: tuple[str, ...] = ()
    needs_review: bool = False
    still_inflight: bool = False
    message: str = ""
    wording: str = ""
    send_status: SendStatusResult | None = None

    @property
    def is_confirmed(self) -> bool:
        return self.status == "confirmed"

    @property
    def is_uncertain(self) -> bool:
        return self.status == "uncertain"


@dataclass(frozen=True, slots=True)
class MediaCapabilities:
    image: bool = False
    record: bool = False
    video: bool = False
    file: bool = False
    upload_max_bytes: int = 0
    send_max_bytes: dict[str, int] = field(default_factory=dict)

    @classmethod
    def from_mapping(cls, raw: Any) -> MediaCapabilities:
        if not isinstance(raw, Mapping):
            return cls()
        raw_limits = raw.get("send_max_bytes")
        limits: dict[str, int] = {}
        if isinstance(raw_limits, Mapping):
            for k, v in raw_limits.items():
                parsed = _as_opt_int(v)
                if parsed is not None:
                    limits[str(k)] = parsed
        return cls(
            image=bool(raw.get("image", False)),
            record=bool(raw.get("record", False)),
            video=bool(raw.get("video", False)),
            file=bool(raw.get("file", False)),
            upload_max_bytes=_as_int(raw.get("upload_max_bytes"), 0),
            send_max_bytes=limits,
        )


@dataclass(frozen=True, slots=True)
class Capabilities:
    platform: str = EXPECTED_PLATFORM
    actions: tuple[str, ...] = ()
    segments: tuple[str, ...] = ()
    unsupported_actions: tuple[str, ...] = ()
    media: MediaCapabilities = field(default_factory=MediaCapabilities)
    extra: dict[str, Any] = field(default_factory=dict)

    def supports_action(self, action: str) -> bool:
        if action in self.unsupported_actions:
            return False
        return action in self.actions

    def supports_segment(self, segment_type: str) -> bool:
        return segment_type in self.segments

    def supports_media(self, kind: Literal["image", "record", "video", "file"] | str) -> bool:
        if kind == "image":
            return self.media.image
        if kind == "record":
            return self.media.record
        if kind == "video":
            return self.media.video
        if kind == "file":
            return self.media.file
        return False

    def max_send_bytes(self, kind: str) -> int | None:
        if kind in self.media.send_max_bytes:
            return self.media.send_max_bytes[kind]
        if self.media.upload_max_bytes > 0:
            return self.media.upload_max_bytes
        return None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> Capabilities:
        known = {"platform", "actions", "segments", "unsupported_actions", "media"}
        raw_actions = raw.get("actions")
        raw_segments = raw.get("segments")
        raw_unsupported = raw.get("unsupported_actions")
        return cls(
            platform=str(raw.get("platform") or EXPECTED_PLATFORM),
            actions=tuple(str(x) for x in raw_actions) if isinstance(raw_actions, list) else (),
            segments=tuple(str(x) for x in raw_segments) if isinstance(raw_segments, list) else (),
            unsupported_actions=(
                tuple(str(x) for x in raw_unsupported) if isinstance(raw_unsupported, list) else ()
            ),
            media=MediaCapabilities.from_mapping(raw.get("media")),
            extra={str(k): v for k, v in raw.items() if k not in known},
        )
