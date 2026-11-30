"""OneBot v11 message segment builders, parsers, and CQ code codecs (onebot.ts)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
import re
from typing import Any, Literal, TypeAlias

_CQ_TAG_RE = re.compile(r"\[CQ:([a-zA-Z0-9_.-]+)((?:,[^,\]]*=[^\]]*)*)\]")


def escape_cq(text: str, *, escape_comma: bool = False) -> str:
    """Escape OneBot v11 CQ special characters."""
    escaped = text.replace("&", "&amp;").replace("[", "&#91;").replace("]", "&#93;")
    if escape_comma:
        escaped = escaped.replace(",", "&#44;")
    return escaped


def unescape_cq(text: str) -> str:
    """Unescape OneBot v11 CQ entities."""
    return (
        text.replace("&#91;", "[")
        .replace("&#93;", "]")
        .replace("&#44;", ",")
        .replace("&amp;", "&")
    )


def _clean_data(entries: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in entries.items() if v is not None}


@dataclass(frozen=True, slots=True)
class TextSegment:
    text: str
    type: Literal["text"] = field(default="text", init=False)

    def to_dict(self) -> dict[str, Any]:
        return {"type": "text", "data": {"text": self.text}}


@dataclass(frozen=True, slots=True)
class AtSegment:
    qq: int | str
    type: Literal["at"] = field(default="at", init=False)

    @property
    def is_all(self) -> bool:
        return str(self.qq) == "all"

    def to_dict(self) -> dict[str, Any]:
        return {"type": "at", "data": {"qq": self.qq}}


@dataclass(frozen=True, slots=True)
class ReplySegment:
    id: int | str
    type: Literal["reply"] = field(default="reply", init=False)

    def to_dict(self) -> dict[str, Any]:
        return {"type": "reply", "data": {"id": self.id}}


@dataclass(frozen=True, slots=True)
class ImageSegment:
    file: str
    url: str | None = None
    image_type: str | None = None
    sub_type: int | None = None
    cache: str | None = None
    proxy: str | None = None
    timeout: int | None = None
    image_quality: Literal["standard", "original"] | str | None = None
    type: Literal["image"] = field(default="image", init=False)

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": "image",
            "data": _clean_data(
                {
                    "file": self.file,
                    "url": self.url,
                    "type": self.image_type,
                    "sub_type": self.sub_type,
                    "cache": self.cache,
                    "proxy": self.proxy,
                    "timeout": self.timeout,
                    "image_quality": self.image_quality,
                }
            ),
        }


@dataclass(frozen=True, slots=True)
class RecordSegment:
    file: str
    url: str | None = None
    magic: str | None = None
    cache: str | None = None
    proxy: str | None = None
    timeout: int | None = None
    type: Literal["record"] = field(default="record", init=False)

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": "record",
            "data": _clean_data(
                {
                    "file": self.file,
                    "url": self.url,
                    "magic": self.magic,
                    "cache": self.cache,
                    "proxy": self.proxy,
                    "timeout": self.timeout,
                }
            ),
        }


@dataclass(frozen=True, slots=True)
class VideoSegment:
    file: str
    url: str | None = None
    cover: str | None = None
    name: str | None = None
    size: int | None = None
    type: Literal["video"] = field(default="video", init=False)

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": "video",
            "data": _clean_data(
                {
                    "file": self.file,
                    "url": self.url,
                    "cover": self.cover,
                    "name": self.name,
                    "size": self.size,
                }
            ),
        }


@dataclass(frozen=True, slots=True)
class FileSegment:
    file: str | None = None
    file_id: str | None = None
    name: str | None = None
    size: int | None = None
    url: str | None = None
    type: Literal["file"] = field(default="file", init=False)

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": "file",
            "data": _clean_data(
                {
                    "file": self.file,
                    "file_id": self.file_id,
                    "name": self.name,
                    "size": self.size,
                    "url": self.url,
                }
            ),
        }


@dataclass(frozen=True, slots=True)
class ShareSegment:
    url: str
    title: str
    content: str | None = None
    image: str | None = None
    type: Literal["share"] = field(default="share", init=False)

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": "share",
            "data": _clean_data(
                {
                    "url": self.url,
                    "title": self.title,
                    "content": self.content,
                    "image": self.image,
                }
            ),
        }


@dataclass(frozen=True, slots=True)
class LocationSegment:
    lat: float
    lon: float
    title: str | None = None
    content: str | None = None
    type: Literal["location"] = field(default="location", init=False)

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": "location",
            "data": _clean_data(
                {
                    "lat": self.lat,
                    "lon": self.lon,
                    "title": self.title,
                    "content": self.content,
                }
            ),
        }


@dataclass(frozen=True, slots=True)
class ForwardSegment:
    summary: str
    type: Literal["wechat_forward"] = field(default="wechat_forward", init=False)

    def to_dict(self) -> dict[str, Any]:
        return {"type": "wechat_forward", "data": {"summary": self.summary}}


@dataclass(frozen=True, slots=True)
class UnsupportedSegment:
    raw_type: int
    summary: str
    app_type: int | None = None
    type: Literal["wechat_unsupported"] = field(default="wechat_unsupported", init=False)

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"type": self.raw_type, "summary": self.summary}
        if self.app_type is not None:
            data["app_type"] = self.app_type
        return {"type": "wechat_unsupported", "data": data}


@dataclass(frozen=True, slots=True)
class UnknownSegment:
    """Graceful passthrough for unrecognized segment types."""

    type: str
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"type": self.type, "data": dict(self.data)}


MessageSegment: TypeAlias = (
    TextSegment
    | AtSegment
    | ReplySegment
    | ImageSegment
    | RecordSegment
    | VideoSegment
    | FileSegment
    | ShareSegment
    | LocationSegment
    | ForwardSegment
    | UnsupportedSegment
    | UnknownSegment
)

OutgoingMessageInput: TypeAlias = str | Sequence[MessageSegment | Mapping[str, Any]]


# Concise segment builders
def text_segment(text: str) -> TextSegment:
    return TextSegment(text=text)


def at_segment(qq: int | str) -> AtSegment:
    return AtSegment(qq=qq)


def at_all_segment() -> AtSegment:
    return AtSegment(qq="all")


def reply_segment(message_id: int | str) -> ReplySegment:
    return ReplySegment(id=message_id)


def image_segment(
    file: str,
    *,
    url: str | None = None,
    image_quality: Literal["standard", "original"] | str | None = None,
    sub_type: int | None = None,
    cache: str | None = None,
    proxy: str | None = None,
    timeout: int | None = None,
) -> ImageSegment:
    return ImageSegment(
        file=file,
        url=url,
        image_quality=image_quality,
        sub_type=sub_type,
        cache=cache,
        proxy=proxy,
        timeout=timeout,
    )


def record_segment(
    file: str,
    *,
    url: str | None = None,
    magic: str | None = None,
    cache: str | None = None,
    proxy: str | None = None,
    timeout: int | None = None,
) -> RecordSegment:
    return RecordSegment(
        file=file,
        url=url,
        magic=magic,
        cache=cache,
        proxy=proxy,
        timeout=timeout,
    )


def video_segment(
    file: str,
    *,
    url: str | None = None,
    cover: str | None = None,
    name: str | None = None,
    size: int | None = None,
) -> VideoSegment:
    return VideoSegment(file=file, url=url, cover=cover, name=name, size=size)


def file_segment(
    *,
    file: str | None = None,
    file_id: str | None = None,
    name: str | None = None,
    size: int | None = None,
    url: str | None = None,
) -> FileSegment:
    return FileSegment(file=file, file_id=file_id, name=name, size=size, url=url)


def share_segment(
    url: str,
    title: str,
    *,
    content: str | None = None,
    image: str | None = None,
) -> ShareSegment:
    return ShareSegment(url=url, title=title, content=content, image=image)


def _opt_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        return int(value.strip())
    return None


def _opt_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def _opt_str(value: Any) -> str | None:
    if value is None:
        return None
    return str(value)


def _id_or_str(value: Any) -> int | str:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.isdigit():
            return int(stripped)
        return value
    return str(value) if value is not None else ""


def parse_segment(raw: MessageSegment | Mapping[str, Any]) -> MessageSegment:
    """Parse a single OneBot v11 segment mapping into a typed dataclass.

    Unknown segment kinds or extra fields degrade gracefully rather than raising.
    """
    if isinstance(
        raw,
        (
            TextSegment,
            AtSegment,
            ReplySegment,
            ImageSegment,
            RecordSegment,
            VideoSegment,
            FileSegment,
            ShareSegment,
            LocationSegment,
            ForwardSegment,
            UnsupportedSegment,
            UnknownSegment,
        ),
    ):
        return raw

    seg_type = str(raw.get("type", ""))
    raw_data = raw.get("data")
    data: Mapping[str, Any] = raw_data if isinstance(raw_data, Mapping) else {}

    if seg_type == "text":
        return TextSegment(text=str(data.get("text", "")))
    if seg_type == "at":
        return AtSegment(qq=_id_or_str(data.get("qq", "")))
    if seg_type == "reply":
        return ReplySegment(id=_id_or_str(data.get("id", "")))
    if seg_type == "image":
        return ImageSegment(
            file=str(data.get("file", "")),
            url=_opt_str(data.get("url")),
            image_type=_opt_str(data.get("type")),
            sub_type=_opt_int(data.get("sub_type")),
            cache=_opt_str(data.get("cache")),
            proxy=_opt_str(data.get("proxy")),
            timeout=_opt_int(data.get("timeout")),
            image_quality=_opt_str(data.get("image_quality")),
        )
    if seg_type == "record":
        return RecordSegment(
            file=str(data.get("file", "")),
            url=_opt_str(data.get("url")),
            magic=_opt_str(data.get("magic")),
            cache=_opt_str(data.get("cache")),
            proxy=_opt_str(data.get("proxy")),
            timeout=_opt_int(data.get("timeout")),
        )
    if seg_type == "video":
        return VideoSegment(
            file=str(data.get("file", "")),
            url=_opt_str(data.get("url")),
            cover=_opt_str(data.get("cover")),
            name=_opt_str(data.get("name")),
            size=_opt_int(data.get("size")),
        )
    if seg_type == "file":
        return FileSegment(
            file=_opt_str(data.get("file")),
            file_id=_opt_str(data.get("file_id")),
            name=_opt_str(data.get("name")),
            size=_opt_int(data.get("size")),
            url=_opt_str(data.get("url")),
        )
    if seg_type == "share":
        return ShareSegment(
            url=str(data.get("url", "")),
            title=str(data.get("title", "")),
            content=_opt_str(data.get("content")),
            image=_opt_str(data.get("image")),
        )
    if seg_type == "location":
        lat = _opt_float(data.get("lat"))
        lon = _opt_float(data.get("lon"))
        if lat is not None and lon is not None:
            return LocationSegment(
                lat=lat,
                lon=lon,
                title=_opt_str(data.get("title")),
                content=_opt_str(data.get("content")),
            )
    if seg_type == "wechat_forward":
        return ForwardSegment(summary=str(data.get("summary", "")))
    if seg_type == "wechat_unsupported":
        return UnsupportedSegment(
            raw_type=_opt_int(data.get("type")) or 0,
            app_type=_opt_int(data.get("app_type")),
            summary=str(data.get("summary", "")),
        )
    return UnknownSegment(type=seg_type, data=dict(data))


def parse_cq_string(cq_message: str) -> list[MessageSegment]:
    """Parse an OneBot v11 CQ-formatted string into typed segments."""
    if not cq_message:
        return []
    segments: list[MessageSegment] = []
    cursor = 0
    for match in _CQ_TAG_RE.finditer(cq_message):
        start, end = match.span()
        if start > cursor:
            segments.append(TextSegment(text=unescape_cq(cq_message[cursor:start])))
        seg_type = match.group(1)
        params_blob = match.group(2)
        data: dict[str, Any] = {}
        if params_blob:
            for item in params_blob.lstrip(",").split(","):
                if "=" in item:
                    key, val = item.split("=", 1)
                    data[key] = unescape_cq(val)
        segments.append(parse_segment({"type": seg_type, "data": data}))
        cursor = end
    if cursor < len(cq_message):
        segments.append(TextSegment(text=unescape_cq(cq_message[cursor:])))
    return segments


def parse_message(content: Any) -> list[MessageSegment]:
    """Parse OneBot message content (array of segments or CQ string) into typed segments."""
    if isinstance(content, str):
        return parse_cq_string(content)
    if isinstance(content, Sequence):
        result: list[MessageSegment] = []
        for item in content:
            if isinstance(item, Mapping) or hasattr(item, "to_dict"):
                result.append(parse_segment(item))  # type: ignore[arg-type]
        return result
    return []


def serialize_message(message: OutgoingMessageInput) -> str | list[dict[str, Any]]:
    """Convert outgoing message input into JSON-ready OneBot wire format."""
    if isinstance(message, str):
        return message
    wire: list[dict[str, Any]] = []
    for item in message:
        if isinstance(item, Mapping):
            wire.append({"type": str(item["type"]), "data": dict(item.get("data") or {})})
        else:
            wire.append(item.to_dict())
    return wire


def format_cq_message(segments: Sequence[MessageSegment | Mapping[str, Any]]) -> str:
    """Format a sequence of segments as an OneBot v11 CQ string."""
    parts: list[str] = []
    for raw in segments:
        seg = parse_segment(raw)
        if isinstance(seg, TextSegment):
            parts.append(escape_cq(seg.text))
            continue
        payload = seg.to_dict()
        data = payload.get("data") or {}
        if not data:
            parts.append(f"[CQ:{payload['type']}]")
        else:
            kv = ",".join(
                f"{k}={escape_cq(str(v), escape_comma=True)}"
                for k, v in data.items()
                if v is not None
            )
            parts.append(f"[CQ:{payload['type']},{kv}]")
    return "".join(parts)


def extract_plain_text(segments: Sequence[MessageSegment]) -> str:
    """Concatenate text segments in order."""
    return "".join(seg.text for seg in segments if isinstance(seg, TextSegment))


def extract_mentions(segments: Sequence[MessageSegment]) -> list[int | str]:
    """Return ordered @mention targets from segments."""
    return [seg.qq for seg in segments if isinstance(seg, AtSegment)]


def extract_reply_id(segments: Sequence[MessageSegment]) -> int | str | None:
    """Return the referenced message ID if a reply segment is present."""
    for seg in segments:
        if isinstance(seg, ReplySegment):
            return seg.id
    return None
