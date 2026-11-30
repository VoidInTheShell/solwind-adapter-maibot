"""Media download helper for OneBot url / file / base64 results and segments."""

from __future__ import annotations

import asyncio
import base64
import binascii
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from email.message import Message as EmailMessage
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import httpx

from .errors import (
    MediaDownloadError,
    MediaExpiredError,
    MediaNotReadyError,
    MediaTooLargeError,
)
from .models import MediaResult, RecordResult
from .segments import FileSegment, ImageSegment, RecordSegment, VideoSegment

MediaSource = (
    str
    | MediaResult
    | RecordResult
    | ImageSegment
    | RecordSegment
    | VideoSegment
    | FileSegment
)

_EXPIRED_CODE_MARKERS = (
    "expired",
    "token_expired",
    "media_expired",
    "media_token_expired",
    "url_expired",
)
_NOT_READY_CODE_MARKERS = (
    "not_ready",
    "media_not_ready",
    "pending",
    "downloading",
    "transfer_in_progress",
    "media_queue_full",
    "queue_full",
)


@dataclass(frozen=True, slots=True)
class DownloadedMedia:
    data: bytes
    content_type: str | None = None
    file_name: str | None = None
    source: str | None = None

    @property
    def size(self) -> int:
        return len(self.data)


@dataclass(frozen=True, slots=True)
class MediaDownloadOptions:
    timeout: float = 30.0
    max_bytes: int | None = None
    allow_local_files: bool = False
    allowed_local_dirs: tuple[Path, ...] = ()
    prefer_inline_base64: bool = True
    retry_not_ready: int = 0
    retry_not_ready_delay: float = 0.5
    trust_env: bool = False


def _filename_from_content_disposition(header_value: str | None) -> str | None:
    if not header_value:
        return None
    msg = EmailMessage()
    msg["Content-Disposition"] = header_value
    filename = msg.get_filename()
    return filename if filename else None


def _extract_error_details(body: bytes) -> tuple[str | None, str | None]:
    if not body:
        return None, None
    try:
        import json

        parsed = json.loads(body.decode("utf-8", errors="replace"))
    except Exception:
        return None, None
    if not isinstance(parsed, Mapping):
        return None, None
    nested = parsed.get("error")
    if isinstance(nested, Mapping):
        code = nested.get("code")
        wording = nested.get("wording") or nested.get("message")
        return (str(code) if code is not None else None, str(wording) if wording is not None else None)
    code = parsed.get("code") or parsed.get("wording")
    wording = parsed.get("message") or parsed.get("wording")
    return (str(code) if code is not None else None, str(wording) if wording is not None else None)


def _classify_http_media_error(
    status_code: int,
    body: bytes,
    url: str,
) -> MediaDownloadError:
    code, wording = _extract_error_details(body)
    lowered_code = (code or "").lower()
    detail = wording or code or f"HTTP {status_code}"

    if status_code == 410 or any(marker in lowered_code for marker in _EXPIRED_CODE_MARKERS):
        return MediaExpiredError(
            f"Media URL expired ({status_code}): {detail}",
            status_code=status_code,
            error_code=code,
            wording=wording,
            source=url,
        )

    if status_code in (202, 425, 503) or any(
        marker in lowered_code for marker in _NOT_READY_CODE_MARKERS
    ):
        return MediaNotReadyError(
            f"Media is not ready yet ({status_code}): {detail}",
            status_code=status_code,
            error_code=code,
            wording=wording,
            source=url,
        )

    return MediaDownloadError(
        f"Media download failed ({status_code}): {detail}",
        status_code=status_code,
        error_code=code,
        wording=wording,
        source=url,
    )


def _decode_base64_payload(encoded: str, *, max_bytes: int | None, source: str) -> bytes:
    try:
        raw = base64.b64decode(encoded, validate=False)
    except (binascii.Error, ValueError) as exc:
        raise MediaDownloadError(
            f"Invalid base64 media payload: {exc}",
            source=source,
        ) from exc
    if max_bytes is not None and len(raw) > max_bytes:
        raise MediaTooLargeError(
            f"Decoded base64 media ({len(raw)} bytes) exceeds max_bytes ({max_bytes})",
            source=source,
        )
    return raw


def _read_local_file(
    path_or_uri: str,
    *,
    options: MediaDownloadOptions,
    fallback_name: str | None,
) -> DownloadedMedia:
    if not options.allow_local_files:
        raise MediaDownloadError(
            "Local file media reading is disabled (set allow_local_files=True to allow)",
            source=path_or_uri,
        )

    if path_or_uri.startswith("file://"):
        parsed = urlparse(path_or_uri)
        if parsed.netloc and parsed.netloc not in ("localhost", ""):
            raise MediaDownloadError(
                f"Unsupported remote file URI host {parsed.netloc!r}",
                source=path_or_uri,
            )
        local_path = Path(unquote(parsed.path))
    else:
        local_path = Path(path_or_uri)

    try:
        resolved = local_path.resolve(strict=True)
    except OSError as exc:
        raise MediaDownloadError(
            f"Local media file not accessible: {exc}",
            source=path_or_uri,
        ) from exc

    if options.allowed_local_dirs:
        allowed_roots = [root.resolve() for root in options.allowed_local_dirs]
        if not any(resolved.is_relative_to(root) for root in allowed_roots):
            raise MediaDownloadError(
                f"Local media file {resolved.name!r} is outside allowed_local_dirs",
                source=path_or_uri,
            )

    try:
        stat = resolved.stat()
    except OSError as exc:
        raise MediaDownloadError(f"Cannot stat media file: {exc}", source=path_or_uri) from exc

    if options.max_bytes is not None and stat.st_size > options.max_bytes:
        raise MediaTooLargeError(
            f"Local media file ({stat.st_size} bytes) exceeds max_bytes ({options.max_bytes})",
            source=path_or_uri,
        )

    data = resolved.read_bytes()
    if options.max_bytes is not None and len(data) > options.max_bytes:
        raise MediaTooLargeError(
            f"Local media file ({len(data)} bytes) exceeds max_bytes ({options.max_bytes})",
            source=path_or_uri,
        )

    return DownloadedMedia(
        data=data,
        content_type=None,
        file_name=fallback_name or resolved.name,
        source=path_or_uri,
    )


def _select_candidate_ref(
    source: MediaSource,
    *,
    prefer_inline_base64: bool,
) -> tuple[str | None, str | None, str | None]:
    """Return (inline_base64, ref, fallback_filename)."""
    if isinstance(source, str):
        return None, source, None

    if isinstance(source, RecordResult):
        if prefer_inline_base64 and source.base64:
            return source.base64, source.url or source.file or None, source.file_name
        if source.url:
            return source.base64 or None, source.url, source.file_name
        if source.base64:
            return source.base64, None, source.file_name
        return None, source.file or None, source.file_name

    if isinstance(source, MediaResult):
        return None, source.url or source.file or None, source.file_name

    if isinstance(source, (ImageSegment, RecordSegment)):
        return None, source.url or source.file or None, None

    if isinstance(source, VideoSegment):
        return None, source.url or source.file or None, source.name

    if isinstance(source, FileSegment):
        ref: str | None = None
        if source.url:
            ref = source.url
        elif source.file and (
            source.file.startswith(("http://", "https://", "base64://", "file://", "/"))
        ):
            ref = source.file
        return None, ref, source.name

    return None, None, None


async def _download_http_once(
    client: httpx.AsyncClient,
    url: str,
    *,
    options: MediaDownloadOptions,
    fallback_name: str | None,
) -> DownloadedMedia:
    try:
        async with client.stream("GET", url, timeout=options.timeout) as response:
            if response.status_code not in (200, 206):
                error_body = await response.aread()
                raise _classify_http_media_error(response.status_code, error_body, url)

            content_length_hdr = response.headers.get("Content-Length")
            if content_length_hdr and content_length_hdr.isdigit() and options.max_bytes is not None:
                declared = int(content_length_hdr)
                if declared > options.max_bytes:
                    raise MediaTooLargeError(
                        f"Media Content-Length ({declared} bytes) exceeds max_bytes ({options.max_bytes})",
                        status_code=response.status_code,
                        source=url,
                    )

            chunks: list[bytes] = []
            total = 0
            async for chunk in response.aiter_bytes():
                total += len(chunk)
                if options.max_bytes is not None and total > options.max_bytes:
                    raise MediaTooLargeError(
                        f"Streamed media exceeded max_bytes ({options.max_bytes})",
                        status_code=response.status_code,
                        source=url,
                    )
                chunks.append(chunk)

            content_type = response.headers.get("Content-Type")
            cd_name = _filename_from_content_disposition(
                response.headers.get("Content-Disposition")
            )
            url_name = Path(unquote(urlparse(url).path)).name or None
            return DownloadedMedia(
                data=b"".join(chunks),
                content_type=content_type,
                file_name=cd_name or fallback_name or url_name,
                source=url,
            )
    except MediaDownloadError:
        raise
    except httpx.HTTPError as exc:
        raise MediaDownloadError(
            f"HTTP transport error while downloading media: {exc}",
            source=url,
        ) from exc


async def download_media(
    source: MediaSource,
    *,
    options: MediaDownloadOptions | None = None,
    http_client: httpx.AsyncClient | None = None,
    resolve_url: Callable[[], Awaitable[str | MediaResult | RecordResult]] | None = None,
    refresh_url: Callable[[], Awaitable[str | MediaResult | RecordResult]] | None = None,
    allowed_local_dirs: Sequence[Path | str] | None = None,
) -> DownloadedMedia:
    """Download or decode OneBot media from a URL, MediaResult/RecordResult, or segment.

    Handles:
    - Inline `RecordResult.base64` or `base64://...` URIs
    - SolWind `/media/<token>` HTTP(S) URLs with `max_bytes` streaming enforcement
    - Structured expired (`MediaExpiredError`) vs not-ready (`MediaNotReadyError`) errors
    - Optional `resolve_url` when a segment (e.g. `FileSegment` with only `file_id`) has no URL
    - Optional single `refresh_url` retry when a proxy token has expired
    - Local `file://` or filesystem paths when `options.allow_local_files=True`
    """
    opts = options or MediaDownloadOptions()
    if allowed_local_dirs is not None:
        opts = MediaDownloadOptions(
            timeout=opts.timeout,
            max_bytes=opts.max_bytes,
            allow_local_files=True,
            allowed_local_dirs=tuple(Path(p) for p in allowed_local_dirs),
            prefer_inline_base64=opts.prefer_inline_base64,
            retry_not_ready=opts.retry_not_ready,
            retry_not_ready_delay=opts.retry_not_ready_delay,
            trust_env=opts.trust_env,
        )

    inline_b64, ref, fallback_name = _select_candidate_ref(
        source, prefer_inline_base64=opts.prefer_inline_base64
    )

    if inline_b64 is not None and (opts.prefer_inline_base64 or not ref):
        data = _decode_base64_payload(
            inline_b64, max_bytes=opts.max_bytes, source="inline:base64"
        )
        return DownloadedMedia(
            data=data,
            content_type=None,
            file_name=fallback_name,
            source="inline:base64",
        )

    if not ref and resolve_url is not None:
        resolved_target = await resolve_url()
        inline_b64, ref, resolved_name = _select_candidate_ref(
            resolved_target, prefer_inline_base64=opts.prefer_inline_base64
        )
        fallback_name = fallback_name or resolved_name
        if inline_b64 is not None and (opts.prefer_inline_base64 or not ref):
            data = _decode_base64_payload(
                inline_b64, max_bytes=opts.max_bytes, source="inline:base64"
            )
            return DownloadedMedia(
                data=data,
                content_type=None,
                file_name=fallback_name,
                source="inline:base64",
            )

    if not ref:
        raise MediaDownloadError("Media source has no URL, base64 payload, or file reference")

    if ref.startswith("base64://"):
        data = _decode_base64_payload(
            ref[len("base64://") :], max_bytes=opts.max_bytes, source="base64://"
        )
        return DownloadedMedia(
            data=data,
            content_type=None,
            file_name=fallback_name,
            source="base64://",
        )

    if ref.startswith(("http://", "https://")):
        owns_client = http_client is None
        client = http_client or httpx.AsyncClient(
            follow_redirects=False,
            trust_env=opts.trust_env,
        )
        try:
            current_url = ref
            refreshed = False
            not_ready_attempts = 0
            while True:
                try:
                    return await _download_http_once(
                        client,
                        current_url,
                        options=opts,
                        fallback_name=fallback_name,
                    )
                except MediaExpiredError:
                    if refresh_url is None or refreshed:
                        raise
                    refreshed = True
                    refreshed_target = await refresh_url()
                    new_b64, new_ref, new_name = _select_candidate_ref(
                        refreshed_target,
                        prefer_inline_base64=opts.prefer_inline_base64,
                    )
                    fallback_name = fallback_name or new_name
                    if new_b64 is not None and (opts.prefer_inline_base64 or not new_ref):
                        data = _decode_base64_payload(
                            new_b64, max_bytes=opts.max_bytes, source="inline:base64"
                        )
                        return DownloadedMedia(
                            data=data,
                            content_type=None,
                            file_name=fallback_name,
                            source="inline:base64",
                        )
                    if not new_ref or not new_ref.startswith(("http://", "https://")):
                        raise
                    current_url = new_ref
                except MediaNotReadyError:
                    if not_ready_attempts >= opts.retry_not_ready:
                        raise
                    not_ready_attempts += 1
                    await asyncio.sleep(opts.retry_not_ready_delay)
        finally:
            if owns_client:
                await client.aclose()

    return _read_local_file(ref, options=opts, fallback_name=fallback_name)
