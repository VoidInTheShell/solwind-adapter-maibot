"""Deterministic idempotency key derivation for OneBot send requests."""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from typing import Any

from .segments import OutgoingMessageInput, serialize_message

_SAFE_NAMESPACE_RE = re.compile(r"[^A-Za-z0-9_.-]+")


def _normalize_namespace(namespace: str) -> str:
    cleaned = _SAFE_NAMESPACE_RE.sub("-", namespace.strip()).strip("-")
    if not cleaned:
        return "wechat"
    return cleaned[:32]


def derive_idempotency_key(
    *,
    request_id: str,
    namespace: str = "wechat",
    target: str | int | None = None,
    message: OutgoingMessageInput | None = None,
    step: int | str | None = None,
) -> str:
    """Derive a stable, deterministic idempotency key from a caller's business request.

    Calling this function again with the same inputs (for example on retry or across
    process restarts) always produces the exact same printable-ASCII key.
    """
    if not isinstance(request_id, str) or not request_id.strip():
        raise ValueError("request_id must be a non-empty string")

    safe_ns = _normalize_namespace(namespace)
    canonical_payload: dict[str, Any] = {
        "ns": safe_ns,
        "req": request_id,
    }
    if target is not None:
        canonical_payload["target"] = str(target)
    if step is not None:
        canonical_payload["step"] = str(step)
    if message is not None:
        canonical_payload["msg"] = serialize_message(message)

    encoded = json.dumps(
        canonical_payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    digest = hashlib.sha256(encoded).hexdigest()[:40]
    return f"{safe_ns}:{digest}"


def new_fallback_idempotency_key(namespace: str = "wechat") -> str:
    """Generate a single-request key when the caller did not supply request_id or idempotency_key.

    Generated once before the initial send so transient 1503 retries reuse the same key.
    """
    safe_ns = _normalize_namespace(namespace)
    return f"{safe_ns}:{uuid.uuid4().hex}"
