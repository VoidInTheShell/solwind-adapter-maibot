"""SnowLuma 1.1.13 Host message shape and callbacks, adapted for native WeChat identities.

Copyright MaiBot Team and contributors; modifications GPL-3.0-or-later.
The shared client owns transport, reconnect identity cache and send reconciliation.
"""

from typing import Any, Dict, List, Mapping

import base64
import hashlib

from ._vendor.wechat_onebot_client import MessageEvent, WechatOneBotClient, derive_idempotency_key

from .upstream_text import WechatInboundTextMixin


GATEWAY = "wechat_gateway"


class WechatAdapter(WechatInboundTextMixin):
    def __init__(self, client: WechatOneBotClient, gateway: Any, logger: Any, settings: Any) -> None:
        self.client = client
        self.gateway = gateway
        self.logger = logger
        self.settings = settings
        self.account_id = ""

    def supports(self, action: str) -> bool:
        caps = self.client.capabilities
        return caps is not None and caps.supports_action(action)

    async def identify(self) -> None:
        login = await self.client.get_login_info()
        self.account_id = login.native_user_id or ""
        if not self.account_id:
            raise ValueError("Login response has no native WeChat account ID")
        accepted = await self.gateway.update_state(
            gateway_name=GATEWAY,
            ready=True,
            platform="wechat",
            account_id=self.account_id,
            scope=self.settings.connection_id,
            metadata={"protocol": self.client.app_name},
        )
        if not accepted:
            raise ValueError("Host refused WeChat gateway route activation")

    async def native(self, kind: str, numeric: Any) -> str:
        return await self.client.resolve_to_native_id(kind, int(numeric))

    async def binary_segment(self, kind: str, data: Mapping[str, Any]) -> Dict[str, Any]:
        if kind == "record":
            media = await self.client.get_record(str(data["file"]), out_format=self.settings.voice_format)
            binary = (
                base64.b64decode(media.base64, validate=True)
                if media.base64
                else (await self.client.download_media(media)).data
            )
        else:
            media = await self.client.get_image(str(data["file"]))
            binary = (await self.client.download_media(media)).data
        return {
            "type": "voice" if kind == "record" else "image",
            "data": "",
            "hash": hashlib.sha256(binary).hexdigest(),
            "binary_data_base64": self._encode_binary(binary),
        }

    async def inbound(self, event: MessageEvent) -> None:
        # Never manufacture persistent identities from numeric IDs.
        user = event.native_user_id
        group = event.native_group_id if event.message_type == "group" else None
        if not user or (event.message_type == "group" and not group):
            self.logger.warning("Skipping event without native user/room identity")
            return
        if not self.account_id:
            await self.identify()
        if user == self.account_id:
            return
        segments: List[Dict[str, Any]] = []
        mentioned = False
        for segment in event.segments:
            wire = segment.to_dict()
            kind, data = wire["type"], wire["data"]
            try:
                if kind == "text":
                    segments.append({"type": "text", "data": data["text"]})
                elif kind == "at":
                    native = "all" if str(data["qq"]) == "all" else await self.native("user", data["qq"])
                    segments.append(
                        {
                            "type": "at",
                            "data": {
                                "target_user_id": native,
                                "target_user_nickname": native,
                                "target_user_cardname": None,
                            },
                        }
                    )
                    mentioned = mentioned or native in {self.account_id, "all"}
                elif kind == "reply":
                    detail = await self.client.get_msg(int(data["id"]))
                    segments.append(
                        {
                            "type": "reply",
                            "data": {
                                "target_message_id": str(data["id"]),
                                "target_message_content": detail.raw_message,
                                "target_message_sender_id": detail.sender.native_user_id,
                                "target_message_sender_nickname": detail.sender.nickname,
                                "target_message_sender_cardname": detail.sender.card,
                            },
                        }
                    )
                elif kind in {"image", "record"}:
                    segments.append(await self.binary_segment(kind, data))
                else:
                    self.logger.warning(f"Skipping unsupported inbound segment: {kind}")
            except Exception as exc:
                self.logger.warning(f"Skipping inbound {kind} segment: {exc}")
        if not segments:
            return
        info: Dict[str, Any] = {
            "user_info": {"user_id": user, "user_nickname": event.sender.nickname, "user_cardname": event.sender.card},
            "additional_config": {
                "platform_io_target_group_id" if group else "platform_io_target_user_id": group or user
            },
        }
        if group:
            name = group
            try:
                name = (await self.client.get_group_info(event.group_id)).group_name
            except Exception as exc:
                self.logger.warning(f"Group name lookup failed: {exc}")
            info["group_info"] = {"group_id": group, "group_name": name}
        plain = self.build_plain_text(segments)
        message_id = str(event.message_id)
        message = {
            "message_id": message_id,
            "timestamp": str(float(event.time)),
            "platform": "wechat",
            "account_id": self.account_id,
            "scope": self.settings.connection_id,
            "message_info": info,
            "raw_message": segments,
            "is_mentioned": mentioned,
            "is_at": mentioned,
            "is_emoji": False,
            "is_picture": any(s["type"] == "image" for s in segments),
            "is_command": plain.startswith("/"),
            "is_notify": False,
            "session_id": "",
            "processed_plain_text": plain,
            "display_message": plain,
        }
        await self.gateway.route_message(
            gateway_name=GATEWAY, message=message, external_message_id=message_id, dedupe_key=message_id
        )

    async def outbound(self, message: Dict[str, Any], route: Dict[str, Any]) -> Dict[str, Any]:
        internal_id = str(message.get("message_id") or "")
        info = message.get("message_info", {})
        extra = info.get("additional_config", {})
        group = (
            (info.get("group_info") or {}).get("group_id")
            or extra.get("platform_io_target_group_id")
            or route.get("group_id")
            or route.get("target_group_id")
        )
        user = (
            extra.get("platform_io_target_user_id")
            or extra.get("target_user_id")
            or route.get("user_id")
            or route.get("target_user_id")
        )
        target = group or user
        if not target or str(target).isdecimal():
            raise ValueError("Outbound target must be a native WeChat identity")
        action = "send_group_msg" if group else "send_private_msg"
        segments = []
        for item in message.get("raw_message", []):
            kind, value = item["type"], item.get("data")
            wire_kind = {"imageurl": "image", "emoji": "image", "voice": "record", "voiceurl": "record"}.get(kind, kind)
            if wire_kind not in {"text", "at", "reply", "image", "record"}:
                self.logger.warning(f"Skipping unsupported outbound segment: {kind}")
                continue
            try:
                if wire_kind == "text":
                    data = {"text": str(value)}
                elif wire_kind == "at":
                    native = value["target_user_id"] if isinstance(value, Mapping) else str(value)
                    data = {"qq": "all" if native == "all" else await self.client.resolve_to_numeric_id("user", native)}
                elif wire_kind == "reply":
                    reply_id = (
                        str(value.get("target_message_id") or "") if isinstance(value, Mapping) else str(value or "")
                    )
                    if not reply_id or reply_id == "0":
                        continue
                    data = {
                        "id": int(reply_id)
                        if reply_id.isdecimal()
                        else await self.client.resolve_to_numeric_id("message", reply_id)
                    }
                else:
                    encoded = item.get("binary_data_base64")
                    reference = value.get("file") or value.get("url") if isinstance(value, Mapping) else value
                    if not encoded and not reference:
                        raise ValueError("Media segment has no bytes or reference")
                    data = {"file": f"base64://{encoded}" if encoded else reference}
                segments.append({"type": wire_kind, "data": data})
            except (ValueError, KeyError, TypeError) as exc:
                self.logger.warning(f"Skipping outbound {kind} segment: {exc}")
        if not segments:
            raise ValueError("Message has no supported segments")
        # Namespace includes native account/scope. The Host ID survives caller retries;
        # numeric mapping changes never affect the library's derived send key.
        request_id = f"{self.account_id}:{self.settings.connection_id}:{internal_id}"
        send = self.client.send_to_native_group if group else self.client.send_to_native_user
        # Without a Host ID, leave key generation to the client's per-invocation fallback.
        key = (
            derive_idempotency_key(request_id=request_id, namespace="maibot-wechat", target=str(target))
            if internal_id
            else None
        )
        outcome = await send(str(target), segments, idempotency_key=key)
        if not outcome.is_confirmed:
            return {
                "success": False,
                "error": "Send outcome uncertain; do not resend with a new key",
                "metadata": {
                    "idempotency_key": outcome.idempotency_key,
                    "needs_review": outcome.needs_review,
                    "still_inflight": outcome.still_inflight,
                },
            }
        external_id = str(outcome.message_id) if outcome.message_id is not None else None
        callbacks = []
        if internal_id and external_id and external_id != internal_id:
            callbacks.append(
                {
                    "name": "message_id_echo",
                    "payload": {"content": {"type": "echo", "echo": internal_id, "actual_id": external_id}},
                }
            )
        return {
            "success": True,
            "external_message_id": external_id,
            "metadata": {"action": action, "idempotency_key": outcome.idempotency_key, "adapter_callbacks": callbacks},
        }
