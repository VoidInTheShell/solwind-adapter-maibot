"""Independent WeChat duplex gateway; derived from MaiBot Team SnowLuma 1.1.13, GPL-3.0-or-later."""

from typing import Any, Dict, Optional

import asyncio

from maibot_sdk import MaiBotPlugin, MessageGateway, Tool
from maibot_sdk.types import ToolParameterInfo, ToolParamType
from ._vendor.wechat_onebot_client import WechatOneBotClient

from .adapter import GATEWAY, WechatAdapter
from .config import WechatSettings


class WechatAdapterPlugin(MaiBotPlugin):
    config_model = WechatSettings

    def __init__(self) -> None:
        super().__init__()
        self.client: Optional[WechatOneBotClient] = None
        self.adapter: Optional[WechatAdapter] = None
        self.monitor: Optional[asyncio.Task] = None

    async def on_load(self) -> None:
        settings = WechatSettings.model_validate(self.config.model_dump())
        if not settings.plugin.enabled:
            await self._sync_tools()
            return
        cfg = settings.client
        self.client = WechatOneBotClient.forward(
            cfg.url,
            access_token=cfg.access_token,
            namespace=f"maibot-wechat:{cfg.connection_id}",
            action_timeout=cfg.action_timeout,
        )
        self.adapter = WechatAdapter(self.client, self.ctx.gateway, self.ctx.logger, cfg)
        self.client.on_message(self.adapter.inbound)
        try:
            await self.client.start(wait_ready=False)
            await self.client.wait_until_ready(timeout=cfg.startup_timeout)
            await self.adapter.identify()
            await self._sync_tools()
        except BaseException:
            await self.client.close()
            raise
        self.monitor = asyncio.create_task(self._monitor_connection())

    async def _monitor_connection(self) -> None:
        generation = self.client.reconnect_count
        ready = True
        while True:
            await asyncio.sleep(0.5)
            if not self.client.is_ready and ready:
                ready = False
                self.adapter.account_id = ""
                await self._sync_tools()
                await self.ctx.gateway.update_state(gateway_name=GATEWAY, ready=False, platform="wechat")
            elif self.client.is_ready and (not ready or generation != self.client.reconnect_count):
                try:
                    await self.adapter.identify()
                    await self._sync_tools()
                    generation, ready = self.client.reconnect_count, True
                except Exception as exc:
                    self.ctx.logger.warning(f"WeChat route activation failed: {exc}")

    async def on_unload(self) -> None:
        if self.monitor:
            self.monitor.cancel()
            try:
                await self.monitor
            except asyncio.CancelledError:
                pass
            self.monitor = None
        if self.client:
            await self.client.close()
            self.client = None
        self.adapter = None
        await self._sync_tools()
        await self.ctx.gateway.update_state(gateway_name=GATEWAY, ready=False, platform="wechat")

    async def _sync_tools(self) -> None:
        enabled = self.client is not None and self.client.is_ready and self.adapter.supports("delete_msg")
        toggle = self.ctx.component.enable_component if enabled else self.ctx.component.disable_component
        await toggle("wechat_recall_message", "TOOL")

    @Tool(
        "wechat_recall_message",
        platforms="wechat",
        enabled=False,
        description="Recall a WeChat message when supported by the connected gateway",
        parameters=[
            ToolParameterInfo(
                name="message_id", param_type=ToolParamType.STRING, description="Message ID to recall", required=True
            )
        ],
    )
    async def recall_message(self, message_id: str = "", **kwargs: Any) -> Dict[str, Any]:
        if (
            self.adapter is None
            or self.client is None
            or not self.client.is_ready
            or not self.adapter.supports("delete_msg")
        ):
            return {"success": False, "error": "WeChat recall is unavailable"}
        try:
            numeric = (
                int(message_id)
                if message_id.isdecimal()
                else await self.client.resolve_to_numeric_id("message", message_id)
            )
            await self.client.delete_msg(numeric)
            return {"success": True}
        except Exception as exc:
            return {"success": False, "error": str(exc)}

    async def on_config_update(self, scope: str, config_data: Dict[str, Any], version: str) -> None:
        if scope == "self":
            WechatSettings.model_validate(config_data)
            await self.on_unload()
            self.set_plugin_config(config_data)
            await self.on_load()

    @MessageGateway(
        name=GATEWAY, route_type="duplex", platform="wechat", description="SolWind WeChat forward WebSocket gateway"
    )
    async def handle_wechat_gateway(
        self,
        message: Dict[str, Any],
        route: Optional[Dict[str, Any]] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        if self.adapter is None or self.client is None or not self.client.is_ready:
            return {"success": False, "error": "WeChat gateway is disconnected"}
        try:
            return await self.adapter.outbound(message, route or {})
        except Exception as exc:
            return {"success": False, "error": str(exc)}


def create_plugin() -> WechatAdapterPlugin:
    return WechatAdapterPlugin()
