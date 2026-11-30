"""Fake in-process OneBot gateway only; no real account or messages."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import asyncio
import base64
import json
import logging

import httpx
import pytest
from websockets.asyncio.server import serve
from plugins.wechat_adapter._vendor.wechat_onebot_client import PlatformMismatchError, SendRetryPolicy, UnsupportedActionError, WechatOneBotClient

from plugins.wechat_adapter.adapter import WechatAdapter
from plugins.wechat_adapter.config import ClientSettings
from plugins.wechat_adapter.plugin import create_plugin


class FakeGateway:
    def __init__(self, platform="wechat", state="inflight", app="SolWind"):
        self.platform, self.state, self.app = platform, state, app
        self.calls = []
        self.ids = {"wxid_me": 10, "wxid_friend": 20, "room@chatroom": 30}
        self.disabled = []
        self.unsupported = []
        self.advertise = True
        self.socket = None
        self.authorization = None

    def event(self, group=True):
        return {
            "post_type": "message",
            "message_type": "group" if group else "private",
            "sub_type": "normal",
            "time": 1700000000,
            "self_id": 10,
            "user_id": 20,
            "group_id": 30 if group else None,
            "message_id": 91,
            "wechat": {
                "platform": "wechat",
                "user": "wxid_friend",
                "group": "room@chatroom" if group else None,
                "message_id": "native-message",
            },
            "sender": {"user_id": 20, "nickname": "Friend", "card": "", "wechat": {"user": "wxid_friend"}},
            "raw_message": "hello",
            "message": [
                {"type": "text", "data": {"text": "hello"}},
                {"type": "at", "data": {"qq": 10}},
                {"type": "reply", "data": {"id": 90}},
                {"type": "image", "data": {"file": "fake-image"}},
                {"type": "record", "data": {"file": "fake-record"}},
            ],
        }

    def result(self, action, params):
        if action == "get_version_info":
            return {"app_name": self.app, "app_version": "1", "platform": self.platform, "protocol_version": "v11"}
        if action == "wechat_get_capabilities":
            return {
                "platform": "wechat",
                "actions": [
                    a
                    for a in [
                        "get_login_info",
                        "get_msg",
                        "get_image",
                        "get_record",
                        "get_group_info",
                        "wechat_resolve_id",
                        "send_private_msg",
                        "send_group_msg",
                        "wechat_get_send_status",
                    ]
                    if self.advertise and a not in self.disabled
                ],
                "segments": ["text", "at", "reply", "image", "record"] if self.advertise else [],
                "media": {"image": True, "record": True},
            }
        if action == "get_login_info":
            return {"user_id": 10, "nickname": "Me", "wechat": {"platform": "wechat", "user": "wxid_me"}}
        if action == "get_group_info":
            return {"group_id": 30, "group_name": "Test room", "wechat": {"group": "room@chatroom"}}
        if action == "wechat_resolve_id":
            native = params.get("wechat_id") or next(k for k, v in self.ids.items() if v == params["id"])
            return {"id": self.ids[native], "wechat_id": native, "kind": params["kind"]}
        if action == "get_msg":
            return {
                "message_id": 90,
                "message_type": "group",
                "time": 1,
                "raw_message": "previous",
                "message": [{"type": "text", "data": {"text": "previous"}}],
                "sender": {"user_id": 10, "nickname": "Me", "wechat": {"user": "wxid_me"}},
            }
        if action == "get_image":
            return {"file": "fake-image", "url": "https://fake.invalid/image"}
        if action == "get_record":
            assert params["out_format"] == "wav"
            return {"file": "fake-record", "url": "", "base64": base64.b64encode(b"RIFF-test").decode()}
        if action == "wechat_get_send_status":
            return {
                "idempotency_key": params["idempotency_key"],
                "state": "accepted",
                "needs_review": False,
                "parts": [{"key": "part", "state": "accepted", "message_id": 101}],
            }
        raise AssertionError(f"Unexpected action: {action}")

    async def handle(self, socket):
        self.socket = socket
        self.authorization = socket.request.headers.get("Authorization")
        async for raw in socket:
            call = json.loads(raw)
            self.calls.append(call)
            action, params = call["action"], call["params"]
            if action in self.unsupported:
                response = {"status": "failed", "retcode": 1404, "data": None, "message": "unsupported"}
            elif action.startswith("send_"):
                response = {
                    "status": "failed",
                    "retcode": 1504,
                    "data": {"state": self.state, "idempotency_key": params["idempotency_key"], "message_id": None},
                }
            else:
                response = {"status": "ok", "retcode": 0, "data": self.result(action, params)}
            await socket.send(json.dumps({**response, "echo": call["echo"]}))


@asynccontextmanager
async def connected(fake):
    async with serve(fake.handle, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, content=b"PNG-test"))
        ) as http:
            client = WechatOneBotClient.forward(
                url,
                access_token="synthetic-token",
                http_client=http,
                send_retry_policy=SendRetryPolicy(inflight_poll_interval=0.001),
            )
            gateway = SimpleNamespace(
                update_state=AsyncMock(return_value=True), route_message=AsyncMock(return_value=True)
            )
            adapter = WechatAdapter(client, gateway, logging.getLogger("test"), ClientSettings(url=url))
            client.on_message(adapter.inbound)
            try:
                await client.start()
                await client.wait_until_ready(timeout=0.5)
                await adapter.identify()
                yield adapter, gateway
            finally:
                await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("group", [True, False])
async def test_inbound_all_segments(group):
    fake = FakeGateway()
    async with connected(fake) as (adapter, gateway):
        await fake.socket.send(json.dumps(fake.event(group)))
        async with asyncio.timeout(2):
            while not gateway.route_message.called:
                await asyncio.sleep(0.005)
        message = gateway.route_message.call_args.kwargs["message"]
        assert message["platform"] == "wechat" and message["account_id"] == "wxid_me"
        assert message["message_info"]["user_info"]["user_id"] == "wxid_friend"
        if group:
            assert message["message_info"]["group_info"] == {"group_id": "room@chatroom", "group_name": "Test room"}
        assert [s["type"] for s in message["raw_message"]] == ["text", "at", "reply", "image", "voice"]
        assert message["raw_message"][1]["data"]["target_user_id"] == "wxid_me"
        assert message["raw_message"][2]["data"]["target_message_sender_id"] == "wxid_me"
        assert message["is_at"]
        assert base64.b64decode(message["raw_message"][-1]["binary_data_base64"]) == b"RIFF-test"
        assert fake.authorization == "Bearer synthetic-token"


@pytest.mark.asyncio
@pytest.mark.parametrize("group", [True, False])
@pytest.mark.parametrize("state", ["inflight", "needs_review"])
async def test_outbound_stable_key_and_1504(group, state):
    fake = FakeGateway(state=state)
    async with connected(fake) as (adapter, _):
        target = "room@chatroom" if group else "wxid_friend"
        route = {"group_id" if group else "user_id": target}
        message = {
            "message_id": "host-stable-request",
            "raw_message": [
                {"type": "reply", "data": {"target_message_id": "90"}},
                {"type": "at", "data": {"target_user_id": "wxid_friend"}},
                {"type": "text", "data": "reply"},
            ],
        }
        first = await adapter.outbound(message, route)
        # Simulate a rebuilt gateway mapping and a fresh library cache, as on reconnect.
        fake.ids[target] += 100
        await adapter.client.resolve_id(kind="group" if group else "user", wechat_id=target)
        second = await adapter.outbound(message, route)
        sends = [c for c in fake.calls if c["action"].startswith("send_")]
        polls = [c for c in fake.calls if c["action"] == "wechat_get_send_status"]
        assert len(sends) == 2  # one send per explicit caller invocation; no resend after 1504
        key = sends[0]["params"]["idempotency_key"]
        assert sends[1]["params"]["idempotency_key"] == key
        assert sends[0]["params"]["message"][0] == {"type": "reply", "data": {"id": 90}}
        assert len(polls) == (2 if state == "inflight" else 0)
        assert all(p["params"]["idempotency_key"] == key for p in polls)
        assert first["success"] == second["success"] == (state == "inflight")
        if state == "inflight":
            assert first["external_message_id"] == "101"
            assert first["metadata"]["adapter_callbacks"][0]["payload"]["content"]["echo"] == "host-stable-request"
        else:
            assert first["metadata"]["needs_review"]


@pytest.mark.asyncio
async def test_wrong_platform_rejected():
    with pytest.raises(PlatformMismatchError):
        async with connected(FakeGateway(platform="qq")):
            pytest.fail("QQ peer accepted")


@pytest.mark.asyncio
async def test_compatible_app_name_is_allowed():
    async with connected(FakeGateway(app="CompatibilityName")) as (adapter, _):
        assert adapter.client.platform == "wechat"


@pytest.mark.asyncio
async def test_core_operations_do_not_require_capability_advertisement():
    fake = FakeGateway()
    fake.advertise = False
    async with connected(fake) as (adapter, gateway):
        from plugins.wechat_adapter._vendor.wechat_onebot_client import parse_event

        assert await adapter.native("user", 20) == "wxid_friend"
        await adapter.inbound(parse_event(fake.event()))
        message = gateway.route_message.call_args.kwargs["message"]
        assert [s["type"] for s in message["raw_message"]] == ["text", "at", "reply", "image", "voice"]
        result = await adapter.outbound(
            {"message_id": "host", "raw_message": [{"type": "text", "data": "hi"}]}, {"group_id": "room@chatroom"}
        )
        assert result["success"]
        actions = {c["action"] for c in fake.calls}
        assert {
            "get_login_info",
            "wechat_resolve_id",
            "get_msg",
            "get_image",
            "get_record",
            "get_group_info",
            "send_group_msg",
        } <= actions


@pytest.mark.asyncio
async def test_1404_skips_one_segment_and_fails_one_send(caplog):
    fake = FakeGateway()
    fake.disabled = ["get_record", "send_group_msg"]
    fake.unsupported = ["get_record", "send_group_msg"]
    async with connected(fake) as (adapter, gateway):
        from plugins.wechat_adapter._vendor.wechat_onebot_client import parse_event

        event = fake.event()
        event["message"].append({"type": "face", "data": {"id": 1}})
        await adapter.inbound(parse_event(event))
        message = gateway.route_message.call_args.kwargs["message"]
        assert [s["type"] for s in message["raw_message"]] == ["text", "at", "reply", "image"]
        assert any(c["action"] == "get_record" for c in fake.calls)
        assert "Skipping inbound record segment" in caplog.text
        with pytest.raises(UnsupportedActionError):
            await adapter.outbound(
                {"message_id": "host", "raw_message": [{"type": "text", "data": "hi"}]}, {"group_id": "room@chatroom"}
            )
        assert any(c["action"] == "send_group_msg" for c in fake.calls)


@pytest.mark.asyncio
async def test_missing_host_id_uses_library_fallback_key():
    fake = FakeGateway()
    async with connected(fake) as (adapter, _):
        message = {"raw_message": [{"type": "text", "data": "hi"}]}
        first = await adapter.outbound(message, {"user_id": "wxid_friend"})
        second = await adapter.outbound(message, {"user_id": "wxid_friend"})
        assert first["success"] and second["success"]
        first_key = first["metadata"]["idempotency_key"]
        second_key = second["metadata"]["idempotency_key"]
        assert first_key and second_key and first_key != second_key
        sends = [c for c in fake.calls if c["action"] == "send_private_msg"]
        polls = [c for c in fake.calls if c["action"] == "wechat_get_send_status"]
        assert len(sends) == len(polls) == 2
        assert [c["params"]["idempotency_key"] for c in sends] == [first_key, second_key]
        assert [c["params"]["idempotency_key"] for c in polls] == [first_key, second_key]
        assert first["metadata"]["adapter_callbacks"] == []


def test_sdk_component_and_config():
    plugin = create_plugin()
    plugin.set_plugin_config({})
    assert plugin.config.plugin.enabled is False
    components = plugin.get_components()
    assert any(c["name"] == "wechat_gateway" and c["type"] == "MESSAGE_GATEWAY" for c in components)
    with pytest.raises(ValueError):
        ClientSettings(url="https://example.com")


def test_framework_manifest_validation():
    from pathlib import Path
    from src.plugin_runtime.runner.manifest_validator import PluginManifest

    manifest = PluginManifest.model_validate_json((Path(__file__).parents[1] / "_manifest.json").read_text())
    assert manifest.id == "solwind.wechat-adapter" and manifest.plugin_type == "adapter"


@pytest.mark.asyncio
async def test_plugin_lifecycle_and_host_gateway():
    fake = FakeGateway()
    async with serve(fake.handle, "127.0.0.1", 0) as server:
        plugin = create_plugin()
        plugin.set_plugin_config(
            {
                "plugin": {"enabled": True, "config_version": "1.0.0"},
                "client": {
                    "url": f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}",
                    "access_token": "synthetic-token",
                },
            }
        )
        gateway = SimpleNamespace(update_state=AsyncMock(return_value=True), route_message=AsyncMock(return_value=True))
        component = SimpleNamespace(enable_component=AsyncMock(), disable_component=AsyncMock())
        plugin._set_context(
            SimpleNamespace(gateway=gateway, logger=logging.getLogger("lifecycle"), component=component)
        )
        await plugin.on_load()
        assert plugin.adapter.account_id == "wxid_me"
        component.disable_component.assert_awaited_with("wechat_recall_message", "TOOL")
        fake.disabled = []
        from plugins.wechat_adapter._vendor.wechat_onebot_client import Capabilities

        plugin.client._capabilities = Capabilities.from_mapping({"actions": ["delete_msg"]})
        await plugin._sync_tools()
        component.enable_component.assert_awaited_with("wechat_recall_message", "TOOL")
        await plugin.client.get_capabilities()
        result = await plugin.handle_wechat_gateway(
            {"message_id": "host-lifecycle", "raw_message": [{"type": "text", "data": "test"}]},
            {"user_id": "wxid_friend"},
        )
        assert result["success"]
        await plugin.on_unload()
        assert plugin.client is None and plugin.monitor is None
        assert gateway.update_state.call_args.kwargs["ready"] is False


def test_plugin_import_without_external_client():
    """Load a fresh plugin with the public client import explicitly blocked."""
    import subprocess
    import sys

    subprocess.run([sys.executable, "-c", 'import importlib\nimport importlib.abc\nimport sys\nclass BlockExternalClient(importlib.abc.MetaPathFinder):\n    def find_spec(self, fullname, path=None, target=None):\n        if fullname == "wechat_onebot_client" or fullname.startswith("wechat_onebot_client."):\n            raise ModuleNotFoundError("External client forbidden in standalone plugin test")\nsys.meta_path.insert(0, BlockExternalClient())\nplugin = importlib.import_module("plugins.wechat_adapter.plugin")\nclient = importlib.import_module("plugins.wechat_adapter._vendor.wechat_onebot_client")\nassert client.WechatOneBotClient.__module__.startswith("plugins.wechat_adapter._vendor.")\nassert "wechat_onebot_client" not in sys.modules\n'], check=True)
