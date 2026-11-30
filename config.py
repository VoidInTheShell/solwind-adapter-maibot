"""Validate connection settings once at plugin load."""

from typing import Literal
from urllib.parse import urlsplit

from maibot_sdk import Field, PluginConfigBase
from pydantic import field_validator


class PluginSection(PluginConfigBase):
    enabled: bool = False
    config_version: str = "1.0.0"


class ClientSettings(PluginConfigBase):
    url: str = "ws://127.0.0.1:3001"
    access_token: str = Field(default="", json_schema_extra={"input_type": "password"})
    connection_id: str = "wechat-primary"
    action_timeout: float = Field(default=10, gt=0)
    startup_timeout: float = Field(default=30, gt=0)
    voice_format: Literal["wav", "mp3", "ogg", "amr"] = "wav"

    @field_validator("url")
    @classmethod
    def validate_url(cls, value: str) -> str:
        parsed = urlsplit(value)
        if (
            parsed.scheme not in {"ws", "wss"}
            or not parsed.hostname
            or parsed.username
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("Use a ws/wss wsServer URL without credentials, query or fragment")
        return value


class WechatSettings(PluginConfigBase):
    plugin: PluginSection = Field(default_factory=PluginSection)
    client: ClientSettings = Field(default_factory=ClientSettings)
