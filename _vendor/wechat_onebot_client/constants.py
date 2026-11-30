"""Protocol constants and centralized extension action names following server/src/contract/onebot.ts."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

EXPECTED_PLATFORM: Final[str] = "wechat"
EXPECTED_PROTOCOL_VERSION: Final[str] = "v11"
DEFAULT_APP_NAME: Final[str] = "SolWind"

# OneBot v11 / SolWind retcodes (server/src/contract/onebot.ts)
RETCODE_OK: Final[int] = 0
RETCODE_BAD_REQUEST: Final[int] = 1400
RETCODE_UNAUTHORIZED: Final[int] = 1401
RETCODE_FORBIDDEN: Final[int] = 1402
RETCODE_FORBIDDEN_ORIGIN: Final[int] = 1403
RETCODE_NOT_FOUND: Final[int] = 1404
RETCODE_INTERNAL_ERROR: Final[int] = 1500
RETCODE_TRANSIENT_UNAVAILABLE: Final[int] = 1503
RETCODE_SEND_PENDING: Final[int] = 1504

# Standard OneBot v11 action names
ACTION_GET_LOGIN_INFO: Final[str] = "get_login_info"
ACTION_GET_STATUS: Final[str] = "get_status"
ACTION_GET_VERSION_INFO: Final[str] = "get_version_info"
ACTION_SEND_PRIVATE_MSG: Final[str] = "send_private_msg"
ACTION_SEND_GROUP_MSG: Final[str] = "send_group_msg"
ACTION_SEND_MSG: Final[str] = "send_msg"
ACTION_GET_MSG: Final[str] = "get_msg"
ACTION_GET_FRIEND_LIST: Final[str] = "get_friend_list"
ACTION_GET_STRANGER_INFO: Final[str] = "get_stranger_info"
ACTION_GET_GROUP_LIST: Final[str] = "get_group_list"
ACTION_GET_GROUP_INFO: Final[str] = "get_group_info"
ACTION_GET_GROUP_MEMBER_LIST: Final[str] = "get_group_member_list"
ACTION_GET_GROUP_MEMBER_INFO: Final[str] = "get_group_member_info"
ACTION_DELETE_MSG: Final[str] = "delete_msg"
ACTION_GET_IMAGE: Final[str] = "get_image"
ACTION_GET_RECORD: Final[str] = "get_record"
ACTION_GET_FILE: Final[str] = "get_file"
ACTION_GET_GROUP_FILE_URL: Final[str] = "get_group_file_url"
ACTION_GET_PRIVATE_FILE_URL: Final[str] = "get_private_file_url"
ACTION_CAN_SEND_IMAGE: Final[str] = "can_send_image"
ACTION_CAN_SEND_RECORD: Final[str] = "can_send_record"
ACTION_SET_GROUP_NAME: Final[str] = "set_group_name"
ACTION_SET_GROUP_LEAVE: Final[str] = "set_group_leave"
ACTION_SET_GROUP_KICK: Final[str] = "set_group_kick"
ACTION_SET_GROUP_CARD: Final[str] = "set_group_card"
ACTION_SET_FRIEND_ADD_REQUEST: Final[str] = "set_friend_add_request"

# SolWind / WeChat extension action names (centralized per Requirement 5; aligned with onebot.ts)
ACTION_WECHAT_RESOLVE_ID: Final[str] = "wechat_resolve_id"
ACTION_WECHAT_GET_SEND_STATUS: Final[str] = "wechat_get_send_status"
ACTION_WECHAT_GET_CAPABILITIES: Final[str] = "wechat_get_capabilities"
ACTION_WECHAT_SEND_SHARE: Final[str] = "wechat_send_share"
ACTION_GET_GROUP_MSG_HISTORY: Final[str] = "get_group_msg_history"
ACTION_GET_FRIEND_MSG_HISTORY: Final[str] = "get_friend_msg_history"

# Deliberately unsupported QQ-only actions in SolWind (always retcode 1404)
UNSUPPORTED_QQ_ACTIONS: Final[frozenset[str]] = frozenset(
    {
        "set_group_ban",
        "set_group_whole_ban",
        "set_group_admin",
        "send_group_forward_msg",
        "send_private_forward_msg",
        "send_poke",
    }
)

# Send lifecycle states (README 2026-11-30 sign-off §4 + onebot.ts + panel-api.ts)
SEND_STATE_INFLIGHT: Final[str] = "inflight"
SEND_STATE_NEEDS_REVIEW: Final[str] = "needs_review"

SEND_TERMINAL_CONFIRMED_STATES: Final[frozenset[str]] = frozenset(
    {"accepted"}
)
SEND_TERMINAL_FAILED_STATES: Final[frozenset[str]] = frozenset(
    {"failed", "cancelled"}
)
SEND_NON_TERMINAL_STATES: Final[frozenset[str]] = frozenset(
    {"queued", "submitting", "inflight", "prepared", "pending", "processing", "uploading"}
)


@dataclass(frozen=True, slots=True)
class ExtensionActionNames:
    """Configurable mapping for SolWind extension actions, defaulting to onebot.ts names."""

    resolve_id: str = ACTION_WECHAT_RESOLVE_ID
    get_send_status: str = ACTION_WECHAT_GET_SEND_STATUS
    get_capabilities: str = ACTION_WECHAT_GET_CAPABILITIES
    send_share: str = ACTION_WECHAT_SEND_SHARE
    get_group_msg_history: str = ACTION_GET_GROUP_MSG_HISTORY
    get_friend_msg_history: str = ACTION_GET_FRIEND_MSG_HISTORY


DEFAULT_EXTENSION_ACTIONS: Final[ExtensionActionNames] = ExtensionActionNames()
