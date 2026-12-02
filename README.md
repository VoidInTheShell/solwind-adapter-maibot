> 本插件源码维护在 [VoidInTheShell/solwind](https://github.com/VoidInTheShell/solwind) 的 `adapters/maibot/wechat_adapter/` 目录。
> 独立仓库 [solwind-adapter-maibot](https://github.com/VoidInTheShell/solwind-adapter-maibot) 仅在每次正式版发布时自动镜像同步，问题反馈与修改请提交到主仓库。

# SolWind WeChat adapter for MaiBot

Separate adapter plugin (`solwind.wechat-adapter`, gateway `wechat_gateway`,
platform `wechat`) for MaiBot 1.3.18–1.3.x / plugin SDK 2.19+.
It can run beside SnowLuma/QQ without sharing routes, sessions or permissions.

## Origin and modifications

Derived from **MaiBot Team's [MaiBot-SnowLuma-Adapter 1.1.13](https://github.com/Mai-with-u/MaiBot-SnowLuma-Adapter)**,
licensed **GPL-3.0-or-later**; see [LICENSE](LICENSE). The inbound text helper
was copied from that release and adapted locally; the Host message envelope,
duplex gateway routing, native media representation and `message_id_echo`
callback follow its adapter structure. Copyright remains with MaiBot Team and
contributors. This modified version replaces the QQ runtime with
`wechat_onebot_client`, native user/room identities, capability discovery,
gateway voice conversion and stable idempotency keys. QQ face maps, QZone,
poke, forwards/merged messages and local SILK decoding are omitted.

## Enable in an existing deployment

1. Download `solwind-adapter-maibot-<ver>.zip` from the SolWind release and extract its contents into the deployment's `plugins/wechat_adapter/`, or copy this entire directory into MaiBot's mounted `plugins/wechat_adapter/`
   directory, beside the QQ adapter. No core registration changes are needed:
   MaiBot discovers `_manifest.json` and `plugin.py` there. Keep the QQ
   adapter and its configuration intact. When using Docker, the directory must
   exist inside the container, not only on the host.
2. Restart MaiBot after configuration. MaiBot's dependency pipeline installs the ordinary index
   packages declared in `_manifest.json` (`maibot-plugin-sdk`, `websockets`,
   `httpx`, all with upper bounds). The shared client is bundled in `_vendor/`;
   no Git dependency or separate client installation is needed. The same index
   dependencies are also listed in `requirements.txt` and `pyproject.toml`.
3. In solwind create/enable a **`wsServer`** endpoint (forward WebSocket), with
   a message/event and action connection, and set its access token. Do not use
   `wsClient`, HTTP, the agent-wechat API or the panel URL. Use the actual
   configured WebSocket listener URL/path, for example `ws://solwind:3001`;
   choose a hostname reachable **from MaiBot's container**. Use `wss://` when
   the configured endpoint is served over TLS. The example port is not a
   mandated solwind default.
4. Copy `config.example.toml` to this plugin's `config.toml` (or edit the same
   fields in MaiBot's plugin configuration UI). Set `[plugin].enabled = true`,
   `[client].url` to that `wsServer` URL, `[client].access_token` to its token,
   and a unique stable `[client].connection_id` such as `wechat-primary`.
   `action_timeout` (10 seconds) bounds action calls, `startup_timeout` (30)
   bounds initial connection, and `voice_format` defaults to `wav` (also
   `mp3`, `ogg`, `amr`). Never commit the live token/config.
   Minimal `plugins/wechat_adapter/config.toml`:

   ```toml
   [plugin]
   enabled = true
   config_version = "1.0.0"
   [client]
   url = "ws://solwind:3001"
   access_token = "REPLACE_WITH_ENDPOINT_TOKEN"
   connection_id = "wechat-primary"
   ```

   `adapter_policy.toml` needs no entry by default. Keep `connection_id` stable.
5. Restart MaiBot. Its route becomes ready after
   `get_version_info` reports `platform=wechat`, capabilities are discovered,
   and `get_login_info` supplies `wechat.user`. `app_name=SolWind` is recognised;
   compatibility names are allowed. Any other platform is refused. Configure
   MaiBot access rules/admins using platform `wechat` and **wxid / room@chatroom**,
   never the mapped OneBot number. Sessions and memory are attached by MaiBot
   through the ordinary gateway path; this plugin never calculates session IDs.
6. Confirm the WeChat route's native account ID/scope in MaiBot. With an
   operator-controlled test conversation, verify inbound and outbound behaviour
   before wider enablement. No real-account acceptance was performed here.

## Behaviour and limits

Inbound text, @, reply, image and voice map to the same Host segment types as
SnowLuma; voice calls `get_record(out_format=...)`, image downloads use the
gateway's media result. The client handles token-authenticated transport and
reconnects. Unsupported/broken segments log and are skipped individually.
Group names are queried directly; a failed lookup logs and retains the room ID. Native IDs from event extensions enter
MaiBot's user/group fields and routing targets. Numeric message IDs remain in
the Host's reply/echo contract; gateway message mapping retention still limits
how long old messages can be quoted. Gateway DB rebuild survival applies to
user/room sessions and memory, not historical numeric message references.

Core login, resolution, lookup, media and send actions are called directly.
A gateway `1404` fails that operation; inbound failures log and skip that segment.
Outgoing text, @, reply, image and voice do not require capability advertisement.
The WeChat recall tool is enabled only when `delete_msg` is advertised, and
disabled on disconnect. No QQ tools are registered. Sends resolve native targets through the library;
the stable key depends on Host message ID, native account/target and scope,
not mapped numbers. Each Host ID denotes one immutable logical send.
Do not change a message and reuse its Host ID, or generate a new Host ID to
retry an uncertain send. Keep `connection_id` stable across retries/restarts.
If the Host supplies no message ID, the library generates a key for that send
invocation; the returned key must be preserved for any caller-level retry.

`1504/inflight` polls `wechat_get_send_status` via the shared client, without
another send. `needs_review` or a polling deadline returns `success=false`
with `idempotency_key`, `needs_review`, `still_inflight`; inspect that existing
key in solwind instead of resending. Confirmed results mean upstream acceptance,
not recipient delivery. SDK `message_id_echo` callbacks preserve reply mapping.
Notices, friend approvals, video/file handling and proactive-send LLM tools are not
provided by this initial plugin. No real gateway/deployment was contacted.

## Verify

Use the framework's pytest/ruff tooling with the plugin dependencies installed:

```sh
python -m pytest -q plugins/wechat_adapter/tests
ruff check plugins/wechat_adapter
ruff format --check plugins/wechat_adapter
```

Tests use an in-process loopback WebSocket server and HTTP mock, synthetic
IDs and tokens. Socket binding requires an environment that permits loopback.
