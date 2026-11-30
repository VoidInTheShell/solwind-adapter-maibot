# D2 delivery

Historical report. D4 now bundles the client in `_vendor/`; follow README.md for
current installation and [D4 verification](../../VERIFICATION.md) for current checks.

Implemented an independent adapter in `plugins/wechat_adapter`, manifest ID
`solwind.wechat-adapter`, platform `wechat`, SDK gateway `wechat_gateway`.
No MaiBot core, QQ adapter, live configuration or deployment files changed.

Validation (isolated Python 3.12 environment, SDK 2.23.0, installed client from
the required Git revision `eeded97`, no client source vendoring):

```text
python -m pytest -q plugins/wechat_adapter/tests --tb=short
14 passed
ruff check plugins/wechat_adapter
All checks passed!
ruff format --check plugins/wechat_adapter
6 files already formatted
```

Pytest tests also validate the manifest with MaiBot's actual `PluginManifest`
schema. The run uses real in-process WebSocket sockets on loopback and an HTTP
mock, never a live WeChat gateway. Loopback execution required sandbox escalation.
The only warning is the framework's unset pytest-asyncio fixture-loop default.
`uv` was unavailable, so an isolated temporary venv/pip was used. Full MaiBot
runtime/deployment acceptance, real media compatibility and recipient delivery
are not verified. No global framework suite was run for this isolated plugin.

The test cases cover token-authenticated connection, platform rejection and
compatible app names, private/group event conversion (text/at/reply/image/voice),
native user/room identity, gateway voice format requests, stable outgoing keys
despite changed numeric mappings, reply/echo callback, 1504 inflight polling,
needs_review without polling/resend, direct core calls despite absent capability
advertisements, per-operation 1404 failures, library fallback keys for missing
Host message IDs, capability-gated tool enable/disable,
SDK lifecycle cleanup and manifest/config/component registration.

Fork commit: `c1102b9d1` adds the complete plugin snapshot. A follow-up commit
checks Host route activation and preserves scalar reply/media forms.
The required independent plugin repository has commits `855773f` (runtime) and
`98939fc` (fake gateway tests/docs), plus the corresponding follow-up fixes.
All task commits use the configured VoidInTheShell identity after an authorised
author reset; the fork base and unrelated history were preserved.
The fork tracks ordinary source files, not a Git submodule, so cherry-picking
the fork commits is self-contained. No push or merge was performed.

Enablement is documented step by step in [README.md](README.md#enable-in-an-existing-deployment):

1. Copy this plugin beside QQ in the deployment's mounted `plugins/` directory.
2. Let MaiBot install the bounded index dependencies from the manifest; the client
   ships inside the plugin directory.
3. Configure an enabled solwind **wsServer** endpoint with action/event traffic
   and an access token; copy its actual reachable `ws://` or `wss://` URL/path.
4. Copy `config.example.toml` to plugin-local `config.toml`, set `plugin.enabled`
   true and `plugin.config_version="1.0.0"`; set `client.url`, `access_token`,
   stable `connection_id`, optionally `voice_format`, action/startup timeouts.
5. Reload/restart the plugin and confirm platform `wechat`, native account and
   scope. Use native wxid/room IDs for admins, permissions and routing.
6. Perform operator-controlled real acceptance separately. Do not resend an
   uncertain send with a new Host ID/key; inspect its existing key in solwind.

Remaining scope limits: numeric historical message references still depend on
gateway message mapping retention; native user/room memory identity survives a
mapping rebuild. Notices, friend approval, video/file segments and proactive-send
tools are not implemented. WeChat recall is capability-gated. Media conversion
depends on gateway support; unsupported segments log and are skipped.
