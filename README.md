# Hermes Bridge Adapter

Generic JSON-file-based bridge adapter for the [Hermes Agent](https://hermes-agent.nousresearch.com) Gateway.

Instead of each messaging platform connecting directly to the Gateway, the Bridge Adapter provides a **shared JSON-file interface** — any external service can communicate with Hermes by reading/writing JSON files in a well-defined directory structure.

**Terminology:** an **External Service** is the messaging platform itself (your messaging service, a chatbot, …). An **External Service Wrapper** (or just *wrapper*) is the script that binds that platform to the JSON-file contract — it reads `outbox/`, writes `inbox/` and `status/`, and copies attachments. The adapter never talks to the platform directly; it only exchanges JSON files with the wrapper.

## Package Structure

The adapter is a package of small modules with typed contracts: one module per
concern, explicit docking points, and a single composition root
(`adapter/facade.py`). Every message runs through one universal target check
(`commands.parse` then the `auth`/`router` modules), and a fan-out from a
unified thread expands into parallel per-copy deliveries. The import
direction and the opaque-raw-JSON rule are enforced by an AST test. See
[`adapter/README.md`](adapter/README.md) for the module map, the import rule
and how to add a new gate or service.

## Interactive flow diagram

[`docs/flow.html`](docs/flow.html) is a self-contained interactive walk-through
of the module flow (26 modules): eight scenarios animate one message step by
step through the modules — including the unknown-sender gates, a refused
command, router drop → quarantine and the operator `system~quarantine` query.
Every module box is clickable for its summary, and each step prints its
`bridgeadapter://<module>` log line. Open the file in a browser; it needs no
network access or build step.

## How It Works

```
┌─────────────────────┐     JSON files      ┌──────────────────┐
│  External Service   │  ┌──────────────┐   │  Hermes Gateway   │
│  Wrapper            │──▶│  inbox/      │──▶│  Bridge Adapter   │
│  (your messaging    │   │  <bridge>/   │   │  polls inbox/     │
│   service, chatbot) │◀──│  outbox/     │◀──│  writes outbox/   │
│                     │   │  <bridge>/   │   │  dispatches       │
│                     │   │  status/     │   │  MessageEvents    │
│                     │   │  <bridge>/   │   │                   │
│                     │   │  media/      │   │                   │
└─────────────────────┘  └──────────────┘   └──────────────────┘
```

## Directory Structure

```
<bridge_dir>/
├── registry/<bridge>.yaml ← bridge manifest (presence = registered)
├── unified_threads.json   ← persisted unified threads
├── reply_map.json        ← gateway→local message-id map for cross-bridge reply chains
├── identity_map.json     ← alias→person map for member dedup
├── active_threads.json   ← per-person active thread
├── paused_threads.json   ← per-person paused routing
├── pending_claims.json   ← in-flight identity-claim challenges
├── usernames.json        ← per-person display name
├── delivery_receipts/<bridge>.jsonl ← per-bridge delivery receipts (append-only JSONL)
├── protokoll/<thread>/   ← rendered protokoll artifacts
├── inbox/<bridge>/       ← written by external service wrapper, read by adapter
├── outbox/<bridge>/      ← written by adapter, read by external service wrapper
├── status/<bridge>/      ← written by external service wrapper, read by adapter
└── media/
    ├── <bridge>/incoming/  ← incoming attachments (wrapper → adapter)
    └── <bridge>/outgoing/  ← outgoing attachments (adapter → wrapper)
```

## Bridge Self-Registration (Registry)

Bridges register with the adapter by dropping a manifest into `registry/`:

```yaml
# registry/imsg.yaml
name: imsg
service: imessage
host: mac-mini-01
target_format: [email, phone, chat_id]
capabilities: [text]
```

- **Presence of the manifest = the bridge is registered.** The adapter
  polls `registry/` every few seconds and reconciles:
  - a **new** manifest → the bridge is registered and its
    `inbox/`, `outbox/`, `status/`, `media/` directories are created;
  - the manifest is **removed** (`rm registry/imsg.yaml`) → the bridge is
    deregistered and its `status/`/`media/` directories are cleaned up.
- **No config edit needed to add a bridge** — just drop in a manifest (or
  remove it to take the bridge down). The adapter picks up changes at
  runtime without a restart.
- **`target_format`** declares which target shapes the bridge accepts
  (`email`, `phone`, `chat_id`). It is the basis for the routing check
  that decides whether a target is routable on a bridge.
- A bridge that is *registered* (manifest present) may still be
  *disconnected* (`status/<bridge>/status.json` says `connected: false`);
  the two are independent.
- **`inbound_rules`** (optional) declares the bridge's ingest policy —
  strictly drop-only narrowing of its own stream. There is no
  authorization rule and there never will be one here (grant rights stay
  core-owned: allowlist, pairing):
  ```yaml
  # registry/a2a.yaml (excerpt)
  inbound_rules:
    echo_marker: "[a2a-service echo]"  # drop marker-copies with empty payload; strip the marker otherwise
    drop_empty_from: a2a-service       # drop pure-ack turns (empty text, no attachments) from this service
    drop_own_sender: [a2a-echo]        # drop messages whose raw sender id matches the wrapper's own echo identity
  ```
  Unknown keys are ignored with a warning; a wrong rule can only delete
  messages — it never grants anything.

## JSON Schema

### Inbox (incoming message — wrapper → adapter)

```json
{
  "bridge": "imsg",
  "id": "msg_abc123",
  "sender": "user_42",
  "sender_name": "Alice",
  "text": "Hello! Can you check the deployment status?",
  "timestamp": "2026-07-26T12:00:00Z",
  "chat": {
    "id": "chat_99",
    "type": "group",
    "name": "Project Chat"
  },
  "attachments": [
    {
      "type": "image",
      "url": "media/imsg/incoming/screenshot.jpg",
      "mime": "image/jpeg",
      "size": 204800
    }
  ],
  "reply_to": "msg_001"
}
```

**Attachment path note:** inbound attachment `url`/`path` values are bridge-relative paths under `media/<bridge>/incoming/`. The adapter resolves them (rejecting escapes from `bridge_dir`) and caches a validated copy in the Hermes media cache for the LLM/agent path via the core `cache_media_bytes_async` helpers; `event.raw_message["attachments"]` keeps the original bridge path for forwarding, retry and quarantine. Outbox attachments remain bridge-relative `media/<bridge>/outgoing/` paths owned by the target wrapper. In unified threads, forwarded messages copy the sender's bridge attachment into each target member's `media/<target_bridge>/outgoing/` and include it in that member's outbox; the LLM gets the Hermes-cache path in `event.media_urls`.

### Outbox (outgoing message — adapter → wrapper)

```json
{
  "bridge": "imsg",
  "id": "out_xyz789",
  "target": "imsg~chat_99",
  "text": "Sure, let me check that.",
  "attachments": [
    {
      "type": "image",
      "url": "media/imsg/outgoing/result.png",
      "mime": "image/png",
      "size": 102400
    }
  ],
  "typing": true,
  "reply_to": "msg_abc123",
  "thread_id": "thread_001",
  "metadata": {}
}
```

### Status (bridge health — wrapper → adapter)

```json
{
  "connected": true,
  "last_seen": "2026-07-26T12:00:00Z",
  "error": null,
  "version": "1.0.0"
}
```

## Features

- **Platform-agnostic** — any service that reads/writes JSON can be a bridge
- **hermes_bridge_sdk** — wrappers implement only platform hooks (`send`, `build_inbox_msg`, `is_own`, inbound loop); the SDK package owns the file contract (manifest, status heartbeat, last_seen dedup, atomic inbox write, outbox drain). **→ [`WRAPPER_GUIDE.md`](WRAPPER_GUIDE.md), section "Writing a Wrapper with the SDK"**
- **Attachment support** — images, files, documents via shared media directory
- **Reactions** — 👍 reactions on messages
- **Typing indicators** — show when Hermes is typing
- **Reply chains** — reply_to preserves conversation context
- **Per-bridge config** — mention patterns, user allowlists, poll intervals
- **Auto-cleanup** — old media files (>24h) and stale outbox entries (>1h, the at-least-once retry window) are purged
- **Delivery semantics** — outbox delivery is at-least-once: writes are atomic (temp + `os.replace`), a failed outbox send retries on the next sweep, and the inbox poller retries unreadable files for up to `PARSE_FAILURE_LIMIT` (3) polls before quarantining them as `*.corrupt`. Inbound rows use the persistent dedup ledger (`dedup_map.json`, 7-day TTL, 5000-entry cap): wrapper `id`/`message_id` and `metadata.dedupe_key` are recorded **pending** before dispatch and **confirmed** only after the pipeline succeeds. Confirmed IDs suppress redelivery across polls, adapter rebuilds/reconnects and restarts; command side effects have their own durable markers. Rows without a stable ID, and a crash between the gateway handoff and the ledger confirmation, remain at-least-once (pending records never suppress). A corrupt ledger fails closed: writes are refused until it is repaired.
- **Health monitoring** — status files polled every 60s, logged on disconnect
- **Registry self-registration** — bridges register via `registry/` manifests, picked up at runtime without a restart
- **Agent awareness** — a system-prompt platform hint teaches the agent to read `registry/` and address messages as `<bridge>~<target>`; every inbound message carries a compact routing line (`[Message from <sender>, bridge <bridge>, reply to <bridge>~<target>]`)
- **Routing fallback** — `send` validates the target; unroutable targets (unknown bridge / wrong format) return a clear `SendResult` error instead of silently misrouting
- **Unified Threads — the differentiator.** Because every bridge is wired to the adapter through the same JSON-file contract, multiple bridges can share a **single agent session** — one conversation across iMessage, Talk, and any other wrapper. Native gateway adapters are isolated from each other; the Bridge Adapter turns them into one thread. `/unified` commands (with `/u` alias shortcuts), 5 participant modes, cross-bridge reply chains, adaptive bundling, member dedup, **message relay** that mirrors every inbound message to the other member bridges so all humans see the full conversation, plus **active-thread switching**, **one-shot send**, **identity-claim challenge-response** to authorize a user-mapping across bridges, **unified handles** that decouple the on-thread identity from the raw bridge identity (`unified~<username>`, agent handle from config), and **exit** to pause a member chat back into the normal per-bridge DM. **→ [Full docs: `UNIFIED_THREADS.md`](UNIFIED_THREADS.md)**

## Allowlist & authorization

Every inbound sender carries a **bridge-qualified identity**:
``user_id = <bridge>~<sender>`` (e.g. ``mail~sender@example.com``). The
gateway allowlist (`BRIDGE_ALLOWED_USERS`) matches **exactly** against
that qualified id — a qualified entry authorizes only its own bridge.

- **Qualified entry** (`mail~sender@example.com`) → matches only
  `mail~sender@example.com` on the mail bridge.
- **Bare entry** (`sender@example.com`) → legacy tolerance: matches its
  sender on **any** bridge. Bare entries are still matched by the
  plugin-internal gates (e.g. `/unified`); the core gateway gate is
  exact, so plan to migrate them.

**Migration from pre-2.0 lists:** rewrite every `BRIDGE_ALLOWED_USERS`
entry as `<bridge>~<id>` (one per bridge you want to authorize) and
re-approve paired users if needed — bare entries authorize nobody at the
gateway gate after 2.0.

**Adaptive buffer tuning** (per bridge, precedence: bridge config
`bridge_<name>_<key>` / `<key>` → env → default). Since the 2.5.0 core rework, ONE
machine backs every buffering regime in the core — unified adaptive
(frequency trigger) and silent mode (always trigger) — and its knobs
follow the same v2.0.1 pattern. The **a2a digest runs in the a2a
wrapper** since the 2.5.0 wrapper rework (SDK engine `hermes_bridge_sdk/a2a_digest.py`,
v2.0.1 defaults kept): the wrapper coalesces peer requests before the
inbox write, so the core sees only single-message or bundle files. Its
knobs live on the wrapper's environment (and the full engine guide lives
in [`WRAPPER_GUIDE.md`](WRAPPER_GUIDE.md), section
"Wrapper-side coalescing (A2aDigest)"):

| Parameter | Wrapper env | Default | Meaning |
|-----------|-------------|---------|---------|
| `A2A_SERIE_GAP` | — | `20` | seconds — gap under which messages count as a series (opens the digest window) |
| `A2A_DIGEST_WINDOW` | — | `25` | seconds — window lifetime once open, then flush |
| `A2A_BURST_CAP` | — | `8` | messages — flush immediately when reached |
| `A2A_COOLDOWN` | — | `10` | seconds — post-flush cooldown (defers the next flush, never single messages) |
| `A2A_DIGEST_ALLOWLIST` | — | unset | optional strict mode: csv of node ids — only these peers are coalesced; unlisted peers pass through one-by-one (unauthorized traffic is never buffered) |

Unified threads (adaptive + silent modes) use the `buffer_*` family,
resolved against the bridge the message arrived on:

| Parameter | Env | Default | Meaning |
|-----------|-----|---------|---------|
| `buffer_window_30` / `buffer_threshold_30` | `BRIDGE_BUFFER_WINDOW_30` / `BRIDGE_BUFFER_THRESHOLD_30` | `30` / `3` | sliding window + threshold that open the digest window |
| `buffer_window_60` / `buffer_threshold_60` | `BRIDGE_BUFFER_WINDOW_60` / `BRIDGE_BUFFER_THRESHOLD_60` | `60` / `5` | second sliding window + threshold |
| `buffer_digest_window` | `BRIDGE_BUFFER_DIGEST_WINDOW` | `60` | seconds — flush window once open (sliding: buffered messages re-arm it) |
| `buffer_burst_cap` | `BRIDGE_BUFFER_BURST_CAP` | `0` (off) | messages — flush immediately when reached |
| `buffer_cooldown` | `BRIDGE_BUFFER_COOLDOWN` | `10` | seconds — post-flush cooldown |

Values are clamped to sane minima, so a small value can never make the
machine hyperactive: windows and `buffer_digest_window` below `1` s read as
`1` s, `buffer_threshold_30/60` below `1` read as `1` (a `0` threshold must
not open a window on every message), while `buffer_cooldown` and
`buffer_burst_cap` clamp at `0` (and `0` = off for `buffer_burst_cap`).

Authorization happens **before** buffering on every path: an
unauthorized sender's message never enters any adaptive buffer — it
falls through to the normal path, where the gateway gate decides
(pairing / decline / ignore). On the a2a wrapper this maps to the
`A2A_DIGEST_ALLOWLIST` strict mode above (the wrapper has no core
allowlist access). Digest bundles dispatch with the **real** bridge
provenance (`<bridge>~<target>`, original chat type), not a synthetic
prefix.

**Upgrading from 2.0.x:** deployments that ran the a2a digest in the
core now need the a2a wrapper running (opt-in = running the wrapper).
Its engine adopts the old core state file
`<bridge_dir>/a2a_digest_states.json` (bridge root, read-only) and
recovers legacy pending bundles once; its own state then lives at
`<bridge_dir>/state/a2a_digest_states.json`. Core envs
`A2A_DIGEST_BRIDGES` and `BRIDGE_A2A_*` are gone — tuning
lives in the wrapper's `A2A_*` envs above, and the echo guard is
declared per manifest under `inbound_rules` (drop-only narrowing).
Other deployments need no action; buffer states load unchanged.

## Diagnostics (delivery receipts)

Every inbound message gets a **delivery receipt**, so a wrapper can read
back what the adapter did with its file. The adapter appends one JSON
line per inbound message to `delivery_receipts/<bridge>.jsonl`
(append-only, the last 500 kept):

```json
{"ts": "2026-12-12T10:00:00+01:00", "bridge": "imsg", "file": "m1.json",
 "message_id": "m1", "dedupe_key": "bdk1-0f1e…", "delivered_to_agent": false,
 "drop_reason": "silent_buffered"}
```

`delivered_to_agent: true` — the event passed every adapter-level gate
and was handed to the gateway framework for an agent turn; `false` — the
adapter dropped or buffered it, and `drop_reason` names the class:

- **Dedup / echo** — `dedupe_key_seen`, `duplicate_id`, plus the
  manifest-declared `inbound_rules` drops (`echo_marker_empty`,
  `echo_ack_dropped`, `echo_own_sender`)
- **Missing metadata** — `missing_sender` (inbox JSON without a `sender`)
- **Mode gates** — `mode_reactive_no_mention`, `mode_off`, `group_no_mention`
- **Buffered now, delivered later inside a digest bundle** —
  `silent_buffered`, `adaptive_frequency_buffered`, `adaptive_digest_buffered`
- **Collected, no turn** — `protokoll_collected`

Reactions and `/unified` commands have their own ack semantics and
produce no receipt. **→ The full drop_reason table and the dedup ledger
keying live in [`UNIFIED_THREADS.md`](UNIFIED_THREADS.md), section
"Deliver receipts".**

## Installation

1. Install the plugin (the packaged tree includes the `skills/bridge-adapter/`
   Hermes skill — the condensed ops manual + wrapper-authoring guide):
   ```bash
   cp -r bridge-adapter ~/.hermes/plugins/
   cp -r ~/.hermes/plugins/bridge-adapter/skills/bridge-adapter ~/.hermes/skills/devops/   # expose to Hermes skill discovery
   ```

2. Enable in `~/.hermes/config.yaml`:
   ```yaml
   plugins:
     enabled:
       - bridge-adapter
   gateway:
     platforms:
       bridge-adapter:
         enabled: true
   ```

3. Set environment:
   ```bash
   export BRIDGE_DIR=/home/user/.hermes/bridge
   ```

4. Restart the Gateway.

## Plugin Catalog

The bridge-adapter is available in the Hermes Plugin Catalog:

```bash
hermes plugins install bridge-adapter
hermes plugins enable bridge-adapter
```

## Adding a New Bridge

Bridges **self-register** by dropping a manifest into `registry/`. The adapter polls `registry/` every few seconds and picks up new/removed manifests at runtime — no config change, no restart.

To add a new bridge (e.g. your messaging service):

```bash
# 1. Write a registry manifest (this is the registration)
cat > <bridge_dir>/registry/myservice.yaml <<'EOF'
name: myservice
service: my-messaging-service
host: my-host
target_format: [chat_id]
capabilities: [text]
EOF

# 2. The adapter creates inbox/outbox/status/media/myservice automatically

# 3. Write a wrapper script that:
#    - Reads outbox/myservice/*.json → sends via your service's API
#    - Writes incoming messages to inbox/myservice/*.json
#    - Writes status to status/myservice/status.json

# 4. Start the wrapper
python3 myservice-wrapper.py
```

To take a bridge down, remove its manifest (`rm registry/myservice.yaml`) — the adapter deregisters it and cleans up. See `wrappers/imsg-wrapper.py` for a complete wrapper example.

### Directory structure with multiple bridges

```
<bridge_dir>/
├── registry/
│   ├── imsg.yaml          ← iMessage bridge manifest
│   └── myservice.yaml     ← your messaging service bridge manifest
├── inbox/
│   ├── imsg/              ← iMessage wrapper writes here
│   └── myservice/         ← your messaging service wrapper writes here
├── outbox/
│   ├── imsg/              ← Adapter writes iMessage replies here
│   └── myservice/         ← Adapter writes your messaging service replies here
├── status/
│   ├── imsg/
│   └── myservice/
└── media/
    ├── imsg/
    └── myservice/
```

Each bridge is fully isolated — its own inbox, outbox, status, and media directories. Wrappers only touch their own namespace.

## Writing a Bridge Wrapper

**Start with the SDK.** The `wrappers/hermes_bridge_sdk/` package provides `BridgeRunner` and helpers — a wrapper implements only platform-specific logic and hands it over:

```python
from hermes_bridge_sdk import BridgeRunner

BridgeRunner(
    bridge="mybridge",
    service="my-service",
    host="my-host",
    target_format=["chat_id"],
    capabilities=["text"],
    send=lambda target, text, attachments: platform_send(target, text),
    extra_threads=[lambda: threading.Thread(target=inbound_loop, daemon=True)],
).main()   # registers manifest, starts outbox+heartbeat threads, blocks, cleans up
```

The runner registers the manifest on startup (the adapter creates the directory tree), writes the status heartbeat, drains the outbox, and unregisters cleanly on shutdown. **→ Full SDK guide with a complete minimal wrapper: [`WRAPPER_GUIDE.md`](WRAPPER_GUIDE.md)**

Without the SDK, a wrapper is any script that:

1. **Reads** JSON files from `outbox/<bridge>/` (messages from Hermes)
2. **Sends** them via the platform's API (your messaging service, chatbot, etc.)
3. **Writes** incoming messages as JSON to `inbox/<bridge>/`
4. **Writes** status to `status/<bridge>/`

See `wrappers/imsg-wrapper.py` for a complete example (watch stream with auto-reconnect, history safety net, and registry self-registration). Ready-made wrappers live in [`wrappers/`](wrappers/README.md) — each with a short "use this when" note.

## Requirements

- Hermes Agent (Gateway mode)
- Python 3.11+
- No additional dependencies (uses Hermes Gateway SDK)

## Hall of Fame

People who took the time to report bugs and fix them — this project is better because of them:

| Contributor | Contribution |
|---|---|
| [@teknium1](https://github.com/teknium1) | [#1](https://github.com/Kesuek/hermes-bridge-adapter/pull/1) — `hermes_yaml` import falls back to `pyyaml` when unavailable (Hermes v0.21.5 compatibility) |
| [@ivan-rivera-projects](https://github.com/ivan-rivera-projects) | [#2](https://github.com/Kesuek/hermes-bridge-adapter/issues/2) — detailed report of the YAML-list `mention_patterns` crash; [#3](https://github.com/Kesuek/hermes-bridge-adapter/pull/3) — fix: YAML-list options stay lists, one bad mention pattern no longer aborts polling |

## Disclosure

- The adapter runs inside the Hermes gateway and touches only files under its
  `BRIDGE_DIR` (`registry/`, `inbox/`, `outbox/`, `status/`, `media/`) plus its
  own persistence files there. No telemetry, no calls to third-party services.
- The bundled **wrappers** (`wrappers/imsg-wrapper.py`, `wrappers/talk-wrapper.py`,
  `wrappers/mail-wrapper.py`, shared SDK in `wrappers/hermes_bridge_sdk/`) are
  separate long-running services an operator starts (e.g. as systemd user
  services). On the operator's behalf they may:
  - open outbound network connections to the configured platform (SSH to a
    remote Mac for iMessage, the Nextcloud Talk API, IMAP/SMTP for mail via the
    `himalaya` CLI),
  - read and write the shared bridge directories and cached attachments under
    `media/<bridge>/`,
  - run their platform CLI tools (`imsg`, `himalaya`) as configured.
- Credentials (SSH keys, macOS sign-in, `himalaya` config) live only in each
  wrapper's own configuration/environment as the operator chooses; the adapter
  never stores, reads or forwards platform credentials.

