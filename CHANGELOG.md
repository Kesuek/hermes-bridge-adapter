# Changelog

All notable changes to the Bridge Adapter plugin are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **Documentation:** refreshed `docs/flow.html` (module map, attachment/HEIC cache path, unified address fan-out, gateway ACK/DROP/RETRY, `bridge_inspect` tool, profile-scoped config) and added eight scenarios covering media, admission, tool queries, denials, drop rules/dedup, buffer recovery, cron refusal and quarantine write failure.

- **HEIF/HEIC inbound image normalization.** The agent media cache converts
  HEIC/HEIF/AVIF photos (e.g. iMessage photos named `.jpg`) to a bounded JPEG
  (max 2048px, EXIF orientation applied) before caching; original bridge files
  stay untouched. Prevents undecodable `.jpg` previews and oversized PNG
  transcodes hitting provider request limits.

- **`bridge_inspect` plugin tool.** Toolset `bridge-adapter` exposes
  operator-gated read-only `quarantine` and `infobox` queries to agent turns
  on bridge sessions. The acting user is taken from the session context, never
  from tool arguments.

### Changed

- **Documentation:** documented that inbound attachments remain in bridge
  media paths (`media/<bridge>/incoming/`) and are read directly by the
  gateway core on the same host; the byte-based Hermes cache helpers are
  intentionally not used (path contract, forwarding/retry/quarantine reuse,
  no duplicate storage), with the isolated-sandbox caveat noted.
- **Event-type imports use the leaf module.** `pipeline.py` and `buffers.py`
  import `MessageEvent` / `MessageType` from `gateway.platforms.event` (with
  an `ImportError` fallback to `gateway.platforms.base` for older cores).
- **Documentation:** corrected the deduplication/delivery-semantics wording.
  Root README now describes the persistent two-phase inbound ledger
  (`dedup_map.json`), reconnect/restart suppression and the remaining
  at-least-once window instead of claiming "no ID-based dedup";
  `UNIFIED_THREADS.md` documents pending `pk~`/`pi~` vs confirmed `dk~`/
  `bridge~id` and pinned `cx~` command markers.
- **Deferred contract/docs findings clarified (no runtime change).**
  README documents the narrowed idempotency contract (best effort for the
  lifetime of the relay file in `outbox/`; the registered cron hook passes no
  key; typed `direct`/`fanout` namespaces with fail-closed conflicts), the
  trusted-inbox assumption (no provenance check on `metadata.dedupe_key`), the
  auth gate precedence (explicit drop gates win over gateway fall-through),
  the address-only unified forwarding with unified-authored
  `<author_label> wrote:` messages, the collision-resistant quarantine QIDs
  with per-ingress traces, and the direct-add vs. `invite` command syntax.
  `docs/flow.html` labels the `invite` keyword path separately from legacy
  direct-add.
- **Out-of-process cron/standalone ingress accepts plain messages only.**
  Every `/unified` command from the standalone path (including
  `/unified create`) is now refused by the commands module with an honest
  error (`/unified commands are not supported out-of-process (only plain
  messages are routed)`); no unified state is loaded or written for a
  refused command and no invite/outbox row is produced. Room creation and
  invites happen once through the adapter command path when a cron job is
  set up; recurring cron runs only deliver messages to `unified~<room>`.
  This removes the out-of-process second-writer path for
  `unified_threads.json` (no lease needed).

### Fixed

- **Unified forwarding carries attachments.** Fan-out copies now include the
  sender's bridge attachments: each source file is copied to the target
  member's `media/<target_bridge>/outgoing/` and added to the target outbox
  attachment list (relative path/type/mime/size) alongside the forwarded
  `"<author> wrote:"` text. The LLM still receives Hermes-cache paths in
  `event.media_urls`; the source bridge file stays in place.
- **Inbound media for the LLM comes from the Hermes cache.** Resolved bridge
  attachments are read and cached through the gateway's
  `cache_media_bytes_async` (validation, size limit, safe cache path) and
  `MessageEvent.media_urls` points at those cache files. Original bridge paths
  stay in `raw_message["attachments"]` for unified forwarding/retry/quarantine;
  invalid or oversized attachments are skipped with a warning while the text
  turn continues. Older cores fall back to the bridge path.
- **`get_chat_info()` now matches the platform checklist.** The result carries
  `chat_id`, reports `type="thread"` for `unified~<name>` targets (instead of
  always `dm`) and keeps `dm` for bridge targets; empty/missing input returns
  empty fields without raising.
- **`holds_unadmitted_input()` for the in-flight gateway handoff.** A
  bounded counter (30 s max) is active only while `await handle_message(event)`
  runs for direct messages or silent-digest dispatch; persisted buffer,
  journal and undo state do not block a planned idle restart.
- **Log privacy by level.** Invalid-target, unauthorized-sender and
  operator-decision logs now emit only the reason, bridge/origin and outcome
  at WARN/INFO; raw target/sender identifiers are DEBUG-only. The quarantine
  `log_excerpt` trace ring captures INFO and above (never DEBUG), so debug
  logging cannot leak raw addresses into quarantine archives; the quarantine
  entry's own `detail` remains for operator analysis.
- **Profile-scoped configuration and operator scope.** `env_enablement_fn`
  seeds `BRIDGE_DIR` / `BRIDGE_POLL_INTERVAL` through Hermes'
  `seed_extra_from_env`. Facade, bridge config (`BridgeConfig`) and the
  operator gate read `config.extra` first, then the active profile's secret
  scope; an unset value no longer falls through to another multiplexed
  profile's process environment. `BRIDGE_OPERATORS` is explicitly per-profile
  (also accepted as `extra["operators"]`), fail-closed when missing.
- **Interim gateway ACK fallback for cores without admission disposition.**
  After `handle_message()` returns normally on a stock gateway with an
  installed handler, the adapter now marks the event accepted and settles the
  row instead of re-offering it on every poll; the public `gateway_status`
  contract remains preferred when the core provides it. A gateway without an
  installed handler still keeps the row.
- **Gateway transport disposition (ACK/DROP/RETRY).** The adapter now honors
  `MessageEvent.gateway_status` / `gateway_drop_reason` when the gateway
  provides the public admission contract: `ACK` transfers ownership, `DROP`
  settles the row with a negative delivery receipt and no replay, and `RETRY`
  retains the input for the next poll (legacy cores without the properties
  keep the `_gateway_accepted` fallback). Silent-digest flushes treat a
  gateway `DROP` as terminal instead of re-arming the batch, and
  `wait_for_gateway_admission = True` makes the bridge poller wait for a busy
  FIFO admission behind pending media capture before retiring the row.
- **Create confirms persistence before success or invites (R09a).**
  `_cmd_unified_create` returns a `CreateResult` (string-compatible with
  `ok`/`created` flags); a failed `_save_unified_threads()` rolls the new
  room back and returns `Failed to persist unified thread '<name>'.` without
  any invite. `_run_create` sends invites only when the room was actually
  created/adopted and persisted; creating an already existing room sends no
  invites. A failed direct-invite save also rolls back the member.
- **Offline idempotency keys use typed namespaces and fail closed on conflicts (R05).**
  Direct sends (`namespace="direct"`) and unified copies
  (`namespace="fanout"`, `subkey=copy_key`) hash a canonical
  `["idem1", namespace, key, subkey]` tuple, so a user-chosen key such as
  `K:<copy_key>` can no longer collide with a fan-out copy. An existing
  record is only treated as a retry when bridge, target, text, attachments,
  typing, reply_to and thread_id match; a mismatch or corrupt record returns
  `error_kind="idempotency"` (`idempotency key conflict`) with no write.
  New entries are created atomically; legacy direct records
  (`relay-<sha256(key)>.json`) are still read (never rewritten).
- **Quarantine QIDs are collision-resistant; log traces are per-ingress (R12).**
  `Quarantine.qid_for()` now emits `<bridge>~<clean-stem>-<sha256[:24]>`
  (digest over bridge + message id or the canonical row), so ids that differ
  only in sanitized characters (`m@1` vs `m#1`) produce distinct files and
  entries; old qid files stay readable (dual-read, no rewrite). The pipeline
  binds a fresh trace id per ingress (`<qid>:<nonce>`) instead of the shared
  qid, so retries or duplicate ids no longer mix `log_excerpt` lines.
- **Quarantine query rejects path traversal and invalid QIDs (R11).**
  `show`/`log` accept only QIDs matching
  `^[A-Za-z0-9][A-Za-z0-9._~-]{0,127}$` without `..` and resolve the entry
  path through `ensure_within(quarantine_dir, …)` (symlink-safe); anything
  else returns the same `No quarantine entry with id '…'.` answer. Valid
  QIDs keep working unchanged.
- **Quarantine archive failures are logged truthfully and reported for analysis.**
  `Quarantine.store()` keeps dropping the inbox row on a mkdir/atomic-write
  failure (accepted loss) but emits a qualified `bridgeadapter://quarantine`
  error log (`step=mkdir|write`, `qid`, `path`, `reason`, `detail`, `error`)
  and records an infobox error entry (`command="quarantine_error"`,
  `ok=False`); a successful quarantine store records a new-message infobox
  entry (`command="quarantine"`, `ok=True`, text of the dropped message).
  Infobox reporting is best-effort and never blocks the drop.
- **Corrupt unified state is never overwritten by an out-of-process create.**
  `standalone` is now a thin ingress that only forwards the cron message;
  the `commands` module builds the system execution context and loads
  `unified_threads.json` fail-closed. An unreadable or schema-invalid file
  returns an honest error (`unified state unreadable — refusing to modify`),
  keeps the original bytes untouched, and runs neither the create nor any
  invite/outbox write; valid create/invite and plain sends behave as before.

### Breaking changes

- **Identity map v2 stores qualified addresses; existing unified teams may
  need to be re-created.** `identity_map.json` entries move from bare
  account ids (`aliases` / `wrappers`) to qualified addresses
  (`{"<person>": {"addresses": ["<bridge>~<id>", ...]}}`). Bare ids and
  legacy list entries are no longer resolved, so member identity links and
  displayed authors can be missing after the upgrade; affected unified
  teams may have to be re-formed. Back up `identity_map.json` and
  `unified_threads.json` before upgrading, re-run `/unified identity claim`
  for accounts that were only linked through bare aliases, and re-create or
  re-join affected threads (`/unified create <name>` / `/unified join
  <name>`). The loader reads the previous shape best-effort: v1 `wrappers`
  are normalized in memory to qualified addresses, bare legacy entries are
  preserved on disk with a warning and ignored for resolution until
  migrated. See `adapter/README.md` (Identity map v2 / migration).

### Added

- **Infobox module (`infobox`, router scope `system~infobox`).** `/unified`
  commands executed from an LLM session have no bridge reply path; their
  result is recorded in the bounded ring `<bridge_dir>/infobox.json`
  (`seq`, `ts`, `requester`, `target`, `command`, `ok`, `result`, `text`)
  and pulled by the agent through `BridgeAdapter.infobox_query(...)` or an
  operator-gated bridge query `system~infobox` (`list [since <seq>]
  [limit <n>]`, `show <seq>`). Non-operators get exactly
  `You are not authorized to use this module.`; unauthorized bridge senders
  fall through to the gateway. The router's system modules are now
  `quarantine` and `infobox`.
- **Command reply safety (`commands`, `facade`).** An LLM-origin `/unified`
  command returns its reply text locally (no `_send_reply`, no `RuntimeError`
  after a side effect) and records the result in the infobox; a bridge-origin
  command validates its reply target through the router before the handler
  runs.
- **Invite flow for `/unified create` (`commands`).** `/unified create <name>
  invite <addr> [...]` creates the thread and sends each invitee a message
  asking them to join (`Reply with /unified join <name>`); invitees are not
  members until they run `/unified join`. `/unified create <name>` without
  `invite` creates the room without members for a system/cron origin; sends
  to a thread with no members fail explicitly (`has no members`) — until an
  invitee joins, cron messages go nowhere (documented limitation).
- **Idempotent standalone delivers (`standalone`).** `Standalone.deliver(...,
  idempotency_key=...)` derives deterministic outbox files and fan-out copy
  keys from the key, so a cron retry writes no duplicate copies.
- **Quarantine instead of a silent drop (`quarantine`, `log`).** A router drop
  and a drop-only `inbound_rules` gate no longer discard a message: the row
  is archived as `quarantine/<qid>.json` through the storage module (message
  header, `reason`, `detail`, `state "new"`, `stored_at` and the row's log
  excerpt) and the drop receipt carries the `quarantine_id`. The row still
  settles F1 (unlinked, no retry). The logging module now binds one trace id
  per row (`bind_trace`, bounded in-memory ring, `trace_excerpt`, cleared at
  row end) so the excerpt (up to 40 lines) travels with the entry.
- **Operator gate and router scope `system` (`operator`, `router`).** The new
  `operator` module reads `BRIDGE_OPERATORS` (comma-separated qualified ids
  `<bridge>~<id>`) at call time and is fail-closed (unset/empty means nobody
  is an operator). Bridge-origin requests check the requester itself, LLM
  origin checks `on_behalf_of` (denied when absent) and cron/system origin is
  internal. The router gains the scope `system` with the grammar
  `system~<module>`; v1 module is `system~quarantine` (unknown/empty modules
  drop as `invalid_target`). Bridge messages addressed to
  `system~quarantine` are answered only for an allowlisted sender
  (`list`, `show <qid>`, `log <qid>`) and the answer is sent back as a
  normal USER message over the router/outbox path; an unauthorized sender
  falls through to the gateway unchanged. Non-operators receive exactly
  `You are not authorized to use this module.`
- **LLM query hook.** `BridgeAdapter.system_query(text, on_behalf_of=None,
  requester="llm")` returns the quarantine answer text into the agent
  session (no outbox write); a non-operator or a missing `on_behalf_of`
  yields the denial text.

### Changed

- **Module layering:** `commands` is layer 2 (owns the out-of-process execution context), `pipeline`/`standalone` are layer 3, `facade` is layer 4, and plugin/entry modules are layer 5.
- `Target.scope` and `RouteDecision.kind` gained `system`; `Target` carries
  the resolved `module` name and drop receipts carry `quarantine_id`.
- **Universal target check (`auth`, `router`, `standalone`).** Every message
  now passes through one funnel: `commands.parse` recognizes adapter commands
  on every ingress path, `auth` gates bridge-origin envelopes against the
  exact-qualified allowlist (fail-closed), and `router` owns the destination
  grammar (`<bridge>~<target>`, `unified~<name>`, `llm`) plus manifest
  `target_format` validation. Out-of-process cron delivery moved into the
  `standalone` module and uses the same command/router path. Message data is
  carried in an immutable `Envelope` (wrapper JSON stays opaque in
  `Envelope.raw`).
- **Parallel unified fan-out.** A unified thread expands into one `Copy` per
  member except the sender (identity comparison), each with its own copy key
  and routed independently; a failing or invalid copy does not block the
  others. The LLM is an optional member, not an implicit one.
- **`/unified create <name> [invite <addr> ...]`** creates the thread and sends
  invite messages (invitees join themselves with `/unified join <name>`);
  explicit member addresses remain accepted as the legacy form and
  **`/unified invite <addr>`** validates the target through the router before
  adding it.
### Changed

- **Standalone ingress is restricted and documented.** Out-of-process
  (cron/system) delivery accepts only `/unified create` and plain sends; a
  memberless thread rejects sends explicitly and no cross-process lock guards
  out-of-process state writes (see `adapter/README.md` known limitations).
  `Standalone.deliver(..., idempotency_key=...)` makes retries idempotent.
- **Adapter package modularized (one module per concern, typed contracts).**
  The former mixin files are split into layered modules from kernel
  (`contracts`, `log`, `storage`, `config`) through domain modules (`ledger`,
  `registry`, `poll`, `rules`, `auth`, `router`, `delivery`, `send`,
  `media`, `unified`, `identity`, `commands`, `protokoll`, `buffers`,
  `journal`, `funnel`) up to `pipeline`, `standalone`, the `facade`
  composition root and the `plugin` entry point. `BridgeAdapter` keeps its
  full compatibility surface via thin delegations, and `processing.py`
  remains as a re-export shim. A boundary test enforces the import layers,
  single-writer state ownership, the opaque-raw-JSON rule and facade
  completeness.
- **`send` delivers to user addresses only.** It receives resolved targets,
  no longer parses addresses, validates target formats or multicasts a
  unified thread; the former relay module's copy-key durability helpers live
  in `unified`.
- **Buffering is LLM-only.** Bridge direct messages to the agent now pass
  through the adaptive buffer as well; messages to users are written to the
  outbox directly.
- **Unauthorized bridge-origin messages fall through to the gateway.** The
  `auth` module supplies the authorization predicate for side-effect paths
  (commands, unified relay, protocol collection, buffering) but never drops
  the normal message path: an unauthorized sender reaches the core gateway,
  whose gate decides (pairing / decline), matching the 2.0.1 review contract.
  A `/unified` command refused for an unauthorized sender is never executed
  or answered (dedupe key stays unconfirmed) and continues as a normal
  message through router → buffer (declines) → gateway.
- **Unified logging through the module hub.** Every log call goes through
  `log.get_logger("<module-id>")` and the `bridgeadapter://<module>` target
  format; the stdlib bridge keeps existing log capture working.
- No wire-format, state-file, journal or JSON-contract changes.

## [2.5.0] - 2026-12-14

### Fixed

- **Fan-out sender comparison uses qualified addresses only.** Sender and
  member tokens are built from qualified forms (`<bridge>~<user>`,
  `<bridge>:<user>`, `<bridge>~<chat>`, `<bridge>:<chat>`) plus the mapped
  canonical person label and `llm`; bare user/chat/bridge names no longer
  take part. Two different people sharing a local handle on different bridges
  no longer suppress each other's mirror copy.
- Command reply targets (`commands._send_reply`) and identity-claim targets
  are validated through `router.resolve` (grammar + manifest `target_format`)
  before any outbox write; a malformed target returns an error reply and
  creates no pending claim or outbox entry.
- Out-of-process standalone ingress accepts only `/unified create` and plain
  messages; other commands return an error dict instead of raising
  `AttributeError`.
- `send.set_reaction_handler` uses imported typing names in its annotation.
- Host lifecycle hooks (`_mark_connected` / `_mark_disconnected`) are optional
  and guarded; the boundary test audits that every `self._name(...)` call in
  `facade.py` resolves to a method defined on the facade.

### Migration (from 2.0.x)

- **The a2a digest is wrapper-side now — nothing coalesces in the core.**
  Deployments that relied on the digest need the a2a wrapper running
  (running the wrapper IS the opt-in). On first start the wrapper's
  engine adopts the old core state file
  `<bridge_dir>/a2a_digest_states.json` (bridge root, read-only — the
  carried-over peers survive unchanged) and recovers pending entries
  from a legacy `<bridge_dir>/a2a_pending_bundles.json` once, re-writing
  them as recovered bundles with stable ids. The wrapper's own state
  then lives at the SDK path `<bridge_dir>/state/a2a_digest_states.json`;
  from that point the file at the bridge root is no longer touched and
  the core ignores the digest entirely.
- **Core environments removed:** `A2A_DIGEST_BRIDGES` and the a2a knob
  family (`BRIDGE_A2A_SERIE_GAP`, `BRIDGE_A2A_DIGEST_WINDOW`,
  `BRIDGE_A2A_BURST_CAP`, `BRIDGE_A2A_COOLDOWN`, including the
  bridge-config `a2a_*` keys they were reachable through). Tuning lives
  wrapper-side now: `A2A_SERIE_GAP`, `A2A_DIGEST_WINDOW`,
  `A2A_BURST_CAP`, `A2A_COOLDOWN`, plus optional strict mode
  `A2A_DIGEST_ALLOWLIST` (csv of node ids; unset = coalesce every peer).
- **The echo guard is manifest-declared.** The hardcoded a2a echo
  handling (`[a2a-service echo]` marker) is gone from the core; an
  a2a-style wrapper declares its echo policy in its registry manifest
  under `inbound_rules` — drop-only narrowing (echo copies, pure-ack
  turns, the wrapper's own echoes); see README "Bridge
  Self-Registration". Receipt reasons renamed:
  `a2a_echo_marker_empty` → `echo_marker_empty`,
  `a2a_echo_ack_dropped` → `echo_ack_dropped`; new reason
  `echo_own_sender`. Update any monitoring that greps receipt reasons.
- **Buffer states need no action.** Pre-existing buffer states load
  unchanged (the machine writes both timestamp keys versionlessly, so
  states round-trip across adapter versions).

### Changed
- **ONE generic adaptive buffer machine:** the scattered
  buffering implementations — unified adaptive digest and the
  silent-mode buffer — run on a single machine
  (`_buffer_note`/`_buffer_flush`) with per-regime profiles
  (frequency/always trigger, window, burst cap, post-flush cooldown,
  ONE-turn bundle rendering). Observable per-path behavior is unchanged;
  the generic series trigger remains a machine capability (no in-core
  caller — pinned by tests via hand-built profiles).
- **Merged flush timer:** the silent flush loop and the a2a flush loop
  are one task now (`_buffer_flush_loop`, 5 s tick). Due windows flush
  within seconds of elapsing instead of up to a full digest interval;
  the machine's window/cooldown gating is unchanged, so a window still
  flushes no earlier than before. Participant-mode adaptive windows keep
  the entry-triggered flush (v2.0.1 semantics). The timer sweeps the
  silent-mode thread store only — a2a digestion runs in the wrapper's
  own engine (below).
- **a2a digest moved into the wrapper:** the a2a wrapper coalesces peer
  requests BEFORE the inbox write — the core receives only
  single-message or bundle files and no longer runs any digest of its
  own. The a2a-service transport shaping is retained end to end (bundle
  and single turns keep `reply_expected=False`), as are the generic
  `inbound_rules` echo hook and the ingest ledger, which is independent
  of the digest and still sees every file that reaches the core (bundle
  + echo copies alike).

### Added
- **`hermes_bridge_sdk.a2a_digest` — the wrapper-side digest engine**
  (v2.0.1 defaults 20/25/8): serie gap 20 s opens the window, 25 s fixed
  window then flush, burst cap 8, post-flush cooldown 10 s (gates
  flushes, never interactive singles). Knobs via the wrapper's envs
  `A2A_SERIE_GAP` / `A2A_DIGEST_WINDOW` / `A2A_BURST_CAP` /
  `A2A_COOLDOWN`. The engine keeps its own state file at
  `state/a2a_digest_states.json` following the SDK state pattern
  (atomic 0600 write, tolerant load) and is idempotent per request id
  (stable request ids — ack retries never double-count). A flushed
  bundle is ONE ordinary inbox JSON with a deterministic id
  (`a2a_digest_<hash>` over peer + rendered bundle text) that doubles as
  `metadata.dedupe_key`: a crash-race rewrite overwrites the same file
  and the core's ingest ledger collides any replayed copy as
  `dedupe_key_seen` — at-least-once delivery without duplicate turns.
- **Adaptive-buffer knobs are configurable per bridge** following the
  v2.0.1 pattern (`bridge_<name>_<key>` / `<key>` → env → default).
  Unified threads resolve the `buffer_*` family — `buffer_window_30`,
  `buffer_window_60`, `buffer_threshold_30`, `buffer_threshold_60`,
  `buffer_digest_window`, `buffer_burst_cap` (new, default off = v2.0.1
  semantics) and `buffer_cooldown`; envs `BRIDGE_BUFFER_*`.
- **States migrate without break:** pre-machine states keep working
  (the `adaptive` blocks in `unified_threads.json` load unchanged and
  legacy a2a states adopt into the wrapper engine (below)). The machine
  writes both the native and the mirrored timestamp key (`last_msg_ts` /
  `last_inbound_ts`) into every state — versionless schema extension,
  so states round-trip across adapter versions.
- **Manifest `agent_instructions` rider:** optional
  operator/wrapper-owned context lines (string or list) that ride
  under the per-bridge routing footer as a labeled line
  `[Instructions (bridge <name>): …]`. Capped at 3 lines /
  500 characters (warn-once + truncate, fail-soft). Normal
  per-bridge dispatch path only — unified threads are exempt
  (silence/protokoll digest flushes included). Same trust class as
  the sender claim; no authorization semantics.
- **Bundled Hermes skill:** the packaged tree ships
  `skills/bridge-adapter/` — a condensed ops manual +
  wrapper-authoring guide (manifest schema incl. `inbound_rules` /
  `agent_instructions`, authz cascade, buffer knobs, optional wrapper-side coalescing as a worked example,
  deploy-sync checklist, receipts ladder; SDK hooks, minimal
  wrapper, trust boundary). README installation
  documents packaging + skill exposure to Hermes discovery.

### Removed
- **Core a2a digest code paths:** the `A2A_DIGEST_BRIDGES` env is gone
  (opt-in = running the a2a wrapper), plus the `a2a_*` knob family
  (`BRIDGE_A2A_SERIE_GAP`, `BRIDGE_A2A_DIGEST_WINDOW`,
  `BRIDGE_A2A_BURST_CAP`, `BRIDGE_A2A_COOLDOWN`) and the core-side
  readers for `a2a_digest_states.json` / `a2a_pending_bundles.json`.
  The `a2a_digest_buffered` receipt reason is gone with them — the core
  never sees a swallowed message; receipts always report the generic
  outcome of the single/bundle file it received.

### Fixed
- **Unauthorized traffic is never buffered — on every path.** The
  v2.0.1 rule (a2a digest authorizes before buffering) is applied
  machine-wide in the core: silent and participant-adaptive buffers skip
  unauthorized senders, whose messages fall through to the normal path
  where the gateway gate decides (pairing / decline / ignore). On the
  wrapper side the rule holds as far as the wrapper CAN know it: the
  engine never coalesces peers outside an optional `A2A_DIGEST_ALLOWLIST`
  (csv of node ids) — strict-mode deployments list their approved peers
  and everyone else passes through one-by-one. Without the env,
  coalescing follows the relay-verified peer identity and the core gate
  still decides per delivered file (unauthorized senders never get a
  turn). Residual: without strict mode, coalesced content persists in
  the wrapper digest state until the flush — the same trust domain as
  the request files the wrapper already holds.

- **`.gitignore` pattern anchored to `/bridge-adapter/`:** the unanchored pattern silently ignored the bundled `skills/bridge-adapter/` directory.

- **Outbox drain delivery contract** — the SDK outbox drain keeps the
  row when `send` reports an explicit `False` return or raises
  (at-least-once retry, bounded by the max-age cleanup); a normal
  return unlinks as before. `None` remains the legacy
  fire-and-forget contract of older wrappers.
- **imsg wrapper reports delivery failures** — `send` returns `False`
  on transport failure (non-zero exit) or target-resolution failure so
  the drain retries; previously failures were only logged and the row
  was deleted, silently losing the message.
- **Failed outbox writes are no longer reported as delivered** —
  `_atomic_write_json` returns its verdict and `_write_outbox` returns
  `SendResult(success=False)` when the row could not be written.
- **Crash-safety for unified buffer/protocol collection** — the stable
  message id is recorded in the dedup ledger BEFORE the inbox row is
  unlinked, so a crash between persist and unlink turns a
  post-restart re-poll of the same message into a duplicate drop
  instead of a double buffer/protocol entry.
- **Inbox rows without a `sender` are unlinked** after the
  `missing_sender` receipt instead of lingering until the next restart
  sweep (which re-emitted the receipt forever).
- **Packaged-docs task references removed** — the wrappers table, the
  security-areas list, and the contributing commit-message example no
  longer cite internal task ids (the example now uses a `(task-id)`
  placeholder).
- **Minimal wrapper template fixed** — the WRAPPER_GUIDE.md template
  again compiles and imports cleanly against the SDK (missing call
  parentheses on `Path.home()`/`Path(__file__).resolve()`, a
  `def inbound_loop():` syntax error, and the runner started via
  `.main` without the call are fixed); the `send` hook table documents
  the `None | bool` delivery-verdict return (with the legacy `None`
  behaviour).
- **Diagnosability in the README** — the delivery-receipt trail
  (`delivery_receipts/<bridge>.jsonl`) and its `drop_reason` classes are
  documented, the buffer-knob table states the clamping minima applied
  to the `buffer_*` knobs, and UNIFIED_THREADS.md wording no longer
  refers to internal release phases.

### Docs
- README: "a2a digest tuning" → "Adaptive buffer tuning" for the core
  machine's `buffer_*` family; the a2a knobs live in the wrapper engine
  (`A2A_*` envs); UNIFIED_THREADS.md documents the one-machine model and
  the digest hand-off.

## [2.0.1] - 2026-12-08

### Fixed
- **Exact allowlist matching in the plugin gates** (`/unified`): the
  plugin-internal authorization now compares the bridge-qualified sender
  id (`<bridge>~<sender>`) with the same semantics as the core gateway
  gate — a qualified entry authorizes only its own bridge; only a bare
  entry keeps the legacy cross-bridge tolerance. (Review on the plugin
  catalog admission, PR NousResearch/hermes-agent#165859.)
- **a2a digest: authorize before buffering.** An unauthorized sender's
  message no longer enters the persisted digest state; it falls through
  to the normal path where the gateway gate decides (pairing/decline).
  The general inbound flow is now: inbox → auth → adaptive buffer →
  session.
- **a2a digest bundles carry real bridge provenance:** the dispatched
  `SessionSource` is built from the actual bridge
  (`<bridge>~<target>`, original chat type) instead of the hardcoded
  `a2a~` prefix. Bridge provenance rides in the digest state and in the
  crash-safe pending entries; pre-existing states fall back to the old
  prefix.

### Added
- **a2a digest parameters are configurable per bridge:** `a2a_serie_gap`,
  `a2a_digest_window`, `a2a_burst_cap` — via bridge config
  (`bridge_<name>_a2a_*`) or env (`BRIDGE_A2A_SERIE_GAP`,
  `BRIDGE_A2A_DIGEST_WINDOW`, `BRIDGE_A2A_BURST_CAP`); defaults unchanged
  (20 s / 25 s / 8).

### Docs
- README: new "Allowlist & authorization" section — qualified identity
  semantics and the pre-2.0 → 2.0 allowlist migration.

## [2.0.0] - 2026-12-08

### Changed
- **Bridge-qualified allowlist identities:** every inbound
  `SessionSource.user_id` is now ``<bridge>~<sender>`` (e.g.
  ``mail~sender@example.com``), mirroring the routable ``chat_id`` convention.
  Bridge allowlists can therefore authorize per bridge
  (``mail~…``, ``imsg~…``, ``a2a~<node>``) in one env var; legacy bare
  entries still match (both directions tolerated in
  ``BridgeConfig.is_user_allowed``). Digest dispatches (silent-digest,
  a2a bundles) carry qualified ids too.

### Added
- **Mirror dedupe_key:** every unified-thread mirror copy
  carries a stable `metadata.dedupe_key` (hash of the dispatched
  `gateway_msg_id`, propagated verbatim on later hops). `_process_incoming`
  checks inbound `dedupe_key`s against the persisted seen-ledger (the
  `dk~` namespace inside `dedup_map.json`, TTL/cap like the inbox id
  ledger): a copy that loops back through a re-id-ing wrapper chain (a2a)
  is dropped before any turn, relay or `/unified` command — closes the
  triple-mirror finding on a2a-only threads.
- **Deliver receipts:** every inbound message path returns a
  receipt `{"delivered_to_agent": bool, "drop_reason": str | None}` from
  `_process_incoming` and appends it to
  `<bridge_dir>/delivery_receipts/<bridge>.jsonl` (last 500 lines kept).
  Non-turn paths (mode gates, silence guard, dedupe drops, digest
  buffering, protokoll) receipt `false` + `drop_reason`; a regular turn
  receipts `true`.
- **Unified-thread docs:** UNIFIED_THREADS.md sections for direct sends that
  do NOT fan out into a unified thread, the `unified~<name>:<name>`
  channel-directory id, member-key routing, the mirror dedupe_key
  contract, and the drop-reason matrix.
- **a2a echo-loop guard port:** the a2a echo-loop guard + `reply_expected=False`
 (agent-transport turns) and the routable digest-bundle session
  (`a2a~<peer>`), previously deployed only on the plugin dir as commits
  `6c98661`/`64f7aa8` (disjoint lineage), are now part of main again.
  Guard drops carry new receipts (`a2a_echo_marker_empty`,
  `a2a_echo_ack_dropped`).

### Fixed
- **Mention patterns / allowed users as YAML lists:** `BridgeConfig._get_opt`
  passed list values through `str()`, so a YAML list such as
  `mention_patterns: ["(?i)@hermes", "(?i)hermes:"]` reached
  `_compile_mention_patterns` as a Python repr, was comma-split, and compiled
  `"['(?i)@hermes'"` → `re.error: unterminated character set`. The exception
  escaped `_poll_all`, so every group-chat message needing a mention check
  stayed unprocessed in the inbox. List values are now kept as JSON lists, one
  shared parser handles YAML/JSON/repr/comma forms (comma-split only for plain
  strings, so regexes like `a{1,2}` survive), an invalid pattern is skipped
  with a single warning instead of aborting the poll, and YAML-list
  `allowed_users` works too.
- **Atomic SDK writes:** `write_private` (SDK) is now atomic — temp file with
  a uuid suffix (uuid temp-file pattern) + `os.replace`. A concurrent reader
  (the adapter's inbox poller) sees either the old or the new file, never a
  torn write. Applies to state, status, manifest and inbox writes; 0600
  perms are unchanged.
- **At-least-once outbox drain:** the SDK outbox drain is now at-least-once
  as documented: a failed `send` no longer deletes the file (previously
  at-most-once) — it is retried on the next sweep, with the adapter's 1h
  outbox cleanup (`OUTBOX_CLEANUP_MAX_AGE`) bounding the retry window.
  Files that fail to parse are also kept instead of deleted: with atomic
  writes a parse failure is almost certainly a torn read of a concurrent
  write.
- **Atomic outbox writes:** the adapter writes outbox files atomically
  (`_atomic_write_json`), so a wrapper reading the outbox can no longer
  observe a torn write.
- **Inbox poller marks seen after parse:** the inbox poller no longer marks a
  file as seen before parsing it: a parse failure (torn read, partially
  written file) is logged and retried on the next poll instead of skipping
  the file forever. A permanently corrupt file is retried on every poll
  (logged at warning level) — deliberately, since with atomic writes this is
  practically unreachable.
- **Quarantine for corrupt inbox files:** bound the retry: after
  `PARSE_FAILURE_LIMIT` (3) failed parses the poller quarantines the file by
  renaming it to `*.corrupt` (content kept for forensics, no longer picked
  up by the `*.json` glob) instead of warning every poll forever. The
  failure counter resets on a successful parse, so a genuine torn read never
  accumulates toward the limit.

### Security
- **Grief-safe identity-claim confirms:** `/unified identity confirm` counts
  attempt strikes only when the sent code matches **none** of the open
  candidate claims on the bridge (two-pass flow). Previously a wrong code
  incremented `attempts` on every same-bridge claim — including unrelated
  bystander claims — so a few wrong codes (or 4 wrong codes + one legitimate
  confirm) could grief all open claims of that bridge into deletion.
- **Private-permission state files:** wrapper state/status/manifest/inbox
  files are now written with `0600` permissions (central `_write_private`
  helper). State files may carry routing secrets/tokens and must not be
  world-readable on a shared host; `write_text` alone left them at the umask
  default (often `0644`).
- **Secret-scanning CI:** added a `gitleaks` GitHub Actions workflow
  (`.github/workflows/secret-scan.yml`) that scans every push and pull
  request for leaked secrets.
- **Inbox symlink rejection:** the inbox poller now rejects symlinks in
  `inbox/<bridge>/` — a symlink could point at `/etc/passwd` or another
  bridge's state file, letting a compromised wrapper read arbitrary files
  through the adapter.
- **Manifest traversal validation:** manifest string fields (`service`,
  `host`) are now validated against path separators and `..` traversal, so a
  malicious manifest can't inject a traversal string that later flows into
  filesystem construction.
- **Strict host key on attachment pull:** SCP attachment pull enforces
  `StrictHostKeyChecking=yes` (fails closed if the remote host is ever
  unknown, closing the SSH-MITM window).
- **Protokoll name sanitization:** protokoll session names are sanitized
  against `../`-traversal so a crafted session name can't escape the
  thread's protokoll directory.
- **Identity-claim codes no longer echoed:** `/unified identity claim` no
  longer echoes the 6-digit code back to the claimer — the challenge secret
  reaches the target bridge only.
- **Attachment media paths confined:** attachment media paths are
  canonicalized and confined to `bridge_dir`, rejecting absolute paths and
  `../`-traversal.

### Added
- **Shared wrapper SDK:** extracted the shared wrapper infrastructure into the
  `wrappers/hermes_bridge_sdk/` package (`BridgeRunner`, manifest/status/
  last_seen/inbox-writer/outbox-loop helpers). imsg-wrapper and talk-wrapper
  now contain only platform-specific logic; the file contract to the adapter
  is unchanged. Documented in `WRAPPER_GUIDE.md` (SDK section).

### Changed
- **Uniform /unified command dispatch:** `_handle_unified_command` now
  dispatches every `/unified` subcommand through a single dispatch dict of
  `_run_*` wrappers with a uniform `(bridge, data, args) -> str` signature.
  Previously each subcommand existed in two places (a dispatch dict entry
  plus an `if/elif` branch), so the two could drift apart. Behavior, help
  text, aliases, and usage strings are unchanged.
- **Cleanup sweep off the event loop:** the blocking media/outbox rglob-stat
  sweep in `_run_cleanup` now runs in a worker thread via `asyncio.to_thread`
  (`_run_cleanup_sync`), so a large media directory can no longer stall the
  adapter's event loop for the duration of the sweep.

### Fixed
- **Seen-set and claim lifecycle cleanup:** processed inbox files are
  discarded from `_seen_files` when unlinked (new `_unlink_inbox_file`
  helper used by all inbox unlink sites), and `_run_cleanup` now
  proactively purges expired `pending_claims` from memory and
  `pending_claims.json`. Previously the seen-set only ever grew over the
  process lifetime, and expired claims lingered in the persistence file
  until a random confirm attempt touched them.
- **reply_map pruning:** `reply_map` now prunes entries older than 7 days
  (and caps at 5000) on save. Previously every inbound appended an entry and
  every save rewrote the whole file — the map grew unbounded (O(n²) over
  time).
- **Unique atomic temp names:** `_atomic_write_json` now uses a uuid temp
  name per write, so two concurrent bridges writing the same persistence
  file can't collide on a shared `<path>.tmp` path (the old predictable
  suffix risked one writer unlinking the other's temp in the error path).
- **Adaptive cooldown enforced:** `cooldown_until` is now enforced — the
  adaptive flush in `_process_incoming` and the silent-digest timer defer
  while a post-flush cooldown is active. Previously the value was set after
  a flush but never read, so a burst right after a flush was dispatched
  immediately (defeating the cooldown's purpose as originally specified).
- **Stable gateway `message_id` for cross-bridge reply chains:** the reply
  map is keyed by the exact id set on the event, so a later
  `reply_to=event.message_id` resolves to the bridge-local id.

### Documentation
- **English headings:** translated the three German section headings in
  `WRAPPER_GUIDE.md` (`Reply-To-Ketten`, `Adaptive Zustandsmaschine`,
  `Member-Deduplizierung`) to English.
- **README JSON schema corrected:** corrected the `README.md` JSON schema
  examples to match the actual implementation: inbox uses a flat `sender`
  (string) and `reply_to` (string), not `from`/`reply_to` objects; outbox
  uses `target` as a string (`<bridge>~<chat_id>`), not a `{chat_id, bridge}`
  object; attachment objects use `url`/`mime`/`size`, not `path`/`mime`.
- **Added this `CHANGELOG.md`.**

## [2026-08-18] — Unified Threads, bridge registry, security hardening

### Bridge Registry
- **Registry-based bridge self-registration:** bridges self-register via
  `registry/*.yaml` manifests; the adapter polls `registry/` every few
  seconds and picks up new/removed manifests at runtime — no config change,
  no restart.
- **System-prompt platform hint:** teaches the agent to address messages as
  `<bridge>~<target>`; every inbound carries a compact routing line
  (`[Message from <sender>, bridge <bridge>, reply to <bridge>~<target>]`).
- **Wrapper self-registration:** wrappers write their own manifest on start
  and remove it on shutdown.
- **Routing fallback:** `send()` validates the target; unroutable targets
  (unknown bridge / wrong format) return a clear `SendResult` error instead
  of silently misrouting.
- **Reactions support** (imsg `--reactions`).
- **`~` separator:** bridge-target separator changed to `~` (resolves the
  legacy `:` ambiguity where `imsg:user@example.com` parsed wrong).
- **Out-of-process cron delivery:** `standalone_sender_fn`.

### Unified Threads — the differentiator
- **One shared session across bridges:** multiple bridges share a single
  agent session through the same JSON-file contract — one conversation
  across iMessage, Talk, and any wrapper. `/unified` commands with `/u`
  alias shortcuts.
- **Five participant modes:** `participant`, `reactive` (mention gating),
  `off` (drop), `silent` (mute/digest — agent reads along, never replies),
  `protokoll` (leader-only session logging with `open`/`close` lifecycle
  rendering a Markdown artifact).
- **Cross-bridge reply chains** via persisted `reply_map.json`.
- **Adaptive state machine:** high-frequency threads flip to digesting and
  buffer messages into a single bundled turn.
- **Member deduplication** via persisted `identity_map.json` — the same
  person joining from two bridges merges into one member with multiple
  addresses.
- **Message relay** mirrors every inbound message to the other member
  bridges so all humans see the full conversation; (bridge, user_id)
  mapping prevents cross-bridge merges.
- **Active-thread switching and one-shot `/unified send`.**
- **Identity-claim challenge-response** to authorize a user-mapping across
  bridges; per-person display name (`/unified set username`); brute-force
  safe confirm codes (wrong attempts invalidate the claim).
- **Unified handles** decouple the on-thread identity from the raw bridge
  identity (`unified~<username>`, agent handle from config).
- **`/u x` exit** pauses a member chat back into the normal per-bridge DM.

