# Adapter module map

The adapter package is split into small modules with explicit contracts. Each
module owns one concern, keeps its state private and exposes named docking
points. `facade.py` is the single composition root (`BridgeAdapter`); the
domain modules never import the facade or each other across layers.

## Modules (27)

| Module | Layer | Responsibility | Main docking points | Owns state |
|---|---|---|---|---|
| `log.py` | 0 | Logging hub (`bridgeadapter://<module>` targets, sinks) | `get_logger(id)`, `LogModule`, `LogSink`, `FileSink`, `JournalSink`, `StdlibSink` | default hub, sink list |
| `contracts.py` | 0 | Value types, ports and errors (no logic) | `Envelope`, `Target`, `Copy`, `Command`, `InboundRow`, `GateDecision`, `DeliveryReceipt`, `OutboundMessage`, `RouteDecision`, `RowContext`, `AtomicStore`, `Clock`, `LedgerPort`, `JournalPort`, `OutboxPort`, `GatewaySink`, `FunnelHost`, `CorruptStateError` | – |
| `storage.py` | 0 | Atomic JSON writes, private directories, path guards | `JsonStore`, `mkdir_private`, `ensure_within` | filesystem primitives |
| `config.py` | 0 | Manifest + bridge configuration | `read_manifest`, `load_manifest`, `BridgeConfig`, authz predicate | manifest fields/caps |
| `journal.py` | 1 | Durable flush journal, replay, quarantine sidecar | `FlushJournal`, `QuarantineStore` | journal + quarantine files |
| `funnel.py` | 1 | Single place that orders durable writes per inbox row | `InboxTransaction`, `gateway_accepted` | one transaction object per call |
| `ledger.py` | 1 | Inbound dedup ledger (seen keys, pending ids, command markers) | `Ledger` | `_dedup_map`, `_dedup_corrupt` |
| `registry.py` | 1 | Bridge discovery/reconcile, register/unregister | `Registry` (`reconcile`, `bridges`, `manifest`), `scan_registry` | `_bridges`, `_manifests`, `_bridge_configs` |
| `poll.py` | 1 | Inbox poll loop, parsing once into an `Envelope`, parse retry/quarantine | `Poller` (`poll_once`/`_poll_loop`, `_poll_all`) | `_seen_files`, `_parse_failures` |
| `rules.py` | 1 | Inbound shaping (`inbound_rules`) and mention gating | `Rules.apply(envelope)`, `Mentions` | pattern cache |
| `auth.py` | 1 | Bridge-origin authorization predicate (exact-qualified allowlist, fail-closed); gates side effects, never drops the normal path | `Auth.check(envelope) -> GateDecision`, `Auth.is_allowed(bridge, sender) -> bool` | – |
| `router.py` | 1 | Destination address grammar and per-copy decision (scope `system` included) | `Router.resolve(target) -> Target`, `Router.decide(copy) -> RouteDecision` | – |
| `operator.py` | 1 | Operator gate (env allowlist `BRIDGE_OPERATORS`, exact-qualified, fail-closed) | `Operator.is_operator(qualified_id) -> bool`, `Operator.require(requester, on_behalf_of=None) -> GateDecision` | – |
| `quarantine.py` | 1 | Drop disposition (archive instead of drop) and operator-gated read-only query | `Quarantine.store(...) -> qid`, `Quarantine.query(text, requester, on_behalf_of=None) -> str`, `Quarantine.qid_for(bridge, data)` | quarantine entries directory |

| `infobox.py` | 1 | Command-result store for commands without a bridge reply path (LLM origin) and operator-gated read query | `Infobox.record(requester, target, command, ok, result, text="") -> dict`, `Infobox.entries(since_seq=0, limit=50)`, `Infobox.query(text, requester, on_behalf_of=None) -> str` | `infobox.json` (bounded ring) |
| `delivery.py` | 1 | Delivery evidence (receipts) and reply correlation | `Receipts`, `ReplyMap` | `_reply_map` |
| `send.py` | 1 | USER delivery only: outbox staging/idempotency/promote and platform send API | `Outbox` (`send`, `_write_outbox`, `_promote_staged_outbox`), `SendService` | outbox files, reaction handler |
| `media.py` | 1 | Media tree directories, path resolution/copy, cleanup | `Media` | `media/` tree |
| `unified.py` | 1 | Member management, fan-out (`expand`), copy-key durability | `UnifiedStore` (`expand`, `threads`), `expand_thread`, `UnifiedService`, `Relay` | `_unified_threads`, `_active_threads`, `_paused_threads` |
| `identity.py` | 1 | Canonical identity map, handle resolution, claims, usernames | `Identity` | `_identity_map`, `_pending_claims`, `_usernames` |
| `commands.py` | 2 | Token-bounded `/unified` parser and command handlers (pure text replies); owns the out-of-process system execution context (fail-closed unified-state load) | `parse(text) -> Command`, `Commands`, `run_system_message(bridge_dir_or_host, extra, chat_id, message, ...) -> dict` | – (offline context has its own local state view) |
| `protokoll.py` | 1 | Conversation protocol collector and open/close lifecycle | `Protokoll` | `protokoll` slice, artifact files |
| `buffers.py` | 1 | Adaptive buffer machine and flush orchestration (LLM path only) | `BufferMachine`, `BufferService` | `_adaptive` slice, claims, pending undo |
| `pipeline.py` | 3 | Inbound workflow gates plus funnel wrapper | `Pipeline` (`run_inbound(ctx)`), `RowContext` gates | `_active_txn` |
| `standalone.py` | 3 | Thin out-of-process cron ingress — forwards the message into `commands.run_system_message` (no state, no execution) | `Standalone.deliver(chat_id, message, ...)` | – |
| `facade.py` | 4 | `BridgeAdapter`: composition root, lifecycle, compatibility delegations | `BridgeAdapter` | task handles, service references |
| `plugin.py` | 5 | Hermes plugin entry point | `register(ctx)`, `env_enablement_fn`, `check_requirements`, `validate_config`, `_standalone_send` | – |

Helpers: `state.py` holds thread-state schema validation and migration
helpers used by the store and journal modules. The compatibility shim
`processing.py` only re-exports the legacy plugin entry points from
`facade.py`/`plugin.py`; `__init__.py` is the package re-export surface.
`Quarantine.store(...)` always returns the qid and never raises on archive failure: the dropped inbox row is unlinked regardless. Successful stores append an infobox entry (`requester="quarantine"`, `command="quarantine"`, `ok=True`, text of the dropped message); a mkdir/write failure emits a qualified error log (`step=mkdir|write`, qid, path, reason, detail, error) and appends an infobox error entry (`command="quarantine_error"`, `ok=False`) — best-effort, so infobox failures never break the drop.


## Message flow (Stage E)

```
EXTERN (bridge):  poll -> auth -> rules -> ledger -> commands.parse -> router.resolve
INTERN (llm):     facade.send -> commands.parse -> router.resolve
INTERN (unified session): agent send -> commands.parse -> router.resolve
OUT-OF-PROCESS:   standalone -> plain messages only (all /unified commands refused) -> router.resolve

router (user)     -> send/outbox (USER delivery)
router (llm)      -> buffer -> journal -> flush -> SessionSource + handle_message
router (unified)  -> unified.expand -> parallel forward copies -> router.decide -> send | buffer
router (system)   -> operator gate -> quarantine.query | infobox.query (read-only) -> reply via router/send
router (drop)     -> quarantine.store -> drop receipt (quarantine_id) -> row settles F1
```

- **`Envelope`** is the immutable data contract: `poll` parses the wrapper
  JSON once and fills typed fields; the opaque wrapper dict stays in
  `Envelope.raw` and is read only by `poll`/`pipeline`/`delivery`
  (enforced by the boundary test).
- **`auth`** runs only for `origin == "bridge"` as a fail-closed predicate that
  gates side effects; it never drops a row by itself. Internal origins go
  straight into the router. **`router`** is the only module that parses
  address syntax (`<bridge>~<target>`, `unified~<name>`, `llm`) and validates
  `target_format`. **`send`** receives a resolved target and never parses
  addresses or multicasts.
- **Gate precedence (authorization):** auth is a predicate, not a terminal
  drop. Explicit drop gates (unroutable/invalid target, drop-only inbound
  rules, unified mode `off`) win over the gateway fall-through: an
  unauthorized bridge sender hitting one of those endpoints is quarantined or
  dropped before the gateway. All other unauthorized rows are never dropped
  by the adapter and fall through to the core gateway (pairing/decline).
- **`unified`** stores members; fan-out is a pure address comparison. Every
  member address except the exact origin address gets a **new** forward
  message authored by the unified module (`origin="unified"`,
  `sender="unified~<thread>"`, text `<author_label> wrote: <text>`), each with
  its own `copy_key`. A person's own second address still receives the
  forwarding (no person-label skip); the identity map only supplies the
  display label (username if set, else qualified origin address; system
  origins use `cron wrote:` / `llm wrote:`). **`commands.parse`** runs on every
  ingress path before routing.
- **`buffers`** lives only on the LLM path; user copies are written directly
  to the outbox and never buffered.
- **Router drop = quarantine, never silent discard.** A router drop and a
  drop-only `inbound_rules` gate archive the row first:
  `quarantine.store(...)` writes `quarantine/<qid>.json` atomically (message
  header, `reason`, `detail`, the row's personal log excerpt, up to 40 lines)
  and the drop receipt carries `quarantine_id`. The row always settles F1
  (unlink, no retry). QIDs are collision-resistant
  `<bridge>~<stem>-<sha256[:24]>` (legacy qids stay readable); `show`/`log`
  validate the QID shape and resolve through `ensure_within` (symlink-safe).
  Archive failures are accepted loss: the row is still dropped, a qualified
  error is logged (`step=mkdir|write, qid, path, reason, detail, error`) and an
  infobox `quarantine_error` entry is written (a successful store records a
  `quarantine` entry). The log trace is bound per ingress as
  `<qid>:<nonce>` (cleared in the row's `finally`), so duplicate ids/retries
  never share a trace ring.
- **Router scope `system` (grammar `system~<module>`).** v1 modules are
  `system~quarantine` and `system~infobox`; unknown/empty modules drop as
  `invalid_target` (and are quarantined). A bridge message starting with
  `system~<module>` is answered only for an allowlisted sender: the module's
  `query(text, requester=<bridge>~<sender>, on_behalf_of=sender)` runs and
  the answer goes back as a normal USER message over the router/outbox path.
  An unauthorized sender falls through to the gateway like any other
  unauthorized message (no query, no leak).
- **Operator gate.** `operator` reads `config.extra["operators"]` first, then
  the **profile-scoped** `BRIDGE_OPERATORS` (comma-separated qualified ids
  `<bridge>~<id>`) at call time; fail-closed (unset/empty means nobody is an
  operator, and a missing value never inherits another profile's list).
  Effective requester: bridge origin = the sender; LLM origin = its
  `on_behalf_of` (denied when absent); cron/system = internal, allowed.
  Every decision logs `bridgeadapter://operator: allowed|denied origin=<o>
  bridge=<b> has_on_behalf_of=<bool>` at INFO; the raw `requester=` /
  `on_behalf_of=` identifiers are DEBUG-only.
- **Profile-scoped settings.** Bridge dir, poll interval, agent handle and
  bridge allowlists read `config.extra` first and otherwise the active
  profile's secret scope (`get_scoped_secret` / `seed_extra_from_env`), never
  an unscoped process environment value from another multiplexed profile.
  `Operator` lists are per-profile. Operator decisions for LLM requester=llm
  therefore stay within the profile that owns the bridge directory.
- **LLM query hooks (in-context, no outbox write):**
  `BridgeAdapter.system_query(text, on_behalf_of=None, requester="llm")`
  forwards to `quarantine.query(...)` and `BridgeAdapter.infobox_query(...)`
  forwards to `infobox.query(...)` (both with `requester="llm"`,
  `on_behalf_of=<qualified user id or None>`) and return the answer text to
  the agent session. A non-operator gets exactly
  `You are not authorized to use this module.` and nothing else. The plugin
  also registers the `bridge_inspect` tool (toolset `bridge-adapter`) for
  agent turns on this platform: `module` is `quarantine` or `infobox`,
  `query` uses the module's read-only query syntax. The handler derives
  `on_behalf_of` from the current bridge session (`ACTOR_ID`/`USER_ID`) and
  ignores any caller-supplied identity; non-operators get the normal denial.
- **Infobox (`infobox`).** `/unified` commands executed from an LLM session
  have no bridge reply path: their result (seq, ts, requester, target,
  command, ok, result, text) is appended to the bounded ring
  `<bridge_dir>/infobox.json` instead of being sent as a bridge reply, and the
  agent pulls results via `infobox_query` / `system~infobox`
  (`list [since <seq>] [limit <n>]`, `show <seq>`), operator-gated like
  quarantine. Bridge-origin commands still reply over the outbox; their reply
  target is validated before the handler runs.

## Import rule

Every module may import only from strictly lower layers (and, for the kernel
layer, along the declared infrastructure edges). Layer 0 modules `contracts`
and `log` import only the standard library and nothing from the package. The
rules are enforced mechanically by `tests/test_module_boundaries.py`:

1. **Import layers** — no upward imports; `contracts`/`log` stay stdlib-only.
2. **Self namespace** — a module never reaches another module's symbols
   through its own `self`; collaborators come in through the constructor host.
3. **Single writer** — each shared state attribute is assigned in exactly one
   owner module (`commands` keeps the offline execution context's own local
   state view, as the former `standalone` host did).
4. **Opaque raw JSON** — `Envelope.raw` is referenced only by `poll`,
   `pipeline` and `delivery`.
5. **Facade completeness** — the private compatibility surface stays available
   on `BridgeAdapter`.

## Standard interfaces

- Value types are frozen dataclasses in `contracts.py`; ports are `Protocol`s.
- A gate has the uniform shape `(ctx: RowContext) -> GateDecision`, where
  `GateDecision()` means pass and a non-`None` `drop_reason` is a terminal
  drop carrying its receipt.
- A service takes named dependencies (or the host collaborator) in its
  constructor, never reads environment variables directly, and reports
  through ports (`AtomicStore`, `Clock`, sinks).
- State belongs to exactly one module; every other module reads or mutates it
  through that module's public methods.
- Each module logs through `log.get_logger("<module-id>")` with its canonical
  module id (`unified`, `send`, `journal`, `poll`, `buffer`, `funnel`,
  `config`, `registry`, `ledger`, `rules`, `auth`, `router`, `operator`,
  `quarantine`, `infobox`, `media`, `delivery`, `identity`, `commands`, `protokoll`,
  `standalone`, `plugin`, `pipeline`, `facade`).
- Durable ordering of inbox rows stays exclusively in `funnel.py`
  (`InboxTransaction`); no other module promotes, unlinks or pops a row.

## Adding a new gate or service

1. Pick the owning concern and place the module in the layer table of
   `tests/test_module_boundaries.py`.
2. Declare its types/ports in `contracts.py` if it crosses a module boundary.
3. Give it state only if it owns that state; initialize it in the service
   constructor and add the attribute to `STATE_OWNERS` in the boundary test.
4. Wire it in `facade.py` (composition) and add a thin delegation if legacy
   callers/tests expect a private method name on `BridgeAdapter`.
5. Add focused tests; run the full suite and the boundary test.

## Known limitations

- **Inbound attachments: Hermes cache for the LLM, bridge media for everything
  else.** Wrappers deliver attachments as files under
  `<bridge_dir>/media/<bridge>/incoming/` (inbox `attachments[].url` is
  relative to the bridge directory). The adapter canonicalizes the path and
  rejects escapes from `bridge_dir`, then caches a validated copy via the
  gateway's `cache_media_bytes_async` helpers and puts that Hermes-cache path
  in `MessageEvent.media_urls` for the agent/vision/STT/document path. The
  original bridge path stays untouched in `raw_message["attachments"]` for
  forwarding, retry and quarantine; the target wrapper reads only relative
  bridge paths under `media/<bridge>/outgoing/`. Invalid/oversized media is
  skipped with a warning (the text turn still runs). On older cores without
  the unified byte-cache helper the adapter falls back to the bridge path.
  Unified-thread fan-out to other members copies each original bridge
  attachment into `media/<target_bridge>/outgoing/` and puts that relative
  path in the target outbox; the sender's bridge file stays in place.
  HEIF/HEIC inbound images (common from iMessage, often named `.jpg`) are
  normalized to a bounded JPEG (max 2048px, EXIF orientation applied) in the
  agent cache so previews can decode the cached `.jpg` and provider requests
  stay below size limits; the bridge original remains untouched.
- **Inbound dedup ledger and reconnect.** `dedup_map.json` persists confirmed
  ids (`<bridge>~<local_id>`), mirror dedupe keys (`dk~<key>`) and durable
  command markers (`cx~<marker>`, pinned against TTL/cap). Writes are
  two-phase: pending `pi~`/`pk~` records are written before dispatch and do
  not suppress retries; confirmation happens only after the pipeline succeeds.
  The ledger is loaded on connect, so confirmed ids stay suppressed across
  adapter rebuilds/reconnects and process restarts (TTL 7 days, cap 5000).
  Messages without a wrapper id or `metadata.dedupe_key` stay at-least-once,
  as does a crash between gateway handoff and confirmation. A corrupt ledger
  fails closed. (Hermes' in-memory `MessageDeduplicator` is shorter-lived and
  platform-specific; the bridge adapter keeps its persistent ledger.)
- **`holds_unadmitted_input()` is an in-flight handoff guard only.** It returns
  True only while `await handle_message(event)` (direct message or silent
  digest dispatch) is in progress, bounded to 30 seconds so a hung handler
  cannot block an idle restart forever. Persisted buffers, digest windows,
  flush-journal batches and pending undo/quarantine/claim files are
  restart-recoverable and deliberately do not hold the restart.
- **Log privacy levels.** Invalid targets, unauthorized senders and operator
  decisions are logged at WARN/INFO without target addresses or sender
  identifiers (only reason and bridge/origin). The full raw detail is emitted
  at DEBUG only. The per-row log trace (`log_excerpt` in quarantine entries)
  captures INFO and above, never DEBUG, so enabling debug logging cannot leak
  raw addresses into a quarantine archive. The quarantine file's `detail`
  keeps the raw text for operator-only `system~quarantine show` analysis.
- **Gateway admission disposition (`ACK`/`DROP`/`RETRY`).** With a Hermes core
  that exposes `MessageEvent.gateway_status` and `gateway_drop_reason`, the
  adapter follows the public disposition: `ACK` settles as delivered, `DROP`
  writes a negative delivery receipt (`drop_reason`) and retires the row
  without replay, and `RETRY` retains it for the next poll. Older cores without
  the public properties use an interim fallback: a normal return from the stock
  gateway with an installed handler is treated as accepted (no handler stays
  not accepted). `wait_for_gateway_admission = True`
  makes the poller wait for a busy FIFO admission behind a pending media
  capture before retiring the row; silent-digest flushes treat a gateway
  `DROP` as terminal. The disposition is process-local admission, not a
  durable acknowledgment or turn outcome.
- **Standalone (cron) is plain-message ingress only.** Out-of-process ingress
  forwards the message to the commands module; **every** `/unified` command
  (including `/unified create`) is refused with an error dict
  (`… not supported out-of-process (only plain messages are routed)`).
  Rooms and invites are created once through the adapter command path (e.g.
  the setup step when a cron job is created), never by a recurring cron
  delivery. A thread without members (or whose invitees have not joined yet)
  rejects cron sends with `has no members` until someone runs
  `/unified join <name>`. There is therefore no out-of-process writer for
  `unified_threads.json` (no lease/second writer); plain-send routing loads
  the state fail-closed (corrupt state → error, bytes untouched) and may use a
  snapshot if the adapter updates a room concurrently.
- **Idempotency contract (best effort, outbox lifetime).** `idempotency_key` is
  opt-in on the direct outbound API (`Standalone.deliver(..., idempotency_key)`
  for plain sends; wrapper send API). Keys use typed namespaces
  (`direct`/`fanout`) and a conflict (same key, different target/payload) or
  corrupt record fails closed (`error_kind="idempotency"`). The guarantee is
  **best effort while the relay file exists in `outbox/`**: no durable ledger
  outlives wrapper drain/cleanup, and there is no exactly-once across an
  external provider. The registered cron hook does not accept or pass an
  idempotency key (the host API first needs a stable occurrence key); callers
  that need retry keys use the direct API. Legacy direct records
  (`relay-<sha256(key)>.json`) are read-only.
- **Inbox is trusted by design.** Wrapper files under `inbox/<bridge>/` are
  local (`0600`, same process trust boundary). The adapter performs no
  provenance check on `metadata.dedupe_key`; an untrusted local writer could
  confirm or poison a global dedupe key. Hardening is a ticket if the inbox is
  ever moved outside the trusted boundary.
- **Commands from cron are refused, not executed.** The one-time room setup
  uses the adapter command path. Direct-add vs. invite syntax:
  `/unified create <name> invite <addr> ...` sends invite messages (the
  invitee joins with `/unified join <name>`); `/unified create <name> <addr>`
  (no `invite` keyword) is the legacy direct-add which makes the addresses
  members immediately.

## Breaking change: identity map v2 (qualified addresses)

The identity map moves from bare account ids (`aliases` / `wrappers`) to
qualified addresses:

```json
{
  "alice": { "addresses": ["imsg~u1", "talk~u2"] }
}
```

Bare ids are not bridge-unique (the same local id on two bridges is two
different people) and are no longer resolved. On load, the previous shape is
handled best-effort: v1 `wrappers` entries are normalized in memory to
qualified addresses; bare ids from v1 `aliases` and legacy alias lists are
preserved on disk with a warning but ignored for resolution until migrated.
New writes carry qualified addresses only.

**Upgrade checklist:**

1. Back up `identity_map.json` and `unified_threads.json`.
2. Re-run `/unified identity claim` for any accounts that were linked only
   through bare aliases so they are stored as `bridge~id` addresses.
3. **Unified teams created before the upgrade may need to be re-formed:**
   members whose identity link existed only through bare aliases are
   unresolved, and stored member `person` snapshots can be stale. Check each
   thread's members and, where needed, recreate it (`/unified create <name>`
   with direct-add addresses, or `/unified create <name> invite <addr> ...`
   to send invites that require `/unified join <name>`) or have members
   re-join the existing thread.
