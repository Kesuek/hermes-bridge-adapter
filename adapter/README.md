# Adapter module map

The adapter package is split into small modules with explicit contracts. Each
module owns one concern, keeps its state private and exposes named docking
points. `facade.py` is the single composition root (`BridgeAdapter`); the
domain modules never import the facade or each other across layers.

## Modules (22)

| Module | Layer | Responsibility | Main docking points | Owns state |
|---|---|---|---|---|
| `log.py` | 0 | Logging hub (`bridgeadapter://<module>` targets, sinks) | `get_logger(id)`, `LogModule`, `LogSink`, `FileSink`, `JournalSink`, `StdlibSink` | default hub, sink list |
| `contracts.py` | 0 | Value types, ports and errors (no logic) | `InboundRow`, `GateDecision`, `DeliveryReceipt`, `OutboundMessage`, `RouteDecision`, `RowContext`, `AtomicStore`, `Clock`, `LedgerPort`, `JournalPort`, `OutboxPort`, `GatewaySink`, `FunnelHost`, `CorruptStateError` | – |
| `storage.py` | 0 | Atomic JSON writes, private directories, path guards | `JsonStore`, `mkdir_private`, `ensure_within` | filesystem primitives |
| `config.py` | 0 | Manifest + bridge configuration | `read_manifest`, `load_manifest`, `BridgeConfig`, authz predicate | manifest fields/caps |
| `journal.py` | 1 | Durable flush journal, replay, quarantine sidecar | `FlushJournal`, `QuarantineStore` | journal + quarantine files |
| `funnel.py` | 1 | Single place that orders durable writes per inbox row | `InboxTransaction`, `gateway_accepted` | one transaction object per call |
| `ledger.py` | 1 | Inbound dedup ledger (seen keys, pending ids, command markers) | `Ledger` | `_dedup_map`, `_dedup_corrupt` |
| `registry.py` | 1 | Bridge discovery/reconcile, register/unregister | `Registry` (`reconcile`, `bridges`, `manifest`), `scan_registry` | `_bridges`, `_manifests`, `_bridge_configs` |
| `poll.py` | 1 | Inbox poll loop, parsing, parse retry/quarantine | `Poller` (`poll_once`/`_poll_loop`, `_poll_all`) | `_seen_files`, `_parse_failures` |
| `rules.py` | 1 | Inbound shaping (`inbound_rules`) and mention gating | `Rules`, `Mentions` | pattern cache |
| `delivery.py` | 1 | Delivery evidence (receipts) and reply correlation | `Receipts`, `ReplyMap` | `_reply_map` |
| `send.py` | 1 | Outbox staging/idempotency/promote and platform send API | `Outbox` (`send`, `_write_outbox`, `_promote_staged_outbox`), `SendService` | outbox files, reaction handler |
| `media.py` | 1 | Media tree directories, path resolution/copy, cleanup | `Media` | `media/` tree |
| `unified.py` | 1 | Unified thread store, membership routing, service composition | `UnifiedStore` (`route`, `threads`), `UnifiedService` | `_unified_threads`, `_active_threads`, `_paused_threads` |
| `identity.py` | 1 | Canonical identity map, handle resolution, claims, usernames | `Identity` | `_identity_map`, `_pending_claims`, `_usernames` |
| `relay.py` | 1 | Member mirror relay, progress/handoff markers, GC | `Relay` | relay progress/handoff files, locks |
| `commands.py` | 1 | `/unified` parser and command handlers (pure text replies) | `Commands` | – |
| `protokoll.py` | 1 | Conversation protocol collector and open/close lifecycle | `Protokoll` | `protokoll` slice, artifact files |
| `buffers.py` | 1 | Adaptive buffer machine and flush orchestration | `BufferMachine`, `BufferService` | `_adaptive` slice, claims, pending undo |
| `pipeline.py` | 2 | Inbound workflow gates plus funnel wrapper | `Pipeline` (`run_inbound(ctx)`), `RowContext` gates | `_active_txn` |
| `facade.py` | 3 | `BridgeAdapter`: composition root, lifecycle, compatibility delegations | `BridgeAdapter` | task handles, service references |
| `plugin.py` | 4 | Hermes plugin entry point | `register(ctx)`, `env_enablement_fn`, `check_requirements`, `validate_config`, `_standalone_send` | – |
| `__init__.py` | 4 | Package re-exports (import compatibility) | all legacy names | – |

Helper: `state.py` holds thread-state schema validation and migration helpers
used by the store and journal modules. The compatibility shim `processing.py`
only re-exports the legacy plugin entry points from `facade.py`/`plugin.py`.

## Import rule

Every module may import only from strictly lower layers (and, for the kernel
layer, along the declared infrastructure edges). Layer 0 modules `contracts`
and `log` import only the standard library and nothing from the package. The
rules are enforced mechanically by `tests/test_module_boundaries.py`:

1. **Import layers** — no upward imports; `contracts`/`log` stay stdlib-only.
2. **Self namespace** — a module never reaches another module's symbols
   through its own `self`; collaborators come in through the constructor host.
3. **Single writer** — each shared state attribute is assigned in exactly one
   owner module.
4. **Facade completeness** — the private compatibility surface stays available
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
  `config`, `registry`, `ledger`, `rules`, `media`, `delivery`, `identity`,
  `relay`, `commands`, `protokoll`, `plugin`, `pipeline`, `facade`).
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
