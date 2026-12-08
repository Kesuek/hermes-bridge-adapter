# Changelog

All notable changes to the Bridge Adapter plugin are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- **T-180 — Bridge-qualified allowlist identities:** every inbound
  `SessionSource.user_id` is now ``<bridge>~<sender>`` (e.g.
  ``mail~ronny@rpon.eu``), mirroring the routable ``chat_id`` convention.
  Bridge allowlists can therefore authorize per bridge
  (``mail~…``, ``imsg~…``, ``a2a~<node>``) in one env var; legacy bare
  entries still match (both directions tolerated in
  ``BridgeConfig.is_user_allowed``). Digest dispatches (silent-digest,
  a2a bundles) carry qualified ids too.

### Added
- **T-274 P2 — Mirror dedupe_key:** every unified-thread mirror copy
  carries a stable `metadata.dedupe_key` (hash of the dispatched
  `gateway_msg_id`, propagated verbatim on later hops). `_process_incoming`
  checks inbound `dedupe_key`s against the persisted seen-ledger (the
  `dk~` namespace inside `dedup_map.json`, TTL/cap like T-100): a copy
  that loops back through a re-id-ing wrapper chain (a2a) is dropped
  before any turn, relay or `/unified` command — closes the live
  triple-mirror finding on a2a-only threads.
- **T-274 P5 — Deliver receipts:** every inbound message path returns a
  receipt `{"delivered_to_agent": bool, "drop_reason": str | None}` from
  `_process_incoming` and appends it to
  `<bridge_dir>/delivery_receipts/<bridge>.jsonl` (last 500 lines kept).
  Non-turn paths (mode gates, silence guard, dedupe drops, digest
  buffering, protokoll) receipt `false` + `drop_reason`; a regular turn
  receipts `true`.
- **T-274 P9 — Docs:** UNIFIED_THREADS.md sections for direct sends that
  do NOT fan out into a unified thread, the `unified~<name>:<name>`
  channel-directory id, member-key routing, the mirror dedupe_key
  contract, and the drop-reason matrix.
- **T-061G port:** the a2a echo-loop guard + `reply_expected=False`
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
- **T-094:** `write_private` (SDK) is now atomic — temp file with a uuid
  suffix (T-079 pattern) + `os.replace`. A concurrent reader (the adapter's
  inbox poller) sees either the old or the new file, never a torn write.
  Applies to state, status, manifest and inbox writes; 0600 perms (T-071)
  are unchanged.
- **T-095:** The SDK outbox drain is now at-least-once as documented: a
  failed `send` no longer deletes the file (previously at-most-once) — it
  is retried on the next sweep, with the adapter's 1h outbox cleanup
  (`OUTBOX_CLEANUP_MAX_AGE`) bounding the retry window. Files that fail
  to parse are also kept instead of deleted: with atomic writes a parse
  failure is almost certainly a torn read of a concurrent write.
- **T-096:** The adapter writes outbox files atomically
  (`_atomic_write_json`), so a wrapper reading the outbox can no longer
  observe a torn write.
- **T-097:** The inbox poller no longer marks a file as seen before
  parsing it: a parse failure (torn read, partially written file) is
  logged and retried on the next poll instead of skipping the file
  forever. A permanently corrupt file is retried on every poll (logged
  at warning level) — deliberately, since with atomic writes this is
  practically unreachable.
- **T-098:** Bound the T-097 retry: after `PARSE_FAILURE_LIMIT` (3) failed
  parses the poller quarantines the file by renaming it to `*.corrupt`
  (content kept for forensics, no longer picked up by the `*.json` glob)
  instead of warning every poll forever. The failure counter resets on a
  successful parse, so a genuine torn read never accumulates toward the
  limit.

### Security
- **T-086:** `/unified identity confirm` counts attempt strikes only when the
  sent code matches **none** of the open candidate claims on the bridge
  (two-pass flow). Previously a wrong code incremented `attempts` on every
  same-bridge claim — including unrelated bystander claims — so a few wrong
  codes (or 4 wrong codes + one legitimate confirm) could grief all open
  claims of that bridge into deletion.
- **T-071:** Wrapper state/status/manifest/inbox files are now written with
  `0600` permissions (central `_write_private` helper). State files may carry
  routing secrets/tokens and must not be world-readable on a shared host;
  `write_text` alone left them at the umask default (often `0644`).
- **T-072:** Added a `gitleaks` GitHub Actions workflow (`.github/workflows/secret-scan.yml`)
  that scans every push and pull request for leaked secrets.
- **T-072a:** The inbox poller now rejects symlinks in `inbox/<bridge>/` — a
  symlink could point at `/etc/passwd` or another bridge's state file, letting
  a compromised wrapper read arbitrary files through the adapter.
- **T-072b:** Manifest string fields (`service`, `host`) are now validated
  against path separators and `..` traversal, so a malicious manifest can't
  inject a traversal string that later flows into filesystem construction.
- **T-075:** SCP attachment pull enforces `StrictHostKeyChecking=yes` (fails
  closed if the remote host is ever unknown, closing the SSH-MITM window).
- **T-076:** Protokoll session names are sanitized against `../`-traversal so
  a crafted sitzung name can't escape the thread's protokoll directory.
- **T-077:** `/unified identity claim` no longer echoes the 6-digit code back
  to the claimer — the challenge secret reaches the target bridge only.
- **T-069/T-070:** Attachment media paths are canonicalized and confined to
  `bridge_dir`, rejecting absolute paths and `../`-traversal.

### Added
- **T-090:** Extracted the shared wrapper infrastructure into the
  `wrappers/hermes_bridge_sdk/` package (`BridgeRunner`, manifest/status/
  last_seen/inbox-writer/outbox-loop helpers). imsg-wrapper and talk-wrapper
  now contain only platform-specific logic; the file contract to the adapter
  is unchanged. Documented in `WRAPPER_GUIDE.md` (SDK section).

### Changed
- **T-087:** `_handle_unified_command` now dispatches every `/unified`
  subcommand through a single dispatch dict of `_run_*` wrappers with a
  uniform `(bridge, data, args) -> str` signature. Previously each
  subcommand existed in two places (a dispatch dict entry plus an `if/elif`
  branch), so the two could drift apart. Behavior, help text, aliases, and
  usage strings are unchanged.
- **T-088:** The blocking media/outbox rglob-stat sweep in `_run_cleanup`
  now runs in a worker thread via `asyncio.to_thread` (`_run_cleanup_sync`),
  so a large media directory can no longer stall the adapter's event loop
  for the duration of the sweep.

### Fixed
- **T-089:** Processed inbox files are discarded from `_seen_files` when
  unlinked (new `_unlink_inbox_file` helper used by all inbox unlink sites),
  and `_run_cleanup` now proactively purges expired `pending_claims` from
  memory and `pending_claims.json`. Previously the seen-set only ever grew
  over the process lifetime, and expired claims lingered in the persistence
  file until a random confirm attempt touched them.
- **T-078:** `reply_map` now prunes entries older than 7 days (and caps at
  5000) on save. Previously every inbound appended an entry and every save
  rewrote the whole file — the map grew unbounded (O(n²) over time).
- **T-079:** `_atomic_write_json` now uses a uuid temp name per write, so two
  concurrent bridges writing the same persistence file can't collide on a
  shared `<path>.tmp` path (the old predictable suffix risked one writer
  unlinking the other's temp in the error path).
- **T-080:** `cooldown_until` is now enforced — the adaptive flush in
  `_process_incoming` and the silent-digest timer defer while a post-flush
  cooldown is active. Previously the value was set after a flush but never
  read, so a burst right after a flush was dispatched immediately (defeating
  the cooldown's purpose as specified in T-061).
- **T-073:** Stable gateway `message_id` for cross-bridge reply chains — the
  reply map is keyed by the exact id set on the event, so a later
  `reply_to=event.message_id` resolves to the bridge-local id.

### Documentation
- **T-082:** Translated the three German section headings in
  `WRAPPER_GUIDE.md` (`Reply-To-Ketten`, `Adaptive Zustandsmaschine`,
  `Member-Deduplizierung`) to English.
- **T-083:** Corrected the `README.md` JSON schema examples to match the
  actual implementation: inbox uses a flat `sender` (string) and `reply_to`
  (string), not `from`/`reply_to` objects; outbox uses `target` as a string
  (`<bridge>~<chat_id>`), not a `{chat_id, bridge}` object; attachment
  objects use `url`/`mime`/`size`, not `path`/`mime`.
- **T-084:** Added this `CHANGELOG.md`.

## [2026-08-18] — Unified Threads, bridge registry, security hardening

### Bridge Registry (T-050–T-057)
- **T-050:** Bridges self-register via `registry/*.yaml` manifests; the
  adapter polls `registry/` every few seconds and picks up new/removed
  manifests at runtime — no config change, no restart.
- **T-051:** System-prompt platform hint teaches the agent to address
  messages as `<bridge>~<target>`; every inbound carries a compact routing
  line (`[Message from <sender>, bridge <bridge>, reply to <bridge>~<target>]`).
- **T-052:** Wrapper self-registration: wrappers write their own manifest on
  start and remove it on shutdown.
- **T-053:** Routing fallback: `send()` validates the target; unroutable
  targets (unknown bridge / wrong format) return a clear `SendResult` error
  instead of silently misrouting.
- **T-055:** Reactions support (imsg `--reactions`).
- **T-056:** Bridge-target separator changed to `~` (resolves the legacy `:`
  ambiguity where `imsg:user@example.com` parsed wrong).
- **T-057:** `standalone_sender_fn` for out-of-process cron delivery.

### Unified Threads (T-058–T-068) — the differentiator
- **T-058:** Multiple bridges share a single agent session through the same
  JSON-file contract — one conversation across iMessage, Talk, and any
  wrapper. `/unified` commands with `/u` alias shortcuts.
- **T-059:** Five participant modes: `participant`, `reactive` (mention
  gating), `off` (drop), `silent` (mute/digest — agent reads along, never
  replies), `protokoll` (leader-only session logging with `open`/`close`
  lifecycle rendering a Markdown artifact).
- **T-060:** Cross-bridge reply chains via persisted `reply_map.json`.
- **T-061:** Adaptive state machine: high-frequency threads flip to
  digesting and buffer messages into a single bundled turn.
- **T-062:** Member deduplication via persisted `identity_map.json` — the
  same person joining from two bridges merges into one member with multiple
  addresses.
- **T-063:** Message relay mirrors every inbound message to the other
  member bridges so all humans see the full conversation; (bridge, user_id)
  mapping prevents cross-bridge merges.
- **T-064:** Active-thread switching and one-shot `/unified send` (T-064).
- **T-065:** Identity-claim challenge-response to authorize a user-mapping
  across bridges; per-person display name (`/unified set username`); brute-force
  safe confirm codes (wrong attempts invalidate the claim).
- **T-066:** Unified handles decouple the on-thread identity from the raw
  bridge identity (`unified~<username>`, agent handle from config).
- **T-067/T-068:** `/u x` exit pauses a member chat back into the normal
  per-bridge DM.