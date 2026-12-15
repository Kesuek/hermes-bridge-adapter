# Buffer Lifecycle Specification

Binding contract for the review-rewrite round (revision 3.2). Revision 2
(`f2e5cfd`) failed an independent contract review; the rework landed as
concurrent revisions 3/3.1 and this revision completes and corrects
them. Behavioral changes are checked against the invariants and the
crash matrices below. Reviewers review against THIS document, not
against the previous implementation.

**Revision-3.2 delta (atop the concurrent 3/3.1 commits):** the J5
entry-level mid-confirmed restore filter is removed — it would have
retired confirmed-buffered-but-undelivered timer-flush entries (loss) and
never covered entry-flush batches; the J4 `delivered` mark is the only
batch-level delivery evidence, and the residual windows are exactly W-A
and W-L (§9). Migration rules tightened: adoption preference, pure-legacy
overlap, restartability (J10/J11). Engine recovery ids are per-entry
synthetic ordinals (I3) — identical twins recover as two deliveries, and
the tombstone retires only per-entry. L7 states the honest
`min(TTL, cap-pressure)` horizon. The crash matrix covers the buffered
path, timer failures, mark/removal failures and no-recipient cells; the
state machine pins guard priority and the silent-only timer scope; a
mapping of the review's nine findings is added at the end.

## 0. Surfaces, durability scope, conventions

**Surfaces (complete list):**

1. Adapter adaptive state machine and mode gates (`adapter/buffers.py`,
   `adapter/processing.py`, unified threads state).
2. Adapter processing funnel and two-phase ledgers (`adapter/processing.py`,
   `adapter/ingress.py`, dedup map).
3. Adapter flush journal (`unified_flush_journal.json`).
4. Wrapper-side a2a digest engine and emissions ledger
   (`wrappers/hermes_bridge_sdk/a2a_digest.py`).

Everything else is out of scope for the rewrite.

**Durability scope:** "durable" means atomic temp-file + rename. The
guarantees cover **process crash only**; power-loss/FS-failure durability
is explicitly out of scope (no fsync contract). Every state file has
exactly one current schema (section 1) and the legacy schemas accepted on
read (section 1, "Legacy read schemas"); anything else is corrupt (W3).

**Conventions:** the adapter is a single asyncio loop with a single poll
consumer. Section 11 defines the concurrency contract that follows from
this. The deterministic thread mode identifier `protokoll` is a schema
value; prose uses "protocol".

## 1. Durable state files and schemas

| File | Owner | Content |
|---|---|---|
| `unified_threads.json` (S) | adapter | per-thread adaptive state: `state`, `buffer[]`, `digest_until`, `cooldown_until`, timestamps; buffer entries are `{ts: number, sender: string, text: string, mid?: string, euid: string}` where `mid` is the bridge-qualified message id; `prot.messages[]` entries are `{ts, sender, sender_name, text, mid?, euid}` |
| `dedup_map.json` (D) | adapter | two-phase ledgers: `dk~<key>` confirmed dedupe keys, `pk~<key>` pending dedupe keys, `pi~<bridge>~<id>` pending dispatched ids, `<bridge>~<id>` confirmed dispatched ids |
| `unified_flush_journal.json` (J) | adapter | `{"batches": [{bid, name, entries: [{ts, sender, text, mid?, euid}], window, bridge, ts, delivered?: true}]}` — one entry per in-flight or pending-confirmation dispatch, never overwritten by a sibling |
| `a2a_digest_states.json` (E1) | wrapper engine | per-peer digest state + disposition ring |
| `a2a_digest_emissions.json` (E2) | wrapper engine | `{"records": [{peer: string, bundle_id: string, ts: number, chat_type?: string, entries: [{id?: string, sender: string, text: string, ts: number}]}]}` — persisted BEFORE the bundle file exists |

**Legacy read schemas (accepted on read, migrated on first write):**
buffer/protokoll/journal entries without `mid`/`euid` are accepted; on
their first persist after this revision they gain the durable occurrence
id (I4). Emissions records without `chat_type` default to `direct`.
Entries missing required fields are corrupt (W3), not migrated.

## 2. Write and read invariants (all files above)

- **W1 (atomic write):** every write is atomic (temp file + rename in the
  same directory). A reader never sees a torn file. Applies to S, D, J,
  E1, E2 and every bundle/message file this spec covers.
- **W2 (checked write, abort semantics):** every durable write whose
  failure would change what the next crash loses MUST be checked. On
  failure the caller rolls the in-memory state back to the last durable
  state and aborts the transition (raise / skip pass). No "best effort
  continue" past a failed W2-relevant write. This includes state writes,
  ledger writes, journal writes and the unlink decision (F5). Delivery
  receipts (`delivery_receipts/<bridge>.jsonl`) and similar bookkeeping
  stores with no crash-loss semantics (reply map, identity map) are
  best-effort diagnostics OUTSIDE W2: their failure is logged and never
  changes a delivery verdict.
- **W3 (schema-strict read, fail closed):** a read returning data that
  violates the current schema of section 1 (wrong types at any nesting
  level, missing required fields, invalid encoding) fails closed: the
  file's bytes are preserved unchanged, the consuming operation aborts,
  nothing is overwritten. Only "file missing" reads as empty. Corrupt S,
  D, E1 or E2 block the operations that would mutate them.

## 3. Identities

- **I1 (qualified message id):** a message id is `(bridge, mid)`, stored
  and compared in the qualified form everywhere.
- **I2 (occurrence identity):** every buffered/journalled/collected
  occurrence gets a **durable unique entry id (`euid`, uuid4)** assigned
  before its first acknowledgement, persisted across state, journal and
  replay. Replay and re-arm dedupe on `euid`. Two occurrences with
  identical sender/text/timestamp are two distinct messages (distinct
  `euid`).
- **I3 (stable recovery id, legacy only):** a legacy tombstone entry
  without an id gets a durable synthetic occurrence id, distinct per
  ENTRY: the hash over the fields the legacy pending format actually
  carries (`(peer, text)` — sender/ts are not part of that format) plus
  the entry's ordinal in the canonical merged order, stamped into the
  tombstone at merge time (order frozen once written; determinism in
  §10). Two id-less entries with identical content are therefore TWO
  occurrences and recover as TWO deliveries — the one-delivery collapse
  of a bare content hash is banned. The recovery identity is used
  consistently by the take filter, the progress marking and the re-write.
  A source that cannot be consistently ordered (corrupt) fails closed
  (W3) and blocks recovery until repaired. Honest residual: whether an
  original pre-crash dispatch of an id-less legacy bundle already reached
  the core is unknowable (no disposition evidence existed pre-upgrade) —
  recovery re-delivery of such content is accepted at-least-once, bounded
  to legacy data, and named in §10.
- **I4 (persisted discriminator):** the first persist of a migrated
  occurrence writes its `euid` into the owning state/journal — the
  discriminator survives restarts.
- **I5 (id-less inbox rows):** SDK-written inbox rows always carry a
  stable id stamped at write time — the SDK inbox writer stamps
  `data["id"]` with the file-name id when the payload carries none, so
  file name and payload id are the same value. Rows without any
  identifier (manual drops, legacy) are at-least-once with possible
  duplication across crashes — explicitly bounded, documented behavior,
  never silently consumed. A wrapper re-using ids/file names collapses
  its own rows (same trust class as a forged mid): uniqueness per row is
  the wrapper contract.

## 4. Two-phase ledgers (D)

- **L1 (pending does not suppress):** pending entries (`pk~`, `pi~`) never
  cause a drop. Only confirmed entries suppress a retry.
- **L2 (confirm on durable consume):** promotion happens exactly when the
  message reached a durable outcome: dispatched (`handle_message` returned
  without exception — the observable positive handoff), durably buffered,
  durably collected, or an intentional deterministic drop.
- **L3 (release on abort):** exception or cancellation releases every
  pending entry of that call; the retry re-stamps them.
- **L4 (immediate confirm for durable branches):** branches that write the
  message content into a durable state file promote the id immediately
  after that persist succeeds. **L6 closes the remaining window.**
- **L5 (already-buffered check):** the mid-based replay check compares
  only entries that are NOT yet delivered (`dispatched` ledger copies are
  excluded) — a confirmed single-dispatch ledger copy never suppresses a
  retry.
- **L6 (confirm-before-unlink, single atomic record):** the inbox row is
  unlinked only after (a) the durable outcome is persisted (state write
  succeeded) and (b) ALL confirmations of the call are persisted in ONE
  atomic `dedup_map.json` write. The gates additionally recover
  suppression evidence from the durable state itself (mid in buffer /
  protocol, I1), so a crash between the state write and the ledger write
  still reads as a duplicate. Each partial-promotion boundary is a test
  case.
- **L7 (retention horizon, honest):** pending entries are NEVER pruned by
  TTL or cap while their inbox row, journal batch or state entry can be
  retried. Confirmed entries are pruned by TTL (adapter default 7 days,
  hard cap 5000) and under cap pressure evict confirmed entries first,
  oldest first — a confirmed entry CAN be evicted before its TTL elapses.
  The guaranteed dedupe horizon is exactly `min(TTL, age at which cap
  pressure evicts)`, NOT the TTL alone; beyond that horizon redelivery is
  possible and documented. The wrapper engine's bounded stores are
  backstops with the same honest horizon: a full emissions ledger (cap
  50) blocks publishing rather than trimming unresolved records, and the
  disposition rings (256) only guard ack-retries — recovery progress
  stays durable in the tombstone, unbounded. Cap/horizon behavior is
  pinned by test.

## 5. Flush journal (J)

- **J1 (journal before commit):** the batch is durably journalled BEFORE
  the emptied buffer state is persisted (crash windows in the matrix).
- **J2 (checked journal write):** a failed journal write blocks the flush
  commit: rollback to the pre-flush snapshot + raise (row stays). No
  emptied state is persisted without its journal batch.
- **J3 (batch identity, serialized mutations):** every batch carries a
  unique `bid`. The adapter is a single asyncio loop; every journal
  read-modify-write is synchronous (no await inside the RMW), so journal
  mutations cannot interleave mid-sequence. A pop removes exactly its
  `bid` and re-checks the content it removes.
- **J4 (delivery commit is two-step; one retirement rule):** after an
  explicitly positive handoff (`handle_message` returned without
  exception) the batch is first durably MARKED `delivered` (atomic J
  write), then physically removed — lazy removal after the mark is safe,
  eager preferred. A failed mark write does not undo the delivery (the
  handoff happened) but leaves the batch unmarked: the next attempt
  repeats the checked mark; if the process dies first, the confirm→mark
  window of §9 applies (at-least-once). A missing thread, recipient or
  handler is NOT a positive handoff: the batch is re-armed with a
  warning. **One retirement rule for every re-arm:** the batch retires
  exactly when its content is durably represented elsewhere — an
  euid-identical copy in a successfully persisted state (funnel F2 pops
  it; timer re-arm pops it on its checked persist success) — and until
  then it is retained and resolved at the thread's next flush attempt
  (J7, final paragraph). A re-arm persist FAILURE retains the batch; it
  is the only durable copy (J7). A thread deleted while pending keeps
  its batch until the replay re-arms it into the name-keyed state; a
  re-created same-name thread resumes it; the content is never silently
  discarded. A crash between mark and removal is safe: the replay skips
  `delivered` batches and removes them.
- **J5 (replay ordering; the delivered mark is the evidence):** the replay
  merges all non-`delivered` batches into the state, PERSISTS the state,
  and only then removes the journal file. A failed replay persist keeps
  the journal. The persistent `delivered` mark of J4 is the ONLY
  batch-level delivery evidence at replay time: an unmarked batch is
  always restored — a confirmed ledger key of an entry is NOT delivery
  evidence, because buffer-time confirms (L4) use the same bare confirmed
  keys and a key match cannot distinguish delivered from durably
  buffered. (The interim revision's entry-level mid-confirmed restore
  filter is therefore removed: it would retire confirmed-buffered-but-
  UNdelivered timer-flush entries — loss — and has no effect on
  entry-flush batches, whose pre-note entries never carry the row's mid.)
  Merge fallback for the migration window: an euid-carrying side and an
  id-less side match on legacy identity (`(mid, sender, ts)`,
  respectively `(sender, text, ts)` for mid-less entries); the copy whose
  identity is already persisted is adopted and a second identity never
  comes into existence for the same occurrence — prefer the state copy;
  if only the batch copy carries a persisted euid (replay crashed after
  stamping J, before persisting S), the state copy adopts it at the
  replay persist. Two id-less sides (pure-legacy overlap) match by the
  same exact legacy identity and are ONE occurrence — where a genuine
  twin pair cannot be excluded, this stays the legacy-equal collapse,
  bounded to the upgrade transition (W-L), never applied post-migration
  (I2), pinned by test (§12). S-internal twins are never merged: euid
  stamping is per-copy (I4) — distinct euids, both delivered.
- **J6 (corrupt journal):** an unreadable/corrupt journal fails closed:
  new flushes abort (J2), the bytes stay untouched, manual repair.
- **J7 (authoritative copy on state-write failure):** if the emptying
  state persist fails after a successful journal write, the DISK STATE
  was never modified (the write failed) — it remains the authoritative
  copy with the entries. The in-memory state rolls back to match it, the
  batch is popped (redundant evidence), and the caller raises (row stays
  for retry). A crash before the pop leaves the batch in J; the replay
  merges by euid onto the intact disk buffer → no-op, journal cleared.
  If the follow-up re-arm persist ALSO fails (unresolved batch): the next
  flush attempt for the thread resolves covered batches first (euid-merge
  no-op → checked persist → pop) before it journals new material.
- **J8 (supersession on confirmed delivery):** a confirmed delivery
  retires every journal batch whose entries are a subset of the delivered
  batch's entries (euid-set inclusion), with checked persistence. It never
  retires batches with uncovered entries.
- **J9 (replay concurrency):** the replay runs before the poll loop starts
  (adapter connect) and is synchronous; no flush can observe a
  half-applied replay.
- **J10 (migration is restartable):** the migration sequence is: load S
  (fail closed) → load D → replay J per J5 → start tasks. Every crash
  point re-runs the same deterministic procedure: an euid assigned only
  into a successfully persisted state is an identity (I4); unpersisted
  euids re-assign freely; an adopted match is idempotent; the journal
  file is only removed after the replay persist succeeded (§9 replay
  rows).
- **J11 (no content identity):** matching beyond `euid` happens ONLY in
  the J5 migration fallback — exact tuple equality, never heuristics,
  never cross-thread. Forward replay, re-arm and dedupe never match on
  content (I2; the pre-revision sender/text/timestamp replay dedupe is
  retired).

## 6. Funnel transaction

- **F1 (success):** promote pending dedupe key → confirm pending ids —
  all promotions in ONE atomic `dedup_map.json` write (L6) → if a flush
  context is present: durably mark its batch delivered (J4) → then unlink
  the row → then physically remove delivered batches (lazy removal is
  safe; eager removal preferred). **The atomic confirm-write (L6) is the
  point of no return:** exceptions after it never re-arm — they are logged
  and handled best-effort (unlink retry, lazy journal removal); the
  delivered mark plus the confirmed ledger cover the content.
- **F2 (exception/cancellation):** release pending dedupe key → release
  pending ids → re-arm the flush context (euid-merge, persist, pop batch)
  → re-raise. Cancellation handled explicitly.
- **F3 (terminal drop):** a deterministic gate dropping the assembled
  bundle after a flush consumed the buffer re-arms the context.
- **F4 (single place):** exactly one funnel; no gate releases/confirms
  ledger entries independently, except L4's immediate confirms.
- **F5 (unlink ordering):** the inbox row is never unlinked before the
  durable outcome and its confirmations are safe (L6). Every actual
  write/unlink boundary in F1/F2 is an enumerated test case.

## 7. Mode gates

- **G1 (silent/participant buffering):** pre-note snapshot → note →
  journal (if flush, J1/J2) → persist. Persist failure: rollback + raise
  — silent never dispatches raw text (read-only contract), participant
  keeps the row for retry; the journal batch pops per J7 (disk state is
  the authoritative copy).
- **G2 (already-buffered replay):** per L5/L6, using the state-carried
  qualified mid.
- **G3 (protocol collect):** same pattern with `prot.messages` as the
  durable target; failed persist rolls the in-RAM append back before
  raising; the id is confirmed only after the persist succeeded.
- **G4 (flush-on-entry re-arm):** the re-arm/journal content is the
  PRE-note buffer only. The current row re-delivers its own text on
  retry (no double counting). Its post-dispatch confirmation follows
  F1/F2 with the row's mid as L6 evidence.

## 8. State machine (pinned existing semantics)

The rewrite must preserve exactly this machine. States: `active`,
`digesting`. Events: `note` (entry arrives), `render` (buffer → one
bundle text; clears buffer), `timer flush` (render when due).

| State | Event | Guard | Action | Next state |
|---|---|---|---|---|
| active | note (trigger=always) | always | open window, append entry | digesting |
| active | note (trigger=series) | gap(prev) <= serie_gap | open window, append | digesting |
| active | note (trigger=series) | gap > serie_gap | append ledger copy (`dispatched: true`), return dispatch | active |
| active | note (trigger=frequency) | prune windows; n30>=th30 or n60>=th60 | open window, append | digesting |
| active | note (trigger=frequency) | thresholds not met | append ledger copy, return dispatch | active |
| digesting | note | burst cap reached AND cooldown elapsed | render + flush now | active (cooldown set) |
| digesting | note | otherwise | append entry; sliding profiles re-arm `digest_until` | digesting |
| digesting | timer flush | window due AND cooldown elapsed | render + dispatch (journal-covered) | active (cooldown set) |
| digesting | timer flush | not due / cooldown | no change | digesting |

Guard priority at `note`: authorization (unauthorized traffic is never
buffered — machine-wide rule) → already-buffered probe (G2, qualified
mid) → mode dispatch (the deterministic modes) → trigger evaluation →
cooldown → window/burst. Persist/rollback duty: every transition that
empties or re-arms the buffer persists under the journal rules
(J1/J2/J7); the snapshot/rollback helpers cover exactly the mutated
state dict. Scopes (pinned, v2.0.1 semantics): the timer-flush event
exists for **silent-mode threads only** — participant adaptive windows
stay entry-triggered; the wrapper engine mirrors the series profile per
peer with its own burst/cooldown semantics. Non-goals: no new states,
no new profile knobs, no semantic changes to cooldown/burst/window
math, no timer flushes for participant threads.

## 9. Crash matrix — adapter side

For every durable operation pair. "delivered" = `handle_message` returned
without exception (the positive handoff, L2). Variants: **EF** = entry
flush (journal holds the PRE-note buffer; the current row is a separate
row), **TF** = timer flush (journal holds the whole rendered batch; its
rows are already consumed).

| Crash between | S | D | J | Inbox row | Restart result |
|---|---|---|---|---|---|
| note (RAM) → journal write | old buffer | untouched | empty | present | disk truth loads: buffer intact; retry re-adds. No loss. |
| journal write → state persist (EF/TF) | old buffer | pending pre-stamps | batch | present | replay merges by euid onto the intact buffer → no-op; journal cleared after persist. No loss, no dup. |
| state persist → dispatch (EF/TF) | buffer emptied | pending | batch | present | replay restores the batch → entries re-deliver. No loss (turn never happened). |
| dispatch (success) → dedupe-map confirm (EF) | buffer emptied (+ mids) | pending | batch (pre-buffer; row mid NOT in batch) | present | row re-poll: G2 mid-check (state) + ledger recovery → the row text re-dispatches; the batch replays the old entries. Old and new each delivered once more — **documented at-least-once window**. |
| dispatch (success) → dedupe-map confirm (TF) | buffer emptied | pending | batch (all entries) | — | replay restores the batch → re-delivery. **Documented at-least-once window.** |
| dedupe-map confirm write → J mark delivered | buffer emptied | confirmed | batch (not marked) | present/unlinked | J4: the mark completes the two-step commit; until then the batch would replay — **documented at-least-once window** (bounded: the mark is one atomic write immediately after the handoff). |
| J mark delivered → physical removal | buffer emptied | confirmed | batch marked | — | replay skips `delivered` batches and removes them. No dup. |
| journal pop → row unlink | buffer emptied | confirmed | cleared | present | re-poll: confirmed ledgers drop the row. No dup. |
| protocol append → ledger confirm | messages persisted (mid) | pending | — | present | G3 recovery: the mid rides the persisted messages → the re-poll drops. No dup. |
| re-arm restore → re-arm persist | emptied | pending | batch | present | replay restores the batch. No loss. |
| re-arm persist → journal pop | re-armed | pending | batch | present | replay merges by euid onto identical entries → no-op, journal cleared. No loss, no dup. |
| journal write FAILS (no crash) | rolled back to old buffer | untouched | absent (write failed) | present | no commit; raise; row retried. No loss. |
| state persist FAILS (no crash) | rolled back per J7 (disk = pre-flush truth) | untouched | batch popped (redundant) | present | disk truth intact; raise; row retried. No loss. |
| crash DURING replay (partial merge) | partially merged | pending | partially removed* | — | replay is idempotent by euid: re-running completes it. *The journal file is only removed after the state persist succeeded. No loss, no dup. |
| buffer note (RAM) → state persist (buffered path, no flush) | old buffer | pending pre-stamps | empty | present | retry re-runs the pipeline; no durable copy yet. No loss, no dup. |
| buffered state persist → L6 confirm (buffered path) | entry with mid+euid on disk | pending | empty | present | G2 evidence from the state: re-poll drops as duplicate; the entry stays pending → flushes later. No dup. |
| L6 confirm → row unlink (buffered path) | entry on disk | confirmed | empty | present | re-poll suppressed by the confirmed id → unlink. No dup. |
| buffered state persist FAILS (no crash; silent AND participant) | rolled back to old buffer | untouched | empty | present | rollback + raise, row stays for retry (unified rule; the participant fall-through is removed). No loss. |
| timer flush: state persist FAILS (no crash) | disk = pre-flush truth, RAM restored | untouched | batch popped (content durable in S) | — | the timer persist is checked under J2; skip pass, retry next tick. No loss. |
| funnel flow: delivery-mark write FAILS (no crash) | buffer emptied | confirmed | batch unmarked | present/unlinked | the content is handed off; the batch stays unmarked → the next attempt repeats the checked mark; a crash before any successful mark → confirm→mark window below (at-least-once). Warning raised. |
| timer flow: delivery-mark write FAILS (no crash) | buffer emptied | — | batch unmarked | — | same as the funnel flow; the next tick repeats the checked mark; the batch is never re-dispatched in-process. |
| journal pop/removal FAILS (no crash; after mark or re-arm persist) | emptied or re-armed | confirmed or pending | batch (marked or unmarked) | — | lazy removal: a marked batch is skipped at replay (no dup); an unmarked re-arm-persisted batch merges no-op by euid at replay (no dup). |
| timer success / no-recipient at dispatch | emptied | — | batch | — | success: two-step delivery commit (J4: mark → removal). No-recipient (no thread / no members / no handler): NOT delivery — re-arm + warning; the batch retires per J4's one retirement rule when the re-arm persist succeeded, else stays (J7); each variant tested with AND without restart. |

**Loss is impossible in every cell.** Duplicate turns are bounded to the
documented at-least-once windows — exactly two exist, both named:

- **W-A (turn → durable evidence):** a crash between a positive handoff
  and the durable `delivered` mark re-delivers the handed-off content on
  restart (the `dispatch → dedupe-map confirm` rows, the `confirm write
  → J mark delivered` row, and mark-write failures crossed with a crash).
  Bounded to one re-delivery per crash; the replayed cycle completes its
  own mark and converges.
- **W-L (legacy upgrade):** §5's pure-legacy S+J overlap — id-less twins
  across the one-time upgrade transition collapse to legacy-equal
  behavior (J5); impossible after migration (I2).

No other duplication window exists: every boundary after the mark or a
successful re-arm persist resolves from durable state alone. Exactly-once
across process crashes is impossible without a transactional gateway
handoff and is NOT claimed. Each row is a fault-injection /
error-injection test case, including every no-recipient variant and every
retry-without-restart cell.

## 10. a2a digest engine — invariants and crash matrix

Engine invariants (the wrapper-side counterparts of sections 2–5):

- **E1 (record before publish):** the emissions record is durable before
  the bundle file exists.
- **E2 (retire after persist):** records retire only after the reconciled
  state persisted; a failed persist keeps the records and blocks the peer.
- **E3 (schema-strict, nested):** records validate `peer` (non-empty
  string), `bundle_id` (non-empty string), `ts` (number) and every entry
  (`text` non-empty, `sender` string, `ts` number). Any violation fails
  closed: bytes preserved, publish blocked.
- **E4 (recovery identity + re-publish):** an unresolved record is
  re-published with its ORIGINAL `bundle_id` and chat type (the core's
  dedupe recognizes the repeat); it is retained until publish AND the
  reconciled state persist both succeeded. A publish failure aborts with
  the record kept.
- **E5 (progress is durable):** the tombstone carries the recovered
  progress; merged legacy sources and their progress are persisted before
  either source is unlinked.
- **E6 (serialization):** the engine's ledger and state
  read-modify-writes follow the same no-await-inside-RMW rule as the
  adapter (J3).

Engine crash matrix — operations: record (E2 write) → publish (bundle
file) → state persist (E1) → retire (record removal). Legacy: main file →
tombstone merge → re-writes → progress → retire.

| Crash between | E2 | bundle | E1 | Tombstone | Restart result |
|---|---|---|---|---|---|
| record → publish | record present | absent | old | — | reconcile re-publishes with the ORIGINAL bundle_id (E4). No loss, no dup (core dedupe). |
| publish → state persist | record present | present | old | — | reconcile re-writes (dedupe) + persists state, then retires. No loss, no dup. |
| state persist → retire | record present | present | persisted | — | reconcile retires. No dup. |
| legacy main → tombstone merge | — | — | — | partial | sources kept on corrupt/failed merge; retry (deterministic order: main entries then tomb entries, frozen once written — I3). No loss. |
| re-write → progress stamping | — | present | old | re-write unconfirmed | re-offer on the next take with the SAME per-entry recovery id (I3) → the re-write collapses in the core's ledger (idempotent partial recovery). Re-delivery of pre-crash-delivered content stays the documented at-least-once recovery window. |
| tombstone merge → progress persist | — | present | old | merged (synthetic ids stamped, I3) | re-writes re-offer per entry identity; identical id-less twins are TWO occurrences (distinct synthetic ids, I3) and recover as TWO deliveries. |
| progress persist → retire | — | present | persisted | retires only when EVERY entry identity is confirmed | an entry identity that never confirms blocks the retire (operator-visible pending); retirement never aggregates by a shared hash (I3). |

## 11. Concurrency contract

- The adapter is a single asyncio loop with a single poll consumer; one
  inbox row is processed at a time.
- Journal/state/ledger read-modify-write sequences contain no await
  points — they are atomic with respect to every other task.
- The silent timer may overlap an entry flush at `await` boundaries only;
  journal batches are independent (J3) and supersede only per J8
  (euid-subset). Overlapping flushes of the same thread produce separate
  batches, both covered.
- The replay runs before the poll loop starts (connect) and is
  synchronous (J9).
- Fault-injection tests cover: timer flush overlapping entry flush on the
  same thread, two entry flushes in one poll pass, and a replay racing a
  (simulated) flush.

## 12. Acceptance for the rewrite

1. Every invariant holds and has at least one test that fails when it is
   broken.
2. Every crash-matrix row (sections 9 and 10) has a fault-injection test
   at the documented boundary.
3. The state machine (section 8) is pinned by variant tests.
4. The suite stays green throughout; new tests extend it.
5. Migration and collision tests: S-internal twins survive with distinct
   euids; the pure-legacy S+J overlap collapses only as the pinned W-L
   case; every crash point of J10 replays idempotently; engine twins
   recover as two deliveries (I3); the tombstone retires per-entry only.
6. Every no-recipient variant and every retry-without-restart cell has a
   named test; the timer rows include the mark-failure path.
7. The dedupe horizon under cap pressure (L7) is pinned by test.
8. No task references, no personal names in code, comments, docstrings,
   tests or commits (sweep before every commit).

### Findings 1–9 mapping (the nine findings of the review that failed revision 2, demonstrable per contract)

| # | Finding | Where addressed |
|---|---|---|
| 1 | `dispatched`-flagged ledger copy misread as already-buffered | L5 (delivered copies excluded); §8 ledger-copy rows; §9 buffered rows |
| 2 | state ids not bridge-qualified | I1 — qualified `(bridge, mid)` stored/compared everywhere; §1 schemas |
| 3 | replay dedupe on sender/text/ts | I2/I4 (euid, per-copy stamping, distinct twins); I3 (legacy-only synthetic ids); J5/J11 (content matching migration-only, exact-only, never cross-thread) |
| 4 | timer ignores state-save failure | J2 applied to the timer path; §9 timer persist-FAIL row; §8 persist duty |
| 5 | no-op without recipient counts as delivery | J4 (explicitly NOT a positive handoff — re-arm + warning); §9 no-recipient row; W-A scoping |
| 6 | stranded batch id after re-arm-save failure | J4 one retirement rule; J7 final paragraph (resolution owner: the thread's next flush attempt); §9 re-arm rows |
| 7 | participant state-save failure orphans the batch after journal write | G1 (unified rollback+raise, fall-through removed); §9 buffered persist-FAIL row; J7 (batch popped per the authoritative disk copy) |
| 8 | corrupt journal overwritten | W3; J6 |
| 9 | emissions validation missing `bundle_id` | E3 (non-empty string, nested-strict, fail closed) |
