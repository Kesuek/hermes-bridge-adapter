# Buffer Lifecycle Specification

Binding contract for the review-rewrite round (revision 3.3). Revision 2
(`f2e5cfd`) failed an independent contract review; the rework landed as
concurrent revisions 3/3.1; revision 3.2 completed them and failed a
second independent review; this revision corrects it. Behavioral changes
are checked against the invariants and the crash matrices below.
Reviewers review against THIS document, not against the previous
implementation.

**Revision-3.3 delta:** (1) the pure-legacy S+J overlap is never
auto-collapsed — overlapping batches are quarantined for an explicit
operator decision; loss occurs only through a recorded operator act, never
by default (J5, W-L). (2) The engine's legacy main→tombstone merge is
restartable across a crash on the tombwrite→main-unlink boundary:
per-entry synthetic ids are stamped with a frozen main-source order and
an `absorbed_main` marker; already-persisted legacy recovery progress is
migrated, and ambiguous old-hash progress keeps entries unconfirmed
(I3, E7/E8). (3) Post-handoff phases are specified end to end: delivery
mark FIRST, then ordered confirm writes, then unlink, then pop; per-bid
ownership, resolution owners without a restart, cancellation scope,
timer/funnel interleavings and the J7 empty-state (journal as sole copy)
resolution are pinned; the delivery-mark is the point of no return (§5/§6,
§9.1). (4) The entry-flush matrix is variant-specific (pre-buffer empty vs
non-empty, row with vs without stable id, before/after confirm) and states
only the evidence that actually exists — the row is not in S, G2 state
evidence does not fire for the row, the timer path has no ledger pre-stamps
(§9.4). (5) Duplicate/loss boundaries are stated honestly: id-less rows,
direct non-batch handoffs, the quarantine boundary and the dedupe
retention horizon min(TTL, cap) per side (§9.3, L7, E4). (6) Section 1
carries the full nested current and legacy schemas including `dispatched`,
tombstone forms (dict and bare list), recovery progress and the migration
policy with validation before mutation. (7) The pinned state machine is
aligned with the existing implementation, deviations decided explicitly:
the window-opening entry counts toward the burst cap and can flush
immediately; due-window entry flushes fire without a burst cap; the series
non-trigger appends no ledger copy (§8). (8) The crash/failure matrices
are executable: concrete start-state contents, retry owners, results with
and without restart, repeated-crash rows, no-recipient/orphan liveness,
and a precise demarcation of the handoff guarantee (§9.2).

## 0. Surfaces, durability scope, conventions

**Surfaces (complete list):**

1. Adapter adaptive state machine and mode gates (`adapter/buffers.py`,
   `adapter/processing.py`, unified threads state).
2. Adapter processing funnel and two-phase ledgers (`adapter/processing.py`,
   `adapter/ingress.py`, dedup map).
3. Adapter flush journal (J) and migration quarantine
   (`unified_flush_journal.json`, `unified_flush_journal_quarantine.json`).
4. Wrapper-side a2a digest engine, emissions ledger and legacy pending
   recovery (`wrappers/hermes_bridge_sdk/a2a_digest.py`; engine state,
   emissions, `a2a_pending_bundles.json` main + `.recovered` tombstone).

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

### 1.1 Current schemas (written by this revision)

**S — `unified_threads.json` (adapter):** a dict keyed by unified thread
name. Per thread: bookkeeping fields (mode, members, identity fields —
transparent passthrough) plus the fields this contract consumes:

```
_unadaptive := {
  "state": "idle" | "active" | "digesting",
  "buffer": [buffer_entry, ...],
  "last_msg_ts": number,          # written by the machine, both keys
  "last_inbound_ts": number,      # second ts key for pre-machine states
  "digest_until": number,
  "cooldown_until": number
}
buffer_entry := {
  "ts": number, "sender": string, "text": string,
  "mid?": string,                 # bridge-qualified I1
  "euid?": string,                # durable occurrence id I2
  "dispatched?": true             # ledger copy of a delivered single turn
                                  # (skipped by render, feeds frequency
                                  # counting; L5)
}
prot.messages[] entry := {
  "ts": number, "sender": string, "sender_name": string, "text": string,
  "mid?": string, "euid?": string
}
```

The `_adaptive` blob of §8's machine and protocol collection is under
`_adaptive`; a missing thread-level `_adaptive` initializes per §8's
initial state. Additional thread bookkeeping fields are passthrough; every
CONSUMED field above is schema-strict on read (W3: wrong type/missing
required = corrupt file, fail closed).

**D — `dedup_map.json` (adapter):**

```
"dk~<dedupe_key>": {"ts": number}            # confirmed dedupe key
"pk~<dedupe_key>": {"ts": number}            # pending dedupe key
"pi~<bridge>~<id>": {"ts": number}           # pending dispatched id
"<bridge>~<id>":    {"ts": number}           # confirmed dispatched id
```

**J — `unified_flush_journal.json` (adapter):**

```
{"batches": [{
  "bid": string(uuid),                 # unique J3
  "name": string,                      # unified thread name
  "entries": [journal_entry, ...],     # EF: PRE-note buffer; TF: the
                                       #   whole rendered batch
  "window": number,
  "bridge": string,
  "ts": number,
  "delivered?": true                   # J4 two-step delivery commit mark
}]}
journal_entry := {"ts": number, "sender": string, "text": string,
                  "mid?": string, "euid?": string}
```

One entry per in-flight or pending-confirmation dispatch, never
overwritten by a sibling (J3). The delivered mark (J4) is the ONLY
batch-level delivery evidence at replay time.

**JQ — `unified_flush_journal_quarantine.json` (adapter):** quarantine
sidecar written by the J5 legacy-overlap rule:

```
{"quarantined": [{
  "qid": string,                       # deterministic: sha256 over
                                       #   (thread name, sorted legacy
                                       #   identity multiset) — re-runs of
                                       #   the same overlap are a no-op
  "bid": string,                       # the batch it came from
  "name": string,
  "entries": [journal_entry, ...],
  "overlap": [["identity-key", j_count, s_count], ...],
  "ts": number,
  "decision": null | {"outcome": "deliver" | "adopt_as_duplicate",
                      "note": string, "ts": number}
}]}
```

`identity-key` is the exact legacy identity tuple of J5 (`(mid, sender,
ts)` or `(sender, text, ts)`). Entries with `decision = null` are
operator-pending and are NEVER delivered or removed automatically.

**E1 — `state/a2a_digest_states.json` (wrapper engine; named
`state/<bridge>_a2a_digest_states.json` for every bridge except the
default digest bridge):**

```
{
  "_bundled_ids": [string, ...],     # disposition ring, cap 256 (E5)
  "_stale_resets": [string, ...],    # peers with unpersisted reset
  "<peer>": engine_thread_state
}
engine_thread_state := machine state dict per §8 (state, buffer,
  digest_until, cooldown_until, ts ledger keys) — the engine mirrors the
  series profile per peer with its own knobs.
```

**E2 — `state/a2a_digest_emissions.json` (wrapper engine):**

```
{"records": [record, ...]}    # cap 50; full ledger blocks publishing
record := {"peer": string, "bundle_id": string, "chat_type"?: string,
           "ts": number, "entries": [{"id?": string, "sender": string,
                                      "text": string, "ts": number}, ...]}
```

Records validate nested-strict (E3): `peer` non-empty string,
`bundle_id` non-empty string, `ts` number, every entry `text` non-empty,
`sender` string, `ts` number. A missing `chat_type` reads as `direct`.
`entries` must be a list; non-dict members are corrupt (W3 → E3), never
filterable.

### 1.2 Legacy read schemas (accepted on read, migrated on first write)

All legacy acceptance is per-file-fail-closed: content that violates even
its LEGACY schema is corrupt (W3), not migrated. Migration happens only
on a file's first successful persist and in one atomic write; the
migrated result is validated against the target schema BEFORE the persist
(W3) — a migration that cannot produce a valid target schema leaves the
bytes untouched and aborts the operation.

- **S (pre-revision):** thread dicts without `_adaptive`, or `_adaptive`
  without `digest_until`/`cooldown_until`, or buffer/protocol entries
  without `mid` and always without `euid`. Accepted: missing optional
  keys default (`state` → initial per §8, empty buffer lists, 0.0
  timestamps); every accepted entry gains its `euid` at the first
  persist it takes part in (I4). Entries missing REQUIRED fields
  (`ts`, `sender`, `text`) are corrupt.
- **J (pre-revision):** batches without `delivered` (treated unmarked);
  entries without `mid`/`euid` (stamped at replay per I4/J10).
- **E2:** records without `chat_type` (default `direct`); entries without
  `id`. Missing `peer`, `bundle_id`, `ts` or entry `text`/`sender`/`ts`
  corrupt.
- **Engine legacy state (E1, pre-P3 hand-over):** the wrapper adopts the
  per-peer buffer/window fields of the legacy core state file on first
  load, read-only (the legacy file is left untouched); adopted buffers
  are migrated into E1 at E1's first write. Namespaced engines do not
  adopt (operator decision per bridge — the legacy format is
  peer-keyed without bridge attribution).
- **Engine tombstone/main (legacy pending-recovery files):** both
  `a2a_pending_bundles.json` (main) and
  `a2a_pending_bundles.json.recovered` (tombstone) accept:
  - dict form A: `{"bundles": [bundle, ...], "recovered"?: [string, ...],
    "absorbed_main"?: [string, ...]}` (`recovered` defaults `[]` when
    absent — a tombstone that predates progress tracking;
    `absorbed_main` is written ONLY by the E7 merge, see there);
  - bare-list form B: `[bundle, ...]` (a main file from the pre-P3 core,
    never a tombstone progress file — progress is only ever read from
    dict form A);
  - bundle := `{"id"?: string, "peer": string, "text": string,
    "sender"?: string, "ts"?: number, "chat_type"?: string, plus
    passthrough fields}`; a non-dict member of either list is corrupt.
  A `recovered` entry that is not a string is corrupt.

Progress (the `recovered` list) holds CONFIRMED recovery identities for
tombstone entries. The per-entry identity format and the migration of
old single-hash progress ids are pinned in I3/E8.

## 2. Write and read invariants (all files above)

- **W1 (atomic write):** every write is atomic (temp file + rename in the
  same directory). A reader never sees a torn file. Applies to S, D, J,
  JQ, E1, E2, the tombstone/main pair and every bundle/message file this
  spec covers.
- **W2 (checked write, abort semantics):** every durable write whose
  failure would change what the next crash loses MUST be checked. On
  failure the caller rolls the in-memory state back to the last durable
  state and aborts the transition (raise / skip pass). No "best effort
  continue" past a failed W2-relevant write. This includes state writes,
  ledger writes, journal AND quarantine writes and the unlink decision
  (F5). Delivery receipts (`delivery_receipts/<bridge>.jsonl`) and other
  bookkeeping stores with no crash-loss semantics (reply map, identity
  map) are best-effort diagnostics OUTSIDE W2: their failure is logged
  and never changes a delivery verdict.
- **W3 (schema-strict read, fail closed):** a read returning data that
  violates the current schema of section 1 — or the applicable legacy
  read schema of 1.2 — (wrong types at any nesting level, missing
  required fields, invalid encoding) fails closed: the file's bytes are
  preserved unchanged, the consuming operation aborts, nothing is
  overwritten. Only "file missing" reads as empty. Corrupt S, D, J, JQ,
  E1 or E2 block the operations that would mutate them.

## 3. Identities

- **I1 (qualified message id):** a message id is `(bridge, mid)`, stored
  and compared in the qualified form everywhere.
- **I2 (occurrence identity):** every buffered/journalled/collected
  occurrence gets a **durable unique entry id (`euid`, uuid4)** assigned
  before its first acknowledgement, persisted across state, journal and
  replay. Replay and re-arm dedupe on `euid`. Two occurrences with
  identical sender/text/timestamp are two distinct messages (distinct
  `euid`).
- **I3 (per-entry recovery identity, legacy engine only):** a legacy
  tombstone entry without an explicit id gets a durable synthetic
  occurrence id stamped at the time its source file is merged/absorbed:

  ```
  syn:<ordinal>:<sha256(source-scope|peer|text)[:16]>
  ```

  where `source-scope` names the FILE the entry came from in its
  canonical on-disk order (`main` for main entries via E7, the tombstone
  for entries originating there), `ordinal` is the entry's 1-based
  position within that file's top-to-bottom bundle/entry order, and
  peer/text are the fields the legacy pending format actually carries.
  The source FILE ORDER IS FROZEN: main is never rewritten by the engine
  (only read and, after E7, unlinked), so a main ordinal computed at
  merge time stays valid at every restart. A tombstone order is frozen
  once written (E7 rewrites keep every stamped id stable). Two id-less
  entries with identical content in the same file at different ordinals
  are therefore TWO occurrences and recover as TWO deliveries — the
  one-delivery collapse of a bare content hash is banned. The recovery
  identity is used consistently by the take filter, the progress marking
  and the re-write. A source that cannot be consistently ordered, or a
  tombstone whose stamped ordinals no longer match their content, is
  corrupt (W3) and blocks recovery until repaired.
  Honest residual: whether an original pre-crash dispatch of an id-less
  legacy bundle already reached the core is unknowable (no disposition
  evidence existed pre-upgrade) — recovery re-delivery of such content
  is accepted at-least-once, bounded to legacy data, and named in §9.3.
- **I4 (persisted discriminator):** the first persist of a migrated
  occurrence writes its `euid` into the owning state/journal — the
  discriminator survives restarts.
- **I5 (id-less inbox rows):** SDK-written inbox rows always carry a
  stable id stamped at write time — the SDK inbox writer stamps
  `data["id"]` with the file-name id when the payload carries none, so
  file name and payload id are the same value. Rows without any
  identifier (manual drops, legacy) are at-least-once with possible
  duplication across crashes — explicitly bounded, documented behavior
  (W-B below), never silently consumed. A wrapper re-using ids/file
  names collapses its own rows (same trust class as a forged mid):
  uniqueness per row is the wrapper contract.

## 4. Two-phase ledgers (D)

- **L1 (pending does not suppress):** pending entries (`pk~`, `pi~`) never
  cause a drop. Only confirmed entries suppress a retry.
- **L2 (confirm on durable consume):** promotion happens exactly when the
  message reached a durable outcome: dispatched (`handle_message` returned
  without exception — the observable positive handoff, §9.2), durably
  buffered, durably collected, or an intentional deterministic drop.
- **L3 (release on abort):** exception or cancellation BEFORE a positive
  handoff releases every pending entry of that call; the retry re-stamps
  them. Cancellation AFTER a positive handoff cannot release anything —
  §9.1 P4–P7 run without await points and are therefore not interruptible
  (the post-handoff tail either completes or hits a checked-write
  failure, both named paths).
- **L4 (immediate confirm for durable branches):** branches that write the
  message content into a durable state file promote the id immediately
  after that persist succeeds. **L6 orders the remaining writes.**
- **L5 (already-buffered check):** the mid-based replay check compares
  only entries that are NOT yet delivered (`dispatched: true` ledger
  copies are excluded) — a confirmed single-dispatch ledger copy never
  suppresses a retry.
- **L6 (ordered confirm-before-unlink):** the inbox row is unlinked only
  after (a) every state write that claims a durable outcome succeeded —
  for direct dispatch and deterministic drop there IS no state write; the
  confirmed ledger entries ARE their durable outcome — and (b) all
  confirmations of the call are persisted in a fixed order (dedupe key
  promotion first, then dispatched-id promotions), each as its own atomic
  checked write. The gates additionally recover suppression evidence from
  the durable state itself (mid in buffer / protocol, I1), so a crash
  between a state write and the ledger writes still reads as a duplicate
  for state-backed paths. No single multi-write transaction exists;
  correctness across the ordered writes comes from §9.1's phase and
  ownership contract, not from atomicity spanning them. Each partial-
  promotion boundary is a test case.
- **L7 (retention horizon, honest):** pending entries are NEVER pruned by
  TTL or cap while their inbox row, journal batch or state entry can be
  retried. Confirmed entries are pruned by TTL (adapter default 7 days,
  hard cap 5000) and under cap pressure evict confirmed entries first,
  oldest first — a confirmed entry CAN be evicted before its TTL elapses.
  The guaranteed dedupe horizon is exactly `min(TTL, age at which cap
  pressure evicts)`, NOT the TTL alone; beyond that horizon redelivery is
  possible and documented (§9.3 retention-horizon window). The wrapper
  engine's bounded stores are backstops with the same honest horizon: a
  full emissions ledger (cap 50) blocks publishing rather than trimming
  unresolved records, and the disposition ring (256) only guards
  ack-retries — recovery progress stays durable in the tombstone,
  unbounded. Cap/horizon behavior is pinned by test.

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
- **J4 (delivery commit is mark-first; one retirement rule):** the
  delivery commit happens in the post-handoff tail of §9.1: after an
  explicitly positive handoff (`handle_message` returned without
  exception), the batch is FIRST durably MARKED `delivered` (atomic J
  write, idempotent — a repeated mark writes the same state), THEN the
  ledger confirmations of §9.1 P5 run, THEN the row is unlinked, THEN
  the batch is physically removed (lazy removal after the mark is safe;
  eager preferred). **The delivered MARK — not the confirm write — is the
  point of no return:** once it is durable, the handed-off content can
  never be lost and the batch is never re-dispatched in-process.
  A failed mark write does not undo the delivery (the handoff happened)
  but leaves the batch unmarked: the owning funnel retries the checked
  mark inline (§9.1 P4); if it still fails, the batch stays unmarked and
  resolution ownership passes per §9.1; a crash in that state is the
  W-A window. A missing thread, recipient or handler is NOT a positive
  handoff: the batch is re-armed with a warning.
  **One retirement rule for every re-arm:** the batch retires exactly
  when its content is durably represented elsewhere — an euid-identical
  copy in a successfully persisted state (funnel F2 pops it; timer re-arm
  pops it on its checked persist success) — and until then it is retained
  and resolved at the thread's next flush attempt (J7). A re-arm persist
  FAILURE retains the batch; J is then either the sole durable copy (see
  J7, empty-state case) or redundant evidence; both are pinned. A thread
  deleted while pending keeps its batch until the replay re-arms it into
  the name-keyed state; a re-created same-name thread resumes it; the
  content is never silently discarded. A crash between mark and removal
  is safe: the replay skips `delivered` batches and removes them.
- **J5 (replay ordering; quarantine instead of legacy collapse):** the
  replay merges all non-`delivered` batches into the state, PERSISTS the
  state, and only then removes the journal file. A failed replay persist
  keeps the journal. The persistent `delivered` mark of J4 is the ONLY
  batch-level delivery evidence at replay time: an unmarked batch is
  always restored — a confirmed ledger key of an entry is NOT delivery
  evidence, because buffer-time confirms (L4) use the same bare confirmed
  keys and a key match cannot distinguish delivered from durably
  buffered.
  Merge rules, in order:
  1. **euid match:** an entry whose `euid` already exists in the target
     state is the same occurrence — adopt, never duplicate. This is
     identity matching, never content matching (J11).
  2. **one-sided legacy identity adoption (migration window only):** an
     entry lacking `euid` on the J side may adopt the identity of an
     S-side entry bearing a `mid` (match `(mid, sender, ts)`) — ONLY when
     the match is unambiguous: exactly one candidate on each side and no
     other entry with the same legacy identity anywhere in the group; the
     S copy is authoritative, the batch copy folds into it, and a second
     identity never comes into existence for the occurrence. If only the
     batch copy carries a persisted `euid` (replay crashed after stamping
     J, before persisting S), the state copy adopts that `euid` at the
     replay persist.
  3. **pure-legacy overlap → quarantine (no collapse):** whenever an
     id-less J entry and the target thread's S buffer share the same
     exact legacy identity `(sender, text, ts)` — in ANY multiplicity,
     including 1:1 — the ambiguity between "copy of the same occurrence"
     and "two genuine occurrences" is NOT resolvable from disk. The
     whole batch is quarantined, never merged: its entries are written to
     JQ (atomic write), and the batch is popped from J only after the JQ
     persist succeeded; if the JQ write fails, the batch stays in J and
     the thread's state is NOT mutated by this batch. Quarantined
     entries are never delivered, never dropped, and never collapsed by
     the engine; they wait for a recorded operator decision in JQ:
     `deliver` — merge into the thread's buffer as distinct new
     occurrences (fresh `euid`s, delivered like any buffered content);
     `adopt_as_duplicate` — retire the quarantined entries because they
     are copies of identical S-side content (this is THE explicit loss
     decision: it discards the quarantined side; it exists only as a
     recorded operator act with a note). Decisions are applied at the
     next replay (or next adapter start). Until decided, the overlap sits
     durably on disk with a startup warning — no content loss, no
     duplicate delivery, operator-visible.
     This replaces the earlier "identical twins collapse to one
     occurrence" rule and the W-L duplicate-window framing: W-L is now
     the quarantine boundary of §9.3, bounded to the one-time migration
     window, never applied post-migration (I2), pinned by test (§12).
  4. **S-internal twins are never merged:** `euid` stamping is per-copy
     (I4) — distinct euids, both delivered.
- **J6 (corrupt journal):** an unreadable/corrupt journal fails closed:
  new flushes abort (J2), the bytes stay untouched, manual repair.
- **J7 (authoritative copy and resolution ownership):**
  - *Emptying persist fails (the classic case):* if the emptying state
    persist fails after a successful journal write, the DISK STATE was
    never modified (the write failed) — it remains the authoritative
    copy with the entries. The in-memory state rolls back to match it,
    the batch is popped (redundant evidence), and the caller raises (row
    stays for retry). A crash before the pop leaves the batch in J; the
    replay merges by euid onto the intact disk buffer → no-op, journal
    cleared.
  - *Empty-state case (J is the sole durable copy):* if the flush's
    emptied state persist SUCCEEDED and the follow-up re-arm persist (F2
    or F3) fails, disk S is post-flush (buffer emptied) and the J batch
    is the ONLY durable copy of the old entries. The batch is retained.
    The resolution owner (§9.1) MUST NOT treat it as a no-op: the
    resolution step merges the batch entries into the current S buffer
    by euid (a real merge — for an empty S every entry lands), persists
    checked, and only then pops the batch. The blanket no-op is allowed
    ONLY when durable coverage is proven first: every batch entry's
    `euid` is already present in the persisted S buffer (classic-case
    replay). Persist failure retains the batch again; the next attempt
    repeats the same resolution before journaling new material.
  - *Resolution step (no restart):* every flush attempt for a thread —
    entry or timer — first resolves the thread's unresolved batches
    (unmarked post-handoff mark retries, retained re-arm batches) in
    journal order, checked-persisting each resolution, before it
    journals new material (§9.1). A thread deleted while unresolved
    keeps its batches in J until the replay re-arms them into the
    name-keyed state.
- **J8 (supersession on confirmed delivery):** a confirmed delivery
  retires every journal batch whose entries are a subset of the delivered
  batch's entries (euid-set inclusion), with checked persistence. It never
  retires batches with uncovered entries.
- **J9 (replay concurrency):** the replay runs before the poll loop starts
  (adapter connect) and is synchronous; no flush can observe a
  half-applied replay.
- **J10 (migration is restartable; quarantine included):** the migration
  sequence is: load S (fail closed) → load D → replay J per J5: for every
  batch (a) `delivered` → remove; (b) euid/one-sided adoption applies →
  merge; (c) pure-legacy overlap → quarantine per J5; then start tasks.
  Every crash point re-runs the same deterministic procedure: an euid
  assigned only into a successfully persisted state is an identity (I4);
  unpersisted euids re-assign freely; an adopted match is idempotent; a
  JQ record is keyed deterministically (`qid`), so re-running an overlap
  re-detects the same overlap and either finds an existing unresolved
  record (no-op beyond popping the batch after the proven JQ persist) or
  an already-decided record (apply the decision idempotently); the
  journal file is only removed after the replay persist succeeded (§9.4
  replay rows).
- **J11 (no content identity for resolution):** matching beyond `euid`
  happens ONLY in the J5 migration fallback (one-sided adoption) and in
  JQ clustering (the overlap DETECTION writes the identity multiset into
  `overlap` for the operator) — both exact-tuple equality, never
  heuristics, never cross-thread, and clustering never RESOLVES anything
  by itself. Forward replay, re-arm and dedupe never match on content
  (I2; the pre-revision sender/text/timestamp replay dedupe is retired).

## 6. Funnel transaction

- **F1 (success, mark-first):** after the dispatch handoff returns: durably
  mark the flush context's batch `delivered` (J4 §9.1 P4) → promote
  pending dedupe key → promote pending dispatched ids (fixed order, each
  an atomic checked write, L6) → unlink the row (F5) → physically remove
  delivered batches (lazy removal is safe; eager preferred). **The
  durable delivered MARK is the point of no return:** exceptions after it
  never re-arm — P5–P7 failures follow §9.1's post-handoff paths
  (inline retry, then resolution ownership), and the delivered mark plus
  the confirmed ledger or the retained batch cover the content. Before
  the mark, exceptions take F2.
- **F2 (exception/cancellation before the handoff completes):** release
  pending dedupe key → release pending ids → re-arm the flush context
  (euid-merge, checked persist, pop batch on success) → re-raise.
  Cancellation handled explicitly (L3).
- **F3 (terminal drop):** a deterministic gate dropping the assembled
  bundle after a flush consumed the buffer re-arms the context.
- **F4 (single place):** exactly one funnel; no gate releases/confirms
  ledger entries independently, except L4's immediate confirms and the
  post-handoff ordered writes of F1 (which ARE the funnel's tail).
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
  qualified mid. State evidence exists only for entries that actually
  live in S: a flush-on-entry consumes the current row through the
  rendered bundle, so the row's mid is never in S and never acts as G2
  evidence for the row (§9.4 EF cells; the row's suppression evidence is
  its ledger record only).
- **G3 (protocol collect):** same pattern with `prot.messages` as the
  durable target; failed persist rolls the in-RAM append back before
  raising; the id is confirmed only after the persist succeeded.
- **G4 (flush-on-entry re-arm):** the re-arm/journal content is the
  PRE-note buffer only. The current row re-delivers its own text on
  retry (no double counting). Its post-dispatch confirmation follows F1
  with the row's ledger record as L6 evidence.

## 8. State machine (pinned existing semantics)

The rewrite must preserve exactly this machine, verified against
`adapter/buffers.py` (`_buffer_note`, `_buffer_render`, `_buffer_flush`).
States: `idle` (initial), `active`, `digesting`. Events: `note` (entry
arrives), `render` (buffer → one bundle text), `timer flush` (render when
due). `idle` and `active` share the note semantics of rows 1–5 (the
machine opens from any non-digesting state). `digest_until`,
`cooldown_until` and window math are unchanged (non-goal below).

| # | State | Event | Guard | Action | Next state |
|---|---|---|---|---|---|
| 1 | idle/active | note | trigger=always | open window: `digest_until = now + digest_window`, append entry; burst check (below) may flush immediately | digesting |
| 2 | idle/active | note | trigger=series AND gap(prev) ≤ serie_gap | same as row 1 | digesting |
| 3 | idle/active | note | trigger=series AND gap > serie_gap | append NOTHING (pinned existing behavior — decided deviation from the earlier table's ledger append); return dispatch | active |
| 4 | idle/active | note | trigger=frequency; prune ledger entries older than max(window_30, window_60); counts n30/n60; n30 ≥ threshold_30 OR n60 ≥ threshold_60 | same as row 1 | digesting |
| 5 | idle/active | note | trigger=frequency; thresholds not met | append ledger copy `{…entry, dispatched: true}`; return dispatch | active |
| 6 | digesting | note | cooldown elapsed AND (window due OR burst due) | append entry, then render + flush on the current row's path (the bundle INCLUDES this entry) | active (cooldown set) |
| 7 | digesting | note | NOT (cooldown elapsed AND due) | append entry regardless (deferred entries accumulate during cooldown); sliding profiles re-arm `digest_until = now + digest_window`; verdict `buffer/wait` (cooldown clear) or `buffer/cool` (cooldown active) | digesting |
| 8 | digesting | timer flush | cooldown elapsed AND window due AND buffer non-empty | render + dispatch as ONE bundled turn (journal-covered; silent-mode threads only) | active (cooldown set) |
| 9 | digesting | timer flush | cooldown elapsed AND window due AND buffer EMPTY | reset state to `active`; caller persists the reset; no dispatch | active |
| 10 | digesting | timer flush | not due, or cooldown active | no change, no persist | digesting |

Definitions pinned exactly:

- **Burst check (rows 1/2/4):** evaluated AFTER the window-opening entry
  was appended; `pending = count(non-dispatched buffer entries)`; if
  `burst_cap > 0` AND `pending ≥ burst_cap` AND cooldown elapsed →
  render + flush NOW (the WINDOW-OPENING entry can complete a flush on
  its own path — with burst cap 1, `always` flushes on the opening
  entry). Decided: this existing behavior is PINNED (not changed to
  "append only", which the earlier table wrongly stated).
- **burst due (rows 6):** `burst_cap > 0` AND `pending ≥ burst_cap`.
- **window due:** `now ≥ digest_until`. Rows 1/2/4 (window opening) never
  see "window due" themselves; rows 6 can fire on window due WITHOUT any
  burst cap (an already-elapsed window flushes on the next entry) —
  pinned existing behavior, decided against the earlier table's
  "burst only" wording.
- **render:** skips `dispatched` ledger copies; EMPTIES the whole buffer
  (ledger copies included — they are pruned at render, existing pin);
  sets `state = active` and `cooldown_until = now + cooldown`. Returns
  `(bundle_text, entries_gone_into_the_bundle)`; the entries ride the
  re-arm/journal paths on failure (at-least-once).
- **flush-on-entry result:** rows 1/2/4's immediate flush and row 6 return
  the bundle for the CURRENT row's dispatch path — the flush is not a
  separate turn; the journal covers the PRE-note buffer only (EF,
  §9.4), the current row rides the bundle text and its own row-based
  ledger record.
- **timer scope (pinned, v2.0.1 semantics):** the timer-flush event exists
  for **silent-mode threads only** — participant adaptive windows stay
  entry-triggered; the wrapper engine (E-surface) mirrors the series
  profile per peer with its own burst/cooldown/window knobs.
- **Guard priority at `note`:** authorization (unauthorized traffic is
  never buffered — machine-wide rule) → already-buffered probe (G2,
  qualified mid) → mode dispatch (the deterministic modes) → trigger
  evaluation → cooldown → window/burst.
- **Persist/rollback duty:** every transition that empties or re-arms the
  buffer persists under the journal rules (J1/J2/J7); the
  snapshot/rollback helpers cover exactly the mutated state dict; render
  alone (a pure RAM transition preceding a journal write) is covered by
  J1/J2's snapshot-restore on J write failure.
- **Non-goals:** no new states, no new profile knobs, no semantic changes
  to cooldown/burst/window math, no timer flushes for participant
  threads. The three decided deviations above (rows 3/6/burst-at-open)
  pin the implementation's actual behavior instead of silently
  diverging from the earlier table.

## 9. Crash and failure matrix — adapter side

### 9.1 Phases and ownership contract

One flush attempt is a fixed phase sequence; every durable boundary is a
matrix cell in §9.4. Phases:

| Phase | Meaning | Durable writes | Await points |
|---|---|---|---|
| P0 | gates: dedupe pre-stamps (`pk~`, row id recorded pending) | D pre-stamps | none |
| P1 | journal the batch (EF/TF only) | J batch | none |
| P2 | commit the state (S persist) | S | none |
| P3 | dispatch handoff (`await handle_message`) | — | THE only cancellation point |
| P4 | mark the batch delivered | J mark (idempotent) | none |
| P5 | ordered confirm writes | D promotes (key first, then ids) | none |
| P6 | unlink the inbox row (EF and row-carrying paths) | row removal | none |
| P7 | pop delivered batches | J removal | none |

P4–P7 are the **post-handoff tail**: no await points, therefore no
cancellation or interleaving inside it; it either completes or stops at a
checked-write failure (named cells below). Single atomic RMWs do not
span P4–P7; correctness between them comes from ownership + recovery,
not from one transaction.

**Per-bid ownership:** a bid is owned by exactly one task — the flush
attempt that created it — from P1 to disposition. Other tasks never
mutate a foreign bid except: (a) J8 supersession (retiring a subset batch
at a confirmed delivery); (b) a foreign batch's **resolution step** (next
bullet); (c) the replay. The resolution step: any flush attempt for a
thread (entry or timer) FIRST resolves that thread's unresolved batches
in journal order — unmarked post-handoff bids: repeat the checked mark;
retained re-arm batches: run the J7 resolution (euid-merge into current S
with proven durability, checked persist, pop) — checked-persisting every
step, BEFORE it journals its own new material. This gives each bid a
deterministic owner chain: creating task → the thread's next flush
attempt → the replay.

**Retry without restart:** every failure cell of P0–P7 names its owner:
inline (the same funnel/timer, bounded retries for P4/P5 writes),
resolution step (next flush attempt of the thread), re-poll (the row's
next poll cycle), or next tick (timer). No failure silently abandons a
bid: it either converges in-process, stays visible pending its owner, or
crosses a restart into the replay's ownership.

### 9.2 Handoff guarantee — exact demarcation

- The **positive handoff** is the return of `handle_message` without
  exception (L2). It is an OBSERVABLE in-process event, NOT durable turn
  execution: whether the gateway/agent durably consumed the turn is out
  of scope and may not be claimed by this document. The adapter's
  guarantee: content that reached a positive handoff is never silently
  lost — after the handoff, the content is either (i) covered by durable
  delivery evidence (the J mark and/or confirmed ledger, within the
  ledger's retention horizon) or (ii) present in exactly one named
  residual window of §9.3, where a later cycle re-delivers it.
- Content that did NOT reach a positive handoff is guaranteed loss-free
  via re-arm (F2/F3), the journal (J1/J2), the replay (J5) or the
  quarantine (J5/J10): every no-recipient/failure path re-arms or
  retains.
- Exactly-once is NOT claimed across process crashes (or anywhere else).
- A gateway executing a turn and then dying before `handle_message`
  returns is indistinguishable from a failed dispatch and may duplicate:
  that boundary belongs to the gateway surface, not to this contract
  (named so it cannot be mistaken for an adapter bug).

### 9.3 Residual windows — the honest taxonomy

These are the ONLY duplicate/loss boundaries. Anything outside them is a
contract violation (`§12`):

- **W-A (positive handoff → durable delivery evidence).** A crash or a
  persistent write failure between a positive handoff and the durable
  mark (P4) or the pending-suppressing confirms (P5) re-delivers the
  handed-off content on a later cycle. Applies to journalled paths (EF/TF)
  AND to the direct non-batch handoff (a plain dispatch with no flush
  context: no journal exists; a crash between the handoff and the confirm
  writes lets the still-present row re-poll and re-dispatch). Bounded:
  one re-delivery per unmarked crash; the resolving cycle completes its
  own mark/converges; with a live process the row persists until the
  writes succeed (bounded by that failure window, at-least-once per
  re-poll, never lost).
- **W-B (id-less inbox rows).** Manual/legacy rows without ANY identifier
  have no dedupe identity (I5): every retry — with or without a crash —
  re-delivers. Unbounded count, bounded by the row's life in the inbox;
  never silently consumed.
- **W-C (dedupe retention horizon).** Every "no dup via core dedupe"
  claim (adapter L7 and engine E4) holds only within the consuming
  side's dedupe retention = `min(TTL, cap-pressure eviction age)`. A
  re-delivery beyond that horizon arrives as a fresh turn. Engine-side:
  recovery/re-publish dedupe against the core ledger carries the same
  horizon; the tombstone's own progress (E5) is unbounded and governs
  LEGACY retirement regardless of the core's ledger state.
- **W-L (legacy-overlap quarantine boundary).** The pure-legacy S+J
  overlap of J5 is NOT auto-resolved: it is quarantined. Loss of the
  quarantined side occurs ONLY through a recorded operator decision
  (`adopt_as_duplicate`); the default is retain-and-pending (no loss, no
  duplicate). Bounded to the one-time migration window; impossible after
  migration (I2).

Explicitly NOT windows: euid-known content, marked (`delivered`) batches
within the retention-honest replay rules, confirmed ledger records within
retention, protocol-collected mids (state-backed evidence), and buffered
entries with persisted mids/euids.

### 9.4 Adapter crash/failure matrix

Variants: **EF** = entry flush (journal holds the PRE-note buffer; the
current row is a separate inbox row; D carries the row's `pk~` pre-stamp
from P0 and, after the dispatch path runs, the row's pending `pi~` id;
the row's own mid is NEVER in S). **TF** = timer flush (journal holds the
whole rendered batch; there is NO inbox row and D is untouched at every
TF boundary — the timer path never enters the funnel). **DIR** = direct
dispatch without a flush context (no journal; D pending id only).
"Positive handoff" per §9.2. Start states name the durable surfaces
concretely; RAM names the in-memory facts. Every row is an
error/fault-injection test case at its boundary, including each
no-restart vs restart column pair.

Adapter flush path rows (EF/TF):

| # | Boundary crossed (event just completed) | Start state (S / D / J / Inbox / RAM) | Failure or crash WITHOUT restart | Outcome WITH restart | Retry owner |
|---|---|---|---|---|---|
| 1 | note(RAM) → P1 journal write | S: old buffer / D: `pk~` pending (EF) or untouched (TF) / J: absent-or-last / Inbox: row present (EF) / RAM: entry appended, pre-buffer not yet rendered | J write fails: rollback to pre-flush snapshot (J2), raise (EF: row stays; TF: pass skipped); no commit | unchanged disk; EF row re-polls, TF window flushes next tick | funnel re-poll / timer tick |
| 2 | P1 → P2 S persist | S: old buffer (unchanged) / D: `pk~` pending (EF) or untouched (TF) / J: batch present / Inbox: row present (EF) / RAM: buffer rendered-empty, ctx set (EF) | S persist fails: J7 classic case — RAM restored to disk truth, batch popped (redundant), raise | replay merges batch by euid onto the intact buffer → no-op; journal cleared after the replay persist; EF row re-polls and re-runs its note; TF batch flushes next tick | funnel re-poll / timer tick (batch: replay) |
| 3 | P2 → P3 dispatch | S: buffer EMPTIED on disk (state active, cooldown set; the row's mid is nowhere in S) / D: `pk~` pending (EF) or untouched (TF) / J: batch present / Inbox: row present (EF) / RAM: ctx (EF) | crash before dispatch: dispatch never happened | replay restores the batch (old entries) → they ride the next flush; EF row re-polls and re-dispatches its OWN text (one duplicate turn of the row text only — it was in the pre-crash bundle AND in the re-poll: W-A) | funnel re-poll / timer tick (batch: replay) |
| 4 | P3 positive handoff → P4 mark (EF) | S: emptied / D: `pk~` + row `pi~` pending / J: batch UNMARKED (pre-note entries only — never the row) / Inbox: row present / RAM: ctx + bundle handed off | mark write fails persistently: batch stays unmarked, NO unlink (a P5 promote would still be missing), funnel tail ends after inline retry | row re-polls: pending records suppress nothing (L1) → the row text re-dispatches (duplicate per retry cycle, W-A); on a succeeding cycle mark+promotes converge; the batch replays once on a crash (W-A) | inline retry → next re-poll's funnel (resolution step) |
| 5 | P3 positive handoff → P4 mark (TF) | S: emptied / D: untouched / J: batch UNMARKED (whole batch) / Inbox: none / RAM: bundle handed off | mark write fails persistently: batch unmarked; NO re-dispatch in-process | replay re-delivers the batch once (W-A); a live process's next tick resolution step repeats the mark and pops on success | next timer tick (resolution step) |
| 6 | P4 mark done → P5 confirms (EF) | S: emptied / D: `pk~`+`pi~` pending / J: batch MARKED / Inbox: row present / RAM: — | a P5 promote fails: row NOT unlinked; batch already replay-safe; funnel tail keeps pending records pending | replay: marked batch skipped+removed (no dup); row re-polls: `pk~` pending → dispatches again (duplicate per cycle, W-A) until promotes+unlink succeed | next re-poll's funnel |
| 7 | P5 confirms done → P6 unlink (EF) | S: emptied / D: confirmed `dk~`+id / J: batch MARKED / Inbox: row present / RAM: — | unlink fails: row stays; content is safe everywhere | re-poll drops the row on the confirmed record (no dup); unlink retried | next re-poll |
| 8 | P6 unlink done → P7 pop (EF/TF) | S: emptied / D: confirmed / J: batch MARKED / Inbox: gone (EF) | pop fails or is lazy: batch stays in J | replay skips `delivered` batches and removes them (no dup; disk hygiene only) | replay |
| 9 | protocol append → ledger confirm (protocol path) | S: `prot.messages` persisted WITH mid+euid / D: `pk~` pending / J: none / Inbox: row present | crash or confirm fail anywhere here | re-poll: the persisted mid IS G2/state evidence → row dropped as duplicate regardless of the ledger state (no dup); confirm retried | re-poll funnel |
| 10 | buffered persist → L4/L6 confirms (buffered path, no flush: silent/participant-flip/protocol variants) | S: entry with mid+euid on DISK / D: `pk~` pending (row may have been pre-stamped) / J: empty / Inbox: row present | state persist done, confirm fail or crash | re-poll: state-backed mid evidence drops the row (no dup); the buffered entry flushes later with its euid | re-poll funnel / flush |
| 11 | re-arm restore → re-arm persist (F2/F3) | S: emptied on disk (post-flush) / D: pending released or pending / J: batch retained / Inbox: row present (EF) / RAM: entries staged | re-arm persist fails: J7 EMPTY-STATE case — batch is the SOLE durable copy, retained; raise | replay merges the batch entries into current S (real merge, not no-op), persists, clears J; the staged in-RAM copy is subsumed by the replay's euid merge | resolution step of the next flush attempt; after restart: replay |
| 12 | re-arm persist → pop | S: entries re-armed + persisted / D: per F2 / J: batch retained / Inbox: row present | pop fails: batch stays | replay merges by euid onto identical entries → proven-coverage no-op, pop retried/cleared | replay |
| 13 | replay partial merge (crash DURING replay) | S: partially merged / D: untouched or progressed / J: partially processed (pops only after a succeeded replay persist) / Inbox: — | repeated crash at ANY replay point: every re-run applies the same deterministic merge; euid identity makes re-merges no-ops; a repeated crash cannot corrupt the JQ decision layer (qid dedup) | replay completion idempotent (J10); no loss, no dup | next start's replay |
| 14 | replay persist fails (no crash) | S: merged in RAM only / J: kept | persist re-run next start; journal kept | as left | next start's replay |
| 15 | J write fails (no crash) on any P1 | as row 1 | J2 rollback; abort; row stays / pass skipped | as left | funnel re-poll / timer tick |
| 16 | S persist fails (no crash; buffered path — silent AND participant) | S: rolled back to disk truth / J: empty / Inbox: row present | rollback + raise, unified rule | row retried; no loss | re-poll |
| 17 | TF S persist fails (no crash) | S: disk = pre-flush truth, RAM restored / D: untouched / J: batch popped (content durable in S — the checked persist IS the commit; pop happens only on persist success) | skip pass; retry next tick | as left | next timer tick |
| 18 | no-recipient at dispatch (EF/TF: thread deleted / no members / no handler) | S: per-flow / J: batch (unmarked) / D: P0 stamps only (EF) | NOT a positive handoff (J4): re-arm + warning; J7 retirement rule applies once the re-arm persist succeeds; variants tested WITHOUT restart | with restart: replay re-arms the batch into the NAME-KEYED state (the state entry persists without a live thread); a re-created same-name thread resumes it; content never silently discarded; each attempt re-warns (liveness) | funnel re-poll (EF) / next tick (TF); after restart: replay |
| 19 | quarantine boundary (replay only): pure-legacy S+J overlap | S: buffer with identical legacy identity / J: batch with entries sharing that identity (ANY multiplicity incl. 1:1) / JQ: — | JQ write fails: batch retained in J; no S mutation by this batch | batch quarantined (JQ write, atomic), popped only after the JQ persist; S untouched; `qid` dedup makes re-runs no-ops; decision pending → startup warning | operator decision in JQ; replay applies it |

Direct-dispatch and buffered-entry rows (DIR/no-flush paths):

| # | Boundary | Start state | Failure without restart | Outcome with restart | Owner |
|---|---|---|---|---|---|
| 20 | DIR handoff → P5 confirm | S: no flush writes / D: row id PENDING / J: none / Inbox: row present | pending released on exception → re-dispatch on retry (at-least-once if the return lied); crash without release: pending stays pending | re-poll re-dispatches (W-A, direct-handoff class) until confirmed; then the row drops | re-poll funnel |
| 21 | DIR confirm → unlink | S: — / D: confirmed / J: none / Inbox: row present | unlink fail: benign | re-poll drops on the confirmed id; unlink retried | re-poll |
| 22 | buffered-path RAM append → S persist (EF-less append, no flush context) | S: old buffer / D: `pk~` pending / Inbox: row present | no durable copy yet: rollback on persist fail | disk loads old buffer; re-poll re-runs the pipeline; no loss, no dup | re-poll |

Orphan/liveness guarantee rows:

| # | Situation | Durable state | Behavior |
|---|---|---|---|
| 23 | Batch pending, owner thread deleted | J: batch (unmarked/marked) | kept; replay re-arms into the name-keyed state (S gains the thread blob); re-created thread resumes; warning per attempt (no silent drop, no unbounded RAM growth — the file is the storage) |
| 24 | Batch pending, re-arm persist keeps failing | J: batch; S: post-flush | resolution step repeats each flush attempt; every attempt warns; content stays in J (sole copy) or S — never dropped; surfaced each attempt |
| 25 | Quarantined entries undecided | JQ: record, decision null | never delivered/dropped; startup warning each start; the only loss path is the recorded operator decision (W-L) |
| 26 | Tombstone identity never confirms (engine) | tomb: bundle + progress | retire blocked, operator-visible pending (E5); re-offers ride W-C |

**Loss statement.** No matrix cell loses content except the three
enumerated boundaries: W-B (no identity exists to protect), the recorded
operator loss decision (W-L), and the pre-crash unknown of I3's honest
residual (legacy id-less bundles). Loss anywhere else is a §12 acceptance
failure. Duplicate turns are bounded exactly by W-A/W-B/W-C as stated.

## 10. a2a digest engine — invariants and crash matrix

Engine invariants (the wrapper-side counterparts of sections 2–5):

- **E1 (record before publish):** the emissions record is durable before
  the bundle file exists.
- **E2 (retire after persist):** records retire only after the reconciled
  state persisted; a failed persist keeps the records and blocks the peer.
- **E3 (schema-strict, nested):** per §1.1 E2 validation; any violation
  fails closed: bytes preserved, publish blocked.
- **E4 (recovery identity + re-publish, horizon-honest):** an unresolved
  record is re-published with its ORIGINAL `bundle_id` and chat type; the
  core's dedupe recognizes the repeat WITHIN its retention horizon (W-C)
  — beyond it the re-publish arrives as a fresh turn, documented. A
  record is retained until publish AND the reconciled state persist both
  succeeded. A publish failure aborts with the record kept.
- **E5 (progress is durable and per-entry):** the tombstone carries the
  recovered progress as per-entry identities (I3); merged legacy sources
  and their progress are persisted before either source is unlinked; a
  retire requires EVERY entry identity confirmed (W-C does not govern the
  tombstone's own progress — only the core's ledger horizon does).
- **E6 (serialization):** the engine's ledger and state
  read-modify-writes follow the same no-await-inside-RMW rule as the
  adapter (J3).
- **E7 (restartable main→tombstone merge, source generation):** when main
  and tombstone both exist: parse both fail-closed (a corrupt source
  blocks the merge; nothing is renamed or unlinked until every source
  parses). Compute per-entry ids: tombstone entries keep existing ids
  (explicit, then stamped `syn:`), main entries are stamped
  `syn:<ordinal>:<hash>` per I3 with the main file's frozen top-to-bottom
  order. Main entries whose stamped id is already in the tombstone's
  `absorbed_main` list are SKIPPED (already absorbed by an earlier merge
  run — their ordinal/content cannot change, main is never rewritten);
  the rest join. Write the tombstone FIRST — one atomic write carrying
  `bundles` (existing tombstone bundles + newly absorbed main bundles,
  order frozen once written), `recovered` (carried over), and
  `absorbed_main` (the stamped ids of ALL main entries included to date)
  — then `main.unlink()`. A crash anywhere after the tombstone write but
  before the unlink converges: the next take re-reads both files, the
  absorbed marker suppresses re-offers, missing-but-new main entries join
  with their own stamped ids, and the merge write is idempotent. A crash
  before the tombstone write changes nothing (the write is atomic). A
  failed tombstone write or unlink keeps both sources; the next take
  retries deterministically.
- **E8 (legacy progress migration):** progress ids already stored in a
  legacy tombstone (`recovered` list) are migrated at the first tombstone
  write: an id matching an entry's explicit id or an already-stamped
  `syn:` id maps 1:1; the deprecated single content-hash id
  (`a2a_digest_<sha(peer|text)[:12]>` of the pre-revision re-write) maps
  by matching merged entries' legacy hashes — EXACTLY ONE matching entry
  → the id converts to that entry's per-entry id; MULTIPLE matching
  entries (identical twins) → the mapping is refused for that id: both
  entries stay unconfirmed (re-delivery of possibly-already-recovered
  content = the I3 honest residual under W-C; never a guess about WHICH
  twin was recovered — that would be an unrecorded loss). Migration is
  idempotent and restart-safe (it rides E7's atomic tombstone write).

Engine crash/failure matrix — every cell is a fault/injection test case;
"without restart" rows name the in-process owner; "with restart" names
the converging next take/pass:

| # | Boundary | Start state (E2 / bundle / E1 / tomb / main) | Without restart | With restart | Owner |
|---|---|---|---|---|---|
| 1 | record write → publish | record present / bundle absent / E1 old / — / — | publish write fails: flush aborts, entries queued, record kept | take re-runs: reconcile re-publishes with the ORIGINAL bundle_id (E4, W-C horizon) | next flush pass / take |
| 2 | publish → E1 persist | record present / bundle present / E1 old / — / — | E1 persist fails: RAM trims rolled back, record kept, peer blocked (stale-reset retry path rides the periodic pass) | same convergence; reconcile retries | periodic reconcile pass |
| 3 | E1 persist → retire (reconcile) | record present / bundle present / E1 persisted / — / — | retire (ledger rewrite) fails: stale records stay and re-reconcile idempotently (the bundle re-write lands under the same bundle_id; W-C) | same | reconcile pass |
| 4 | legacy main corrupt | — / — / old / present(valid) / present(CORRUPT) | merge refused FAIL-CLOSED: sources kept, NOTHING renamed/unlinked/merged; corrupt main never retired (it holds unknown data) | same until repaired (operator) | operator |
| 5 | legacy tombstone corrupt | — / — / old / present(CORRUPT) / present(valid) | merge refused fail-closed; main entries may re-offer (they ride the take unconfirmed from main); tomb never touched | same until repaired | operator |
| 6 | tombstone write → main unlink (E7) | — / — / old / tomb(+merged, absorbed_main stamped, progress carried) / main still present | unlink fails (OSError): sources kept; next take re-runs E7 — absorbed ids skip, content converges, then unlinks | restart after crash: same convergence; NO double-offer (absorbed_main + per-entry ids), no loss | take pass; operator only if the disk stays unwritable |
| 7 | repeated crash across E7 (crash, restart, crash again before convergence) | per row 6 (any intermediate point) | n/a (restart-boundary rows) | every restart re-derives from (main, tomb) alone; the pair is the single source of truth; absorb markers make each step idempotent → converges by induction over takes | next take per restart |
| 8 | re-write → progress stamping (E5) | — / present / E1 old / tomb written, progress not yet advanced for entry X / — | progress write fails: old progress kept; X stays unconfirmed | X re-offers on the next take with the SAME per-entry id (I3) → the re-write collapses in the core ledger within W-C | next take |
| 9 | progress persists → retire | — / present / E1 persisted / every identity confirmed / — | retire unlink fails: tomb kept; re-take finds all confirmed → retire retried | same; identical id-less twins are TWO occurrences (I3) and BOTH must confirm — one block keeps the tomb, operator-visible | take pass (operator if never confirming) |
| 10 | legacy progress migration ambiguous (E8) | tomb `recovered` contains a deprecated hash id shared by ≥2 merged entries | migration refuses the id (E8) | both twins stay unconfirmed → re-offer (W-C re-delivery, I3 residual); documented in the take log | take pass; operator may intervene manually |

The engine NEVER aggregates progress by a shared content hash, never
collapses same-content ids, and never retires while any identity is
unconfirmed or any source is corrupt.

## 11. Concurrency contract

- The adapter is a single asyncio loop with a single poll consumer; one
  inbox row is processed at a time.
- Journal/state/ledger read-modify-write sequences contain no await
  points — they are atomic with respect to every other task. The
  post-handoff tail (P4–P7) is entirely await-free.
- **Per-bid ownership** (§9.1) is binding: only the owning task, the
  thread's next-flush-attempt resolution step, J8 supersession and the
  replay ever touch a bid.
- The silent timer may overlap an entry flush at `await` boundaries only;
  journal batches are independent (J3) and supersede only per J8
  (euid-subset). Overlapping flushes of the same thread produce separate
  batches, both covered; when the timer and an entry flush race, the
  timer's resolution step per §9.1 processes pending thread batches only
  when it wins the race — otherwise it defers to the entry flush's
  ownership (no double resolution: the resolution step is also under the
  no-await RMW rule, so two attempts cannot interleave mid-resolution).
- The replay runs before the poll loop starts (connect) and is
  synchronous (J9); JQ decisions apply there.
- Fault-injection tests cover: timer flush overlapping entry flush on the
  same thread, two entry flushes in one poll pass, a replay racing a
  (simulated) flush, resolution-step overlap between timer and entry
  flush, and cancellation exactly at P3 (the only cancellation point).

## 12. Acceptance for the rewrite

1. Every invariant holds and has at least one test that fails when it is
   broken.
2. Every crash/failure-matrix row (§9.4 and §10) has a fault-injection or
   error-injection test at the documented boundary, covering BOTH its
   without-restart and with-restart columns, plus the repeated-crash rows
   (rows 13 and 7).
3. The state machine (§8) is pinned by variant tests — including the
   pinned deviations: burst-at-window-open (cap 1, `always`),
   window-due entry flush without burst, series non-trigger with no
   ledger append, ledger-copy pruning at render, and the timer's
   empty-buffer reset.
4. The suite stays green throughout; new tests extend it.
5. Migration and collision tests: S-internal twins survive with distinct
   euids; the pure-legacy S+J overlap is QUARANTINED at every multiplicity
   (1:1 included) with both operator outcomes tested (`deliver` and
   `adopt_as_duplicate`) plus the undecided-pending behavior and the
   JQ-write-failure retention; every crash point of J10 replays
   idempotently (including the quarantine boundary); engine twins recover
   as two deliveries (I3); the tombstone retires per-entry only.
6. Engine merge restartability (E7): tomb-write→unlink crash, repeated
   crash across merges, unlink failure, and a main file that grew between
   merge attempts all converge with no double-offer and no loss; E8 runs
   for single-match, twin-match and explicit-id progress.
7. Every no-recipient variant and every retry-without-restart cell has a
   named test; the timer rows include the mark-failure path; the orphan
   rows (23–26) are covered as behavioral tests.
8. The dedupe horizon under cap pressure (L7/E4/W-C) is pinned by test on
   both sides.
9. Post-handoff contract tests: mark-first ordering (mark before unlink,
   mark idempotent), P5 failure holding the row, cancellation exactly at
   P3 (no re-arm, no release), the J7 empty-state resolution (real merge,
   then pop) and the proven-coverage no-op.
10. W-B behavior: an id-less row re-delivers on every retry and is never
    consumed silently; W-A direct-handoff class covered.
11. No task references, no personal names in code, comments, docstrings,
    tests or commits (sweep before every commit).

### Findings 1–9 mapping (the nine findings of the review that failed revision 2, demonstrable per contract)

| # | Finding | Where addressed |
|---|---|---|
| 1 | `dispatched`-flagged ledger copy misread as already-buffered | L5 (delivered copies excluded); §1 S schema (explicit `dispatched`); §9.4 buffered rows |
| 2 | state ids not bridge-qualified | I1 — qualified `(bridge, mid)` stored/compared everywhere; §1 schemas |
| 3 | replay dedupe on sender/text/ts | I2/I4 (euid, per-copy stamping, distinct twins); I3 (legacy-only per-entry synthetic ids); J5/J11 (content matching migration-only, exact-only, never cross-thread, now quarantine-not-collapse) |
| 4 | timer ignores state-save failure | J2 applied to the timer path; §9.4 rows 15/17; §8 persist duty |
| 5 | no-op without recipient counts as delivery | J4 (explicitly NOT a positive handoff — re-arm + warning); §9.4 row 18; W-A scoping |
| 6 | stranded batch id after re-arm-save failure | J4 one retirement rule; J7 resolution ownership incl. the empty-state case; §9.4 row 11 |
| 7 | participant state-save failure orphans the batch after journal write | G1 (unified rollback+raise, fall-through removed); §9.4 row 16; J7 (batch popped per the authoritative disk copy) |
| 8 | corrupt journal overwritten | W3; J6 |
| 9 | emissions validation missing `bundle_id` | E3 (non-empty string, nested-strict, fail closed) |

### Findings 1–8 mapping (the eight findings of the review that failed revision 3.2, demonstrable per contract)

| # | Finding | Where addressed |
|---|---|---|
| 1 | legacy twins collapsed despite no-loss claim | J5 rule 3 (quarantine, no auto-collapse at ANY multiplicity incl. 1:1), JQ schema + operator decision contract; W-L reframed as the quarantine boundary; §9.4 row 19; §12.5 |
| 2 | engine merge not restartable after tomb-write crash before main-unlink | E7 (frozen main order, per-entry `syn:` ids, `absorbed_main` marker, idempotent convergence), I3, E8 (existing progress migration incl. ambiguous-hash refusal); §10 rows 6–10; §12.6 |
| 3 | post-handoff D-/mark-fail, cancellation, retry ownership, timer/funnel interleavings; J7 empty-S as sole copy | §9.1 phase/ownership contract (P0–P7, per-bid owner, resolution step), §9.2 demarcation, J4 mark-first point-of-no-return, J7 empty-state real-merge resolution, L3 cancellation scope, F1/F4 tail, §9.4 rows 4–8/11/20, §11, §12.7/9 |
| 4 | EF matrix claimed non-existent state evidence; variant-specific gaps | §9.4 EF/TF/DIR split with concrete start states (row mid never in S; G2 does not fire for the row; TF: no row, D untouched), rows 1–3/9/10, G2 scoping note, §12.2 |
| 5 | duplicate/loss boundaries overstated | §9.3 honest taxonomy (W-A incl. direct non-batch handoff, W-B id-less rows, W-C min(TTL, cap) horizon both sides, W-L quarantine), L7, E4 horizon caveat, I5, rows 20/21, §12.8/10 |
| 6 | transition/legacy schemas incomplete | §1.1 nested current schemas (S `dispatched`, D namespaces, J/Q, E1 ring fields, E2 nested), §1.2 legacy schemas (bare-list tombstone, dict forms, `recovered` defaults, adoption stances) with validate-before-mutate migration policy |
| 7 | pinned state machine diverged from implementation | §8 reworked from the code: idle/active/digesting rows 1–10, burst-at-open, window-due-on-entry, series no-append (decided pin), render empties ledger copies, timer empty-reset, non-goals list |
| 8 | matrix not executable; engine fault rows missing; handoff guarantee vague | §9.4 concrete start states + owner + no-restart/restart columns + rows 13/23–26 (repeated crash, orphan liveness), §10 rows 1–10 (record/publish/persist/retire/progress/unlink fails, corrupt-source combos), §9.2 exact demarcation (observable handoff, not durable turn execution; no-recipient named as gateway/boundary surface), §12.2 |
