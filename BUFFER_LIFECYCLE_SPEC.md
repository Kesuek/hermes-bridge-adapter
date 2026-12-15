# Buffer Lifecycle Specification

Binding contract for the review-rewrite round (revision 3). Behavioral
changes are checked against the invariants and the crash matrices below.
Reviewers review against THIS document, not against the previous
implementation.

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
  ledger writes, journal writes and the unlink decision (F5).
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
- **I3 (stable recovery id, legacy only):** a legacy emissions/tombstone
  entry without an id uses the deterministic hash of
  `(peer, sender, ts, text)` as its recovery identity — consistently
  across the recovery writer and the replay filter. Entries identical in
  ALL four fields are indistinguishable legacy data: they are recovered
  as one delivery; the surplus occurrences remain in the source until the
  operator resolves them (documented data condition, never silently
  deleted).
- **I4 (persisted discriminator):** the first persist of a migrated
  occurrence writes its `euid` into the owning state/journal — the
  discriminator survives restarts.
- **I5 (id-less inbox rows):** SDK-written inbox rows always carry a
  stable id (stamped at write time). Rows without any identifier (manual
  drops, legacy) are at-least-once with possible duplication across
  crashes — explicitly bounded, documented behavior, never silently
  consumed.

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
- **L7 (retention horizon):** pending entries are NEVER pruned by TTL or
  cap while their inbox row, journal batch or state entry can be retried.
  Confirmed entries are pruned by TTL; under cap pressure the cap evicts
  confirmed entries first, oldest first. The dedupe guarantee therefore
  holds at least for the TTL horizon; beyond it, redelivery of very old
  messages is possible and documented.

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
- **J4 (delivery commit is two-step):** after an explicitly positive
  handoff (`handle_message` returned without exception) the batch is
  first durably MARKED `delivered` (atomic J write), then physically
  removed. A missing thread, recipient or handler is NOT a positive
  handoff: the batch is re-armed and retained with a warning. A crash
  between mark and removal is safe: the replay skips `delivered` batches
  and removes them.
- **J5 (replay ordering + restore filter):** the replay merges all
  non-`delivered` batches into the state, PERSISTS the state, and only
  then removes the journal file. A failed replay persist keeps the
  journal. Restore filter: an entry whose qualified `mid` is
  CONFIRMED-dispatched in D is NOT restored (its delivery already
  committed); a batch whose entries are all confirmed-dispatched is
  retired instead of restored (J8 semantics at replay time). Merge
  fallback for the migration window (one side carries a fresh `euid`, the
  other side is still id-less on disk): match on legacy identity
  (`(mid, sender, ts)`, respectively `(sender, text, ts)` for mid-less
  entries) and ADOPT the existing disk occurrence — never assign a second
  `euid` to the same occurrence.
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

Persist/rollback duty: every transition that empties or re-arms the buffer
persists under the journal rules (J1/J2/J7); the snapshot/rollback helpers
cover exactly the mutated state dict. Non-goals: no new states, no new
profile knobs, no semantic changes to cooldown/burst/window math.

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

**Loss is impossible in every cell.** Duplicate turns are bounded to the
documented at-least-once windows (post-dispatch crash before the
confirm/mark) — the same semantics as the previous generation, now
explicitly enumerated. Each row is a fault-injection test case.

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
| legacy main → tombstone merge | — | — | — | partial | sources kept on corrupt/failed merge; retry. No loss. |
| tombstone merge → progress persist | — | present | old | merged (no progress) | re-writes re-offer by I3; identical legacy entries recover once (I3 documented data condition). |
| progress persist → retire | — | present | persisted | retired | — |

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
5. No task references, no personal names in code, comments, docstrings,
   tests or commits (sweep before every commit).
