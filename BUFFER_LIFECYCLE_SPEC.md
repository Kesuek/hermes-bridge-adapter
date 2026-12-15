# Buffer Lifecycle Specification

Binding contract for the review-rewrite round (revision 2). Behavioral
changes are checked against the invariants and the crash matrices below.
Reviewers review against THIS document, not against the previous
implementation.

## 0. Surfaces and durability scope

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
exactly one current schema (section 1) and a defined set of legacy schemas
accepted on read (section 10); anything else is corrupt (W3).

## 1. Durable state files and schemas

| File | Owner | Content |
|---|---|---|
| `unified_threads.json` (S) | adapter | per-thread adaptive state: `state`, `buffer[]`, `digest_until`, `cooldown_until`, timestamps; buffer entries are `{ts: number, sender: string, text: string, mid?: string, euid: string}` where `mid` is the bridge-qualified message id; `prot.messages[]` entries are `{ts, sender, sender_name, text, mid?, euid}` |
| `dedup_map.json` (D) | adapter | two-phase ledgers: `dk~<key>` confirmed dedupe keys, `pk~<key>` pending dedupe keys, `pi~<bridge>~<id>` pending dispatched ids, `<bridge>~<id>` confirmed dispatched ids |
| `unified_flush_journal.json` (J) | adapter | `{"batches": [{bid, name, entries: [{ts, sender, text, mid?, euid}], window, bridge, ts}]}` — one entry per in-flight dispatch, never overwritten by a sibling |
| `a2a_digest_states.json` (E1) | wrapper engine | per-peer digest state + disposition ring |
| `a2a_digest_emissions.json` (E2) | wrapper engine | `{"records": [{peer: string, bundle_id: string, ts: number, chat_type?: string, entries: [{id?: string, sender: string, text: string, ts: number}]}]}` — persisted BEFORE the bundle file exists |

**Legacy read schemas (accepted on read, migrated on first write):**
buffer/protokoll/journal entries without `mid`/`euid` are accepted; on
their first persist after this revision they gain the durable occurrence
id (I4). Emissions records without `chat_type` default to `direct`.
Entries missing required fields are corrupt (W3), not migrated.

## 2. Identities

- **I1 (qualified message id):** a message id is `(bridge, mid)`, stored
  and compared in the qualified form everywhere.
- **I2 (occurrence identity):** every buffered/journalled/collected
  occurrence gets a **durable unique entry id (`euid`, uuid4)** assigned
  before its first acknowledgement, persisted across state, journal and
  replay. Replay and re-arm dedupe on `euid`. Two occurrences with
  identical sender/text/timestamp are two distinct messages (distinct
  `euid`).
- **I3 (stable recovery id, legacy only):** a legacy pending entry without
  an id uses the deterministic hash of `(peer, text)` as its recovery
  identity — consistently across the recovery writer and the replay
  filter. Distinct legacy occurrences with identical `(peer, text)` are
  covered by E4's durable progress marking (one recovery delivery), which
  is the documented legacy behavior.
- **I4 (persisted discriminator):** the first persist of a migrated
  id-less occurrence writes its `euid` into the owning state/journal —
  the discriminator survives restarts.

## 3. Two-phase ledgers (D)

- **L1 (pending does not suppress):** pending entries (`pk~`, `pi~`) never
  cause a drop. Only confirmed entries suppress a retry.
- **L2 (confirm on durable consume):** promotion happens exactly when the
  message reached a durable outcome: dispatched (turn handed to the
  agent), durably buffered, durably collected, or an intentional
  deterministic drop.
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
- **L7 (retention horizon):** confirmed entries are pruned by TTL/cap.
  Pending entries are NEVER pruned by TTL or cap while their inbox row,
  journal batch or state entry can be retried; the cap evicts confirmed
  entries first. Dedupe guarantees beyond the TTL horizon are explicitly
  out of scope.

## 4. Flush journal (J)

- **J1 (journal before commit):** the batch is durably journalled BEFORE
  the emptied buffer state is persisted (crash windows in the matrix).
- **J2 (checked journal write):** a failed journal write blocks the flush
  commit: rollback to the pre-flush snapshot + raise (row stays).
- **J3 (batch identity, serialized mutations):** every batch carries a
  unique `bid`. The adapter is a single asyncio loop; every journal
  read-modify-write is synchronous (no await inside the RMW), so batches
  cannot interleave. A pop removes exactly its `bid` and re-checks the
  content it removes.
- **J4 (pop only on confirmed outcome):** a batch is removed after (a) the
  delivery is confirmed by an **explicit positive handoff result** —
  a missing thread, recipient or handler is NOT success: the batch is
  re-armed and retained with a warning — or (b) a re-arm/rollback whose
  state persist succeeded.
- **J5 (replay ordering):** the replay merges all batches into the state
  (euid-deduped), PERSISTS the state, and only then removes the journal
  file. A failed replay persist keeps the journal.
- **J6 (corrupt journal):** an unreadable/corrupt journal fails closed:
  new flushes abort, bytes stay untouched, manual repair.
- **J7 (batch cancellation on state-write failure):** if the emptying
  state write fails after a successful journal write, the batch REMAINS
  in the journal (it is the only durable copy of the content). The state
  rolls back to the pre-flush snapshot. The gates treat an unresolved
  batch as coverage: a row whose identity is covered by an unresolved
  batch is not re-buffered until the batch resolves (delivered or
  re-armed-and-persisted).
- **J8 (supersession on confirmed delivery):** a confirmed delivery
  retires every journal batch whose entries are a subset of the delivered
  batch's entries (euid-set inclusion), with checked persistence. It never
  retires batches with uncovered entries.

## 5. Funnel transaction

- **F1 (success):** promote pending dedupe key → confirm pending ids —
  all promotions in ONE atomic `dedup_map.json` write (L6) → if a flush
  context is present, retire its batch (and any J8-superseded batches) →
  then unlink the row.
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

## 6. Mode gates

- **G1 (silent/participant buffering):** pre-note snapshot → note →
  journal (if flush, J1/J2) → persist. Persist failure: rollback +
  raise — silent never dispatches raw text (read-only contract),
  participant keeps the row for retry.
- **G2 (already-buffered replay):** per L5/L6, using the state-carried
  qualified mid.
- **G3 (protocol collect):** same pattern with `prot.messages` as the
  durable target; failed persist rolls the in-RAM append back before
  raising; the id is confirmed only after the persist succeeded.
- **G4 (flush-on-entry re-arm):** the re-arm/journal content is the
  PRE-note buffer only; the current row re-delivers its own text on
  retry.

## 7. Crash matrix — adapter side

For every durable operation pair. "delivered" = the agent turn happened.

| Crash between | S | D | J | Restart result |
|---|---|---|---|---|
| note (RAM) → journal write | old buffer | untouched | empty | disk truth loads: buffer intact; retry re-adds the row. No loss. |
| journal write → state persist | old buffer | pending pre-stamps | batch | replay merges by euid onto the intact buffer → no-op; journal cleared after persist. No loss, no dup. |
| state persist → dispatch | buffer emptied (+ mid) | pending | batch | replay restores the batch → entries re-deliver. No loss (turn never happened). |
| dispatch (success) → dedupe-map confirm write | buffer emptied (+ mid on disk) | pending | batch | recovery from durable state: the mid rides the buffer entry (G2) → the re-poll drops as duplicate; the batch re-delivers — **documented at-least-once window**. |
| dedupe-map confirm write → journal pop | buffer emptied | confirmed | batch | J8/J4: the pop completes (or the batch is subsumed). No dup. |
| journal pop → row unlink | buffer emptied | confirmed | cleared | re-poll: confirmed ledgers drop the row. No dup. |
| protocol append → ledger confirm | messages persisted (mid) | pending | — | G3 recovery: the mid rides the persisted messages → the re-poll drops. No dup. |
| re-arm restore → re-arm persist | emptied | pending | batch | replay restores the batch. No loss. |
| re-arm persist → journal pop | re-armed | pending | batch | replay merges by euid onto identical entries → no-op, journal cleared. No loss, no dup. |

**Loss is impossible in every cell.** The residual duplicate risk is
bounded to the documented windows (dispatch-success → confirm-write; the
replay re-delivery after a dispatch crash) — both are the documented
at-least-once semantics. Each boundary is a fault-injection test case.

## 8. a2a digest engine (wrapper side)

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
- **E6 (engine crash matrix):** record → publish → state persist → retire,
  and legacy main → tombstone → rewrite → progress → retire: each boundary
  has a fault-injection test; a crash at any boundary leaves either the
  record/tombstone (re-delivery with the stable id) or the confirmed
  outcome (retired).

## 9. Acceptance for the rewrite

1. Every invariant holds and has at least one test that fails when it is
   broken.
2. Every crash-matrix row (sections 7 and E6) has a fault-injection test
   at the documented boundary.
3. The suite stays green throughout; new tests extend it.
4. No task references, no personal names in code, comments, docstrings,
   tests or commits (sweep before every commit).
