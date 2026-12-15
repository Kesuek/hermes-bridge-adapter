# Buffer Lifecycle Specification

This document is the binding contract for the review-rewrite round. Every
behavioral change in the rewrite is checked against the invariants and the
crash matrix below. Reviewers review against THIS document, not against the
previous implementation.

Scope: the adapter-side buffer lifecycle (adaptive state machine, unified
mode gates, two-phase ledgers, flush journal, processing funnel) and the
wrapper-side a2a digest engine (emissions ledger, recovery).

Out of scope: anything not listed under "Surfaces".

## 1. Durable state files

| File | Owner | Content |
|---|---|---|
| `unified_threads.json` (S) | adapter | per-thread adaptive state: `state`, `buffer[]`, `digest_until`, `cooldown_until`, timestamps; buffer entries carry `ts/sender/text` and optionally `mid` (bridge-qualified message id) |
| `dedup_map.json` (D) | adapter | two-phase ledgers: `dk~<key>` confirmed dedupe keys, `pk~<key>` pending dedupe keys, `pi~<bridge>~<id>` pending dispatched ids, `<bridge>~<id>` confirmed dispatched ids |
| `unified_flush_journal.json` (J) | adapter | `{"batches": [{bid, name, entries[], window, bridge, ts}]}` — pending rendered batches, one entry per in-flight dispatch |
| `unified_threads.json` protokoll | adapter | `prot.messages[]` (each carries `mid`) |
| `a2a_digest_states.json` (E1) | wrapper engine | per-peer digest state + disposition ring |
| `a2a_digest_emissions.json` (E2) | wrapper engine | `{"records": [{peer, bundle_id, ts, chat_type, entries[]}]}` — records persisted BEFORE the bundle file exists |

Rules common to all files:

- **W1 (atomic write):** every write is atomic (temp + rename). A reader
  never sees a torn file.
- **W2 (checked write):** every write whose failure would change what the
  next crash loses MUST be checked. A failed durable write blocks the state
  transition it was supposed to record (rollback + retry later), never
  "best effort continue".
- **W3 (schema-strict read):** a read that returns corrupt data (wrong
  schema, wrong types at any nesting level required by the contract, invalid
  encoding) fails closed: the file's bytes are preserved, the consuming
  operation aborts, nothing is overwritten. Only "file missing" reads as
  empty.

## 2. Identities

- **I1 (qualified message id):** a message id is `(bridge, mid)`. Buffer
  entries and protokoll entries store the qualified form. Comparisons
  against the ledger and the state always compare the qualified form.
- **I2 (entry identity):** the identity of one buffer/journal entry is the
  triple `(bridge-qualified mid, sender, ts)`. Replay and re-arm dedupe on
  this triple. Two entries with the same sender/text but different
  timestamps are two legitimate messages.
- **I3 (stable recovery id):** a legacy entry without `mid` gets the
  deterministic hash of `(peer, text)` as its recovery identity. The same
  derivation is used by the recovery writer and the replay filter.

## 3. Two-phase ledgers (D)

- **L1 (pending does not suppress):** a pending entry (`pk~`, `pi~`) never
  causes a drop. Only confirmed entries (`dk~`, bare id) suppress a retry.
- **L2 (confirm on durable consume):** a pending entry is promoted to
  confirmed exactly when the message reached a durable outcome: dispatched
  (turn handed to the agent), durably buffered, durably collected, or an
  intentional deterministic drop. The promotion happens in the funnel on
  completion, or immediately in a branch that consumed the content
  durably before returning.
- **L3 (release on abort):** an exception or cancellation in the pipeline
  releases every pending entry of that call. The retry re-stamps them.
- **L4 (immediate confirm for durable branches):** branches that write the
  message content into a durable state file (buffer append, protokoll
  append) promote the id immediately after that persist succeeds — a crash
  between the state write and the per-file unlink then reads as duplicate,
  not as a second copy.
- **L5 (pending does not double-count):** the already-buffered check
  compares the message id against entries that are NOT yet delivered
  (`dispatched` ledger copies are excluded).

## 4. Flush journal (J)

- **J1 (journal before commit):** the batch is durably journalled BEFORE
  the emptied buffer state is persisted. Crash windows:
  - before the journal write: the disk state still carries the entries →
    no loss, no journal needed.
  - after the journal write, before the state persist: disk carries the
    old entries AND the journal → replay merges by I2 (no duplication).
  - after the state persist: disk carries an empty buffer + journal →
    replay restores the batch.
- **J2 (checked journal write):** a failed journal write blocks the flush
  commit: the state rolls back to the pre-flush snapshot and the caller
  raises (row stays for retry).
- **J3 (batch identity):** every batch carries a unique `bid`. Parallel
  flushes append separate batches; nothing overwrites another batch.
- **J4 (pop only on confirmed outcome):** a batch is removed only after the
  delivery is confirmed (successful dispatch) or after a re-arm whose state
  persist succeeded. A failed re-arm persist keeps the batch.
- **J5 (replay ordering):** the replay merges all batches into the state
  (I2-deduped), PERSISTS the state, and only then removes the journal file.
  A failed replay persist keeps the journal for the next replay.
- **J6 (corrupt journal):** an unreadable/corrupt journal fails closed:
  new flushes abort (J2), the bytes stay untouched, manual repair.

## 5. Funnel transaction

The processing funnel wraps every inbox file's pipeline in one ordered
sequence:

- **F1 (success):** promote pending dedupe key → confirm pending ids →
  (flush context present) pop the journal batch by `bid`.
- **F2 (exception/cancellation):** release pending dedupe key → release
  pending ids → re-arm the flush context (merge by I2, persist, pop batch)
  → re-raise. Cancellation is handled explicitly (it is not an `Exception`
  subclass).
- **F3 (terminal drop):** a deterministic gate that drops the assembled
  bundle after a flush consumed the buffer (`delivered_to_agent=False`)
  re-arms the context instead of losing the batch.
- **F4 (single place):** there is exactly one funnel. No gate may release
  or confirm ledger entries independently of it, except the immediate
  confirms of L4.

## 6. Mode gates

- **G1 (silent/participant buffering):** pre-note snapshot → note →
  journal (if flush) → persist. Persist failure: rollback to snapshot +
  raise (silent: no raw-text dispatch, the read-only contract holds;
  participant: rollback + raise keeps the row for retry). The state never
  acks a message whose durable copy failed.
- **G2 (already-buffered replay):** a re-poll whose qualified mid already
  rides a persisted buffer entry is a duplicate: confirm + unlink, never a
  second copy.
- **G3 (protokoll):** same as G1/G2 with `prot.messages` as the durable
  target; a failed persist rolls the in-RAM append back before raising.
- **G4 (flush-on-entry re-arm):** the re-arm/journal content is the
  PRE-note buffer only. The current row re-delivers its own text on retry
  (no double counting).

## 7. Crash matrix

For every durable operation pair (Op A finished, Op B not started), the
restart behavior. "delivered" = the agent turn actually happened.

| Crash between | S (unified state) | D (ledgers) | J (journal) | Restart result |
|---|---|---|---|---|
| note (RAM) → journal write | old buffer on disk | untouched | empty | disk truth loads: buffer intact, retry re-adds the row. **No loss.** |
| journal write → state persist | old buffer on disk | untouched | batch present | replay merges by I2 onto the intact buffer → no-op merge, journal cleared after persist. **No loss, no dup.** |
| state persist → dispatch | buffer emptied | untouched | batch present | replay restores the batch → the entries re-deliver. **No loss** (the turn never happened). |
| dispatch (success) → funnel confirm | buffer emptied | pending | batch present | replay restores the batch → **duplicate turn possible** (at-least-once, documented). Core dedupe keys bound the mirror side. |
| funnel confirm → row unlink | buffer emptied | confirmed | journal cleared | re-poll: confirmed ledgers drop the row. **No dup.** |
| re-arm restore → re-arm persist | emptied (post-flush) | pending | batch present | replay restores the batch. **No loss.** |
| re-arm persist → journal pop | re-armed (entries on disk) | pending | batch present | replay merges by I2 onto identical entries → no-op, journal cleared. **No loss, no dup.** |

Loss is impossible in every cell: every path either has the content on
disk (S or J) or already delivered+confirmed (D). The only residual
duplicate risk is the documented at-least-once window (row 4), bounded by
the funnel's immediate confirmation.

## 8. a2a digest engine (wrapper side)

- **E1 (record before publish):** the emissions record is durable before
  the bundle file exists; a crash leaves a recoverable trace.
- **E2 (retire after persist):** ledger records retire only after the
  reconciled state persisted successfully. A failed persist keeps the
  records (and blocks the peer: fresh requests dispatch standalone).
- **E3 (schema-strict, nested):** records validate `peer` (non-empty
  string), `bundle_id` (non-empty string), `ts` (number) and every entry
  (`text` non-empty string, `sender` string, `ts` number). Any violation
  fails closed: bytes preserved, publish blocked, manual repair.
- **E4 (recovery identity):** recovery uses the entry id or the
  deterministic `(peer, text)` hash (I3), consistently across the take
  filter, the progress marking and the re-write.
- **E5 (progress is durable):** the tombstone carries the recovered
  progress; the bounded disposition ring never gates completion.

## 9. Acceptance for the rewrite

1. Every invariant above holds and has at least one test that fails when
   the invariant is broken.
2. The crash matrix has one test per row (fault injection at the
   documented boundary).
3. The suite stays green throughout; new tests extend it.
4. No task references, no personal names in code or docs.
