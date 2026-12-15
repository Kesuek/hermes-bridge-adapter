# Write your own bridge wrapper (condensed)

Full text with extended examples: `~/projects/hermes-bridge-adapter/WRAPPER_GUIDE.md` (repo truth; on mismatch the repo wins).

## Architecture in three sentences

A wrapper is a standalone script/service that polls a platform (iMessage, Talk, Mail, Matrix, …) and talks JSON rows with the adapter over the bridge dir: **inbound** → it writes `inbox/<bridge>/<id>.json` (self-registration via `registry/<name>.yaml`); **outbound** → it consumes `outbox/<bridge>/*.json` and delivers via the platform API. The SDK (`wrappers/hermes_bridge_sdk/`) takes care of the file contract, heartbeat, last-seen dedup, atomic writes and the outbox drain — the wrapper implements only platform logic.

## The four hooks (SDK `BridgeRunner`)

| Hook | Signature | Purpose |
|---|---|---|
| `send` | `(target, text, attachments, …kw) -> bool` | deliver an outbox message; return value = delivery verdict (below) |
| `build_inbox_msg` | platform event → inbox dict | map fields onto the adapter schema |
| `is_own` | event → bool | recognize self-echoes/system messages (do not mirror) |
| inbound loop | `Thread` via `extra_threads` | polls the platform; `write_inbox_private()` per message |

**Send-return contract (SDK drain):** explicit `False` (or a raise) = delivery failed → the row stays for the next sweep (at-least-once; max-age cleanup bounds the retry window); `True`/truthy = delivered → the row is deleted; `None` is the legacy fire-and-forget contract of older wrappers and counts as delivered. On transport failures ALWAYS return explicit `False` instead of only logging — the drain deletes the row at normal function end, and log-only silently loses the message.

Optional: **input shaping before the inbox write** — for agent-to-agent or burst transports, run a coalescing engine that can buffer and flush instead of writing every message straight to the inbox ("Optional coalescing" below); echo suppression alternatively manifest-side via `inbound_rules` (drop-only). **Engine duty cycle:** a coalescing engine MUST run its idle-flush sweep (`flush_due()`) and its pending-bundle recovery — for every entry `take_legacy_pending()` returns call `write_legacy_bundle(entry)` (stable recovered ids; without it the tombstone survives and entries never reach the inbox) — plus `flush_due()` to reconcile the emission ledger, all on a periodic tick of your own loop — the engine never auto-ticks, and a wrapper without a traffic-driven flush leaves buffered requests standing until the window's engine state resolves on the next restart-robust pass.

## Minimal wrapper (pattern)

```python
#!/usr/bin/env python3
import sys, threading, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from hermes_bridge_sdk.bridge_runner import BridgeRunner
from hermes_bridge_sdk.files import write_inbox_private

BRIDGE = "mybridge"

def send(target, text, attachments=None):
    ...  # platform API; return the delivery verdict (True / False / None)

def build_inbox_msg(raw_event) -> dict:
    return {"id": raw_event["id"], "sender": raw_event["from"],
            "text": raw_event["text"],
            "chat": {"id": raw_event["chat"], "type": "direct"}}

def is_own(raw_event) -> bool: return False

def poll_loop():
    """Your platform fetch — the runner starts each extra_threads entry
    by CALLING it, so pass a FACTORY returning the thread."""
    while True:
        for raw in fetch_platform_events():        # platform-specific fetch
            if is_own(raw):
                continue
            write_inbox_private(BRIDGE, build_inbox_msg(raw))
        time.sleep(3)

d = BridgeRunner(
    bridge=BRIDGE, service="mybridge-service", host="my-host",
    target_format=["chat_id"],    # email | phone | chat_id — routing gate
    capabilities=["text"], send=send,
    extra_threads=[lambda: threading.Thread(target=poll_loop, daemon=True)],
)
d.main()   # manifest, heartbeat, outbox drain, clean shutdown
```

The runner writes the manifest at start, keeps `status/<bridge>/status.json` as a heartbeat, drains the outbox (at-least-once: the file stays on send failure) and unregisters cleanly on shutdown. (Check exact runner signatures against the repo guide — the examples here show the CONTRACT pattern; the full signatures live in `wrappers/hermes_bridge_sdk/bridge_runner.py`.)

## Registry (self-registration)

`registry/<name>.yaml` — presence = registered, `rm` = unregistered; directories are created automatically. The schema and the optional blocks `inbound_rules` (drop-only: `echo_marker`/`drop_empty_from`/`drop_own_sender` with receipt reasons `echo_marker_empty`/`echo_ack_dropped`/`echo_own_sender`) and `agent_instructions` (3 lines / 500 chars, unified-exempt) are condensed in the ops manual (`references/ops-manual.md`) and documented in full in the README.

## Inbox JSON (wrapper → adapter)

`{bridge?, id, sender, sender_name?, text, timestamp?, chat:{id,type,name?}, attachments?, reply_to?, metadata?}` — flat strings; `metadata` is passed through (dedupe-key hop propagation). Bundle rows are ordinary rows (deterministic `id`); the core cannot and need not distinguish them from singles.

## Outbox JSON (adapter → wrapper)

`{id, target, text, attachments:[{type,path,caption}], typing, reply_to?, thread_id?, metadata}` — `target` may carry a `<bridge>~` prefix (`strip_bridge_prefix`). The SDK standard drain passes through ONLY `(target, text, attachments)` — wrappers that need `reply_to`/`metadata` extract them from the row inside their own `send()`; the SDK loop is kwargs-compatible and extensible.

## Optional coalescing (worked example)

The SDK ships `hermes_bridge_sdk.a2a_digest.A2aDigest` — a self-contained engine that shows how to shape input BEFORE the inbox write (buffer a burst, flush it as one bundle):

```python
from hermes_bridge_sdk.a2a_digest import A2aDigest

digest = A2aDigest(BRIDGE_DIR, bridge=BRIDGE)
act = digest.note(peer=chat_id, sender=sender, text=text, msg_id=request_id)
if act == "buffer":  return          # window open — NO inbox write, ack/return
if act == "flush":   return          # engine wrote ONE bundle row (a2a_digest_<sha256>) — ack
write_inbox_private(BRIDGE, build_inbox_msg(raw))   # act == "dispatch"
```

Defaults: 20 s serie gap / 25 s window / burst cap 8 / 10 s cooldown (singles are never gated); `note()` is idempotent per msg_id (256-slot ring); state at `<bridge_dir>/state/a2a_digest_states.json`; a legacy core state file is adopted once. Opt-in — existing wrappers without shaping are untouched. Full knobs and contract: `wrappers/hermes_bridge_sdk/a2a_digest.py` + the CHANGELOG entry.

## Deployment checklist (onboarding a wrapper)

1. Wrapper script + the whole `hermes_bridge_sdk/` directory into the bridge dir (`~/.hermes/bridge/`); keep engine files byte-identical to the repo.
2. Unit: `~/.config/systemd/user/<name>.service` (pattern: existing units; `Restart=always`, `BRIDGE_DIR` + bridge-specific envs), then `systemctl --user daemon-reload && systemctl --user enable --now <name>`.
3. The runner writes the manifest at start itself — the registry poll makes the bridge live (~5 s, no restart).
4. Allowlist: qualified `<bridge>~<sender>` entries (`.env` AND config.yaml extra) — otherwise unauthorized.
5. Verification: `status/<name>/status.json` connected; test message → `delivery_receipts/<name>.jsonl` delivered row; outbound → proof of the wrapper's platform-side delivery (a sent-log row, where the wrapper writes one).

## Testing

- Unit tests in the repo: `PYTHONPATH=$HOME/.hermes/hermes-agent .venv/bin/python -m pytest tests/ -q` (measure the count fresh, never quote old logs).
- Wrapper tests with a mock subprocess instead of the real platform CLI (browse the `tests/` tree for patterns; run the wrapper with `env -u PYTHONPATH python3` from its directory).
- Live smoke: the test wrapper `wrappers/test-wrapper.py` — writes its own inbox rows against the live adapter.
- Guide/doc examples ALWAYS verified against the deployed artifact, never written from memory (API signature pitfall: `bridge_dir=` vs `state_dir=`).

## Trust boundary (the most important design law)

The wrapper CLAIMS the sender identity and may only narrow its stream (drop/shaping/buffer — `inbound_rules`, allowlist, coalescing). Grant rights (`BRIDGE_ALLOWED_USERS`, exact match `<bridge>~<sender>`) stay operator-owned in the core; auth before buffer on every path. An authorization hook slot does NOT exist and will not be built.
