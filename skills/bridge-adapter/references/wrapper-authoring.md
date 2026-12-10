# Eigenen Bridge-Wrapper schreiben (Kondensat)

Volltext mit erweiterten Beispielen: `~/projects/hermes-bridge-adapter/WRAPPER_GUIDE.md` (Repo-Wahrheit; bei Abweichung gewinnt das Repo).

## Architektur in drei Sätzen

Ein Wrapper ist ein eigenes Skript/Service, das eine Plattform (iMessage, Talk, Mail, Matrix, …) pollt und als JSON-Zeilen über das Bridge-Dir mit dem Adapter redet: **inbound** → `inbox/<bridge>/<id>.json` (Selbst-Registrierung per `registry/<name>.yaml`), **outbound** → konsumiert `outbox/<bridge>/*.json` und delivered über die Plattform-API. Die SDK (`wrappers/hermes_bridge_sdk/`) nimmt Datei-Contract, Heartbeat, Last-Seen-Dedup, Atomic-Write und Outbox-Drain ab — der Wrapper implementiert nur Plattform-Logik.

## Die vier Hooks (SDK `BridgeRunner`)

| Hook | Signatur | Zweck |
|---|---|---|
| `send` | `(target, text, attachments, …kw) -> None` | Outbox-Nachricht über die Plattform-API zustellen |
| `build_inbox_msg` | platform-Ereignis → inbox-dict | Felder aufs Adapter-Schema mappen |
| `is_own` | event → bool | Self-Echo/System-Nachrichten erkennen (nicht spiegeln) |
| inbound loop | `Thread` via `extra_threads` | Platform pollt; `write_inbox_private()` je Nachricht |

Optional (T-183): **Input-Shaping vor dem Inbox-Write** — für Agent-zu-Agent/Burst-Transporte den `A2aDigest` (s. u.); Echo-Unterdrückung alternativ manifest-seitig via `inbound_rules` (drop-only).

## Minimal-Wrapper (Muster)

```python
#!/usr/bin/env python3
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from hermes_bridge_sdk.bridge_runner import BridgeRunner

BRIDGE = "mybridge"

def send(target, text, attachments, **_):
    ...  # Plattform-API

def build_inbox_msg(raw_event) -> dict:
    return {"id": raw_event["id"], "sender": raw_event["from"],
            "text": raw_event["text"],
            "chat": {"id": raw_event["chat"], "type": "direct"}}

def is_own(raw_event) -> bool: return False

BridgeRunner(bridge=BRIDGE, send=send, build_inbox_msg=build_inbox_msg,
             is_own=is_own).run()   # registriert Manifest, Heartbeat, Drain
```

Der Runner schreibt beim Start das Manifest, hält `status/<bridge>/status.json` als Herzschlag, driftet die Outbox ab (at-least-once: Datei bleibt bei Send-Fehler) und unregistriert sich sauber beim Shutdown. (Exakte Runner-Signaturen im Repo-Guide nachschlagen, nicht raten — die Beispiele hier sind das CONTRACT-Muster, die Vollsignatur liegt in `wrappers/hermes_bridge_sdk/bridge_runner.py`.)

## Registry (Selbst-Registrierung)

`registry/<name>.yaml` — Anwesenheit = registriert, `rm` = abgemeldet; Dirs werden automatisch erzeugt. Schema und die optionalen Blöcke `inbound_rules` (drop-only: `echo_marker`/`drop_empty_from`/`drop_own_sender` mit Receipt-Reasons `echo_marker_empty`/`echo_ack_dropped`/`echo_own_sender`) und `agent_instructions` (3 Zeilen/500 Zeichen, unified-exempt) stehen kondensiert im Ops-Manual (`references/ops-manual.md`) und voll im README.

## Inbox-JSON (Wrapper → Adapter)

`{bridge?, id, sender, sender_name?, text, timestamp?, chat:{id,type,name?}, attachments?, reply_to?, metadata?}` — flat Strings; `metadata` wird durchgereicht (dedupe_key-Hop-Propagation). Bundle-Zeilen sind gewöhnliche Rows (deterministische `id`), der Core kann sie nicht und muss nicht von Singles unterscheiden.

## Outbox-JSON (Adapter → Wrapper)

`{id, target, text, attachments:[{type,path,caption}], typing, reply_to?, thread_id?, metadata}` — `target` kann `<bridge>~`-Prefix tragen (`strip_bridge_prefix`). SDK-Standard-Drain reicht NUR `(target, text, attachments)` durch — wer `reply_to`/`metadata` braucht, löst sie im eigenen `send()` aus der Row selbst (felix-Wrapper macht das; SDK-Loop ist kwargs-kompatibel erweiterbar).

## Wrapper-seitiges Coalescing (A2aDigest, optional)

```python
from hermes_bridge_sdk.a2a_digest import A2aDigest

digest = A2aDigest(BRIDGE_DIR, bridge=BRIDGE)
act = digest.note(peer=chat_id, sender=sender, text=text, msg_id=request_id)
if act == "buffer":  return          # Fenster offen — KEIN Inbox-Write, ack/return
if act == "flush":   return          # Engine schrieb EINE Bundle-Row (a2a_digest_<sha256>) — ack
write_inbox_private(BRIDGE, build_inbox_msg(raw))   # act == "dispatch"
```

Defaults 20 s Serie/25 s Fenster/Cap 8/Cooldown 10 s (nie Singles); `note()` ist idempotent per msg_id (256er-Ring); State `<bridge_dir>/state/a2a_digest_states.json`; Legacy-Core-State wird adoptiert + Recovery einmalig. Opt-in — bestehende Wrapper ohne Shaping bleiben unangetastet. Live-Beispiel: `~/.hermes/a2a/a2a-wrapper.py` (Zeile ~131, `A2aDigest(BRIDGE_ROOT, bridge=BRIDGE)`).

## Deployment-Checkliste (Wrapper onboarden)

1. Wrapper-Script + `hermes_bridge_sdk/` ins Bridge-Dir (`~/.hermes/bridge/`); Engine-Dateien byte-identisch zum Repo halten.
2. Unit: `~/.config/systemd/user/<name>-bridge-wrapper.service` (Muster: bestehende Units; `Restart=always`, BRIDGE_DIR + bridge-spezifische Envs), `systemctl --user daemon-reload && systemctl --user enable --now <name>`.
3. Manifest schreibt der Runner beim Start selbst — Registry-Poll macht die Brücke live (~5 s, ohne Restart).
4. Allowlist: qualifizierte `<bridge>~<sender>`-Einträge (`.env` UND config.yaml extra) — sonst Unauthorized.
5. Verifikation: `status/<name>/status.json` connected, Test-Nachricht → `delivery_receipts/<name>.jsonl` delivered-Row, Outbound → Wrapper-Send-Beweis (sent.log-Row nur, wenn der Wrapper sie schreibt).

## Testing

- Unit-Tests im Repo: `PYTHONPATH=$HOME/.hermes/hermes-agent .venv/bin/python -m pytest tests/ -q` (337 grün, Stand 2026-12-09).
- Wrapper-Tests mit Mock-Subprozess statt node-cli (Muster: `tests/test_a2a_threading.py`, `env -u PYTHONPATH python3` im Wrapper-Dir).
- Live-Smoke: Test-Wrapper `wrappers/test-wrapper.py` (T-054) — schreibt eigene Inbox-Rows, Receipts unter `delivery_receipts/t054check.jsonl`.
- Guide-/Doc-Beispiele IMMER gegen das deployed Artefakt prüfen, nicht aus der Erinnerung schreiben (API-Signatur-Falle: `bridge_dir=` vs. `state_dir=`).

## Trust-Grenze (wichtigstes Designgesetz)

Der Wrapper CLAIMT die Sender-Identität und darf seinen Stream nur verkleinern (drop/shaping/buffer — `inbound_rules`, `allowlist`, Digest). Grant-Rechte (`BRIDGE_ALLOWED_USERS`, exact match `<bridge>~<sender>`) bleiben operator-owned am Core; Auth vor Buffer auf jedem Pfad. Ein Hook-Slot für Authorization existiert NICHT und wird nicht gebaut.
