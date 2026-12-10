# Bridge-Adapter — Ops-Manual (Kondensat, v2.5.0)

Volltext: `~/projects/hermes-bridge-adapter/README.md`. Facts hier = Stand 2026-12-09, verifiziert gegen Code/Suite (337 Tests).

## Layout

| Ort | Was |
|---|---|
| `~/.hermes/plugins/bridge-adapter/` | Deploy-Ziel des Plugins (adapter.py, wrappers/, docs, plugin.yaml) — EIN Ort, keine Profil-Klone |
| `~/.hermes/bridge/` | Runtime: `registry/<name>.yaml`, `inbox/`, `outbox/<bridge>/`, `status/<bridge>/status.json`, `delivery_receipts/<bridge>.jsonl`, `unified_threads.json`, `reply_map.json`, Wrapper-Scripts (imsg/talk/mail/test), `hermes_bridge_sdk/` |
| `~/.config/systemd/user/<name>-bridge-wrapper.service` | je Wrapper eine Unit; a2a läuft als `a2a-wrapper.service` |
| `~/.hermes/a2a/hermes_bridge_sdk/` | SDK-Kopie des a2a-Wrappers (Engine) |

## Registry-Manifest (vollständiges Schema)

```yaml
name: a2a
service: a2a-service            # service-identität (drop_empty_from-Bezug)
host: novaforge                 # Netz-Endpoint (frei von Pfad-Separatoren)
target_format: [chat_id]        # email|phone|chat_id — Routing-Gate
capabilities: [text]            # deklariert, was die Bridge kann
inbound_rules:                  # optional, DROP-ONLY
  echo_marker: "[a2a-service echo]"   # leer → drop (echo_marker_empty); mit Payload → Strip
  drop_empty_from: a2a-service        # pure-Ack-Turns (leer, keine Attachments) → drop (echo_ack_dropped)
  drop_own_sender: ["novaforge"]      # raw sender in Liste → drop (echo_own_sender)
agent_instructions:             # optional, T-184: Kontext-Zeilen für den Agenten (nur normaler Per-Bridge-Pfad, Unified ausgenommen)
  - "Gesprächsprotokoll: knapp und sachlich, kein Smalltalk."
```

- Regeln können nur verkleinern (drop-only, Receipt `echo_*`-Reasons) — es gibt keine Authorization-Regel und wird keine geben.
- `agent_instructions`: String oder Liste; capped **3 Zeilen / 500 Zeichen** (Overflow = warn-once + Truncate). Footer-Form: `[Instructions (bridge <name>): Zeile1 · Zeile2]` unter der Routing-Fußzeile; Unified-Nachrichten behalten ihre Fußzeile ohne Instructions.
- Unbekannte Keys in `inbound_rules` → Warn + Ignorieren.

## Authz

- `BRIDGE_ALLOWED_USERS` mit **qualifizierten** Einträgen `<bridge>~<sender>` (blanke Altlasten matchen unter exact-match nicht mehr). Drei-Quellen-Kaskade: Profile-`.env` (primär, Multiplex) → `platforms.bridge-adapter.extra.allowed_users` (config.yaml — schlägt die Env am Adapter-Level!) → default. Beide Stellen synchron halten.
- **Auth vor Buffer auf jedem Pfad** — unauthorized wird nie gebuffert, fällt zum Gateway-Gate durch.

## Adaptive Buffer (Core, alle Unified-Modes)

| Knob | Env | Default | Bedeutung |
|---|---|---|---|
| `buffer_window_30` / `buffer_threshold_30` | `BRIDGE_BUFFER_*_30` | 30 s / 3 | Fenster+Schwelle öffnen Digest-Fenster |
| `buffer_window_60` / `buffer_threshold_60` | `BRIDGE_BUFFER_*_60` | 60 s / 5 | zweites Fenster+Schwelle (sliding) |
| `buffer_digest_window` | `BRIDGE_BUFFER_DIGEST_WINDOW` | 60 s | Flush-Fenster (sliding) |
| `buffer_burst_cap` | `BRIDGE_BUFFER_BURST_CAP` | 0 (off) | sofortiger Flush bei N |
| `buffer_cooldown` | `BRIDGE_BUFFER_COOLDOWN` | 10 s | Post-Flush-Cooldown |

Precedenz je Bridge: `bridge_<name>_*` (config extra) → Env → Default. Eine Maschine bedient unified-adaptive + silent; a2a-Digest ist Wrapper-Sache (eigenes SDK-Engine-Kapitel).

## a2a-Digest (seit v2.5.0 im Wrapper)

- SDK-Engine `hermes_bridge_sdk/a2a_digest.py` → `A2aDigest(bridge_dir, bridge="a2a")`, State `<bridge_dir>/state/a2a_digest_states.json` (adoptiert Legacy-Core-State + Recovery einmalig).
- Bundle = EINE normale Inbox-Row, deterministische ID `a2a_digest_<sha256>`, msg_id-Idempotenz (256er-Ring).
- Tuning-Envs (Wrapper-Seite!): `A2A_SERIE_GAP` (20 s), `A2A_DIGEST_WINDOW` (25 s), `A2A_BURST_CAP` (8), `A2A_COOLDOWN` (10 s), `A2A_DIGEST_ALLOWLIST` (csv — unlisted Peers werden nie koalesziert, „unauthorized is never buffered“).
- Core-Envs `A2A_DIGEST_BRIDGES`/`BRIDGE_A2A_*` sind ENTFALLEN.

## Deploy / Sync (nach jedem Release oder Repo-Wechsel)

1. Repo-Pin feststellen — Branch-agnostisch: der maßgebliche Stand ist der RELEASE-Artefakt-Zweig (v2.5.0: `dev`; ab Katalog-Bump: der gepinnte `main`-SHA); `git log <release-branch> -1` + Suite grün?
2. Sync 10+: `adapter.py`, `plugin.yaml`, `README.md`, `CHANGELOG.md`, `UNIFIED_THREADS.md`, `WRAPPER_GUIDE.md` + `skills/bridge-adapter/**` → `~/.hermes/plugins/bridge-adapter/`; `talk-wrapper.py` + `hermes_bridge_sdk/*` → `~/.hermes/bridge/…`; a2a-SDK → `~/.hermes/a2a/hermes_bridge_sdk/`. Verifikation per `git show <ref>:<f> | md5sum | cut -c1-8` gegen deployed (md5-Output immer hash-only vergleichen — Filename-Vergleich ist die Standard-Falle).
3. Aktivierung: Core-Code → Gateway-Restart (Ronny-Anruf); Wrapper-Code → `systemctl --user restart <unit>` (safe); Registry-Änderungen → restart-frei.
4. Live-Beweis-Set: `delivery_receipts/<bridge>.jsonl` (delivered/drop_reason), sent.log-Rows, Journal `Task callback queued … rc=0` (a2a).

## Diagnose-Ladder

1. `delivery_receipts/<bridge>.jsonl` — `delivered_to_agent: false + drop_reason` (Reasons inkl. `duplicate_id`, `dedupe_key_seen`, `echo_*`, `silent_buffered`, `mode_off`, `mode_reactive_no_mention`).
2. `status/<bridge>/status.json` — `connected: false + error` = Bridge/Upstream kaputt, nicht der Gateway.
3. Wrapper-Journal: `journalctl --user -u <name>-bridge-wrapper.service`.
4. Mention-Gate prüfen (reactive-Threads droppt ohne Trigger-Muster BEFORE Turn — kein Log!).
5. Tiefer: Skill `bridge-adapter-ops` (Retire-, Peer-Onboarding-, stummer-Peer-Prozeduren).

## Tests (Repo)

```bash
cd ~/projects/hermes-bridge-adapter && PYTHONPATH=$HOME/.hermes/hermes-agent .venv/bin/python -m pytest tests/ -q
# Stand 2026-12-09: 337 passed (test_agent_instructions = T-184)
```

Ohne `PYTHONPATH` → `ModuleNotFoundError: hermes_yaml`. Repo-venv via `uv venv .venv && uv pip install pytest pytest-asyncio pyyaml ruamel.yaml`.
