---
name: bridge-adapter
description: "Use when operating the v2.5.0 bridge-adapter plugin or authoring your own JSON-bridge wrapper."
version: 1.0.0
author: Felix
license: MIT
platforms: [linux]
metadata:
  hermes:
    tags: [hermes, bridge-adapter, messaging, wrappers, sdk]
---

# Bridge-Adapter (v2.5.0) — Bedienung + Wrapper-Autoring

Das Plugin macht aus jedem Messaging-Endpunkt einen Hermes-Kanal über einen generischen JSON-Datei-Kontrakt: Wrapper schreiben `inbox/<bridge>/*.json` und konsumieren `outbox/<bridge>/*.json` unter einem geteilten Bridge-Dir, Selbst-Registrierung via `registry/<name>.yaml` (Anwesenheit = registriert, `rm` = abgemeldet, kein Restart). v2.5.0 = T-183-Serie (generischer Adaptive-Buffer im Core, a2a-Digest in den Wrapper gewandert, Manifest `inbound_rules`) + T-184 (Manifest `agent_instructions`).

**Quelle der Wahrheit (Repo, immer gültig):** `/home/felix/projects/hermes-bridge-adapter` — `README.md` (Bedienung/Manual), `WRAPPER_GUIDE.md` (Wrapper-Autoring), `UNIFIED_THREADS.md` (Threads), `CHANGELOG.md`. Kondensat in diesem Skill: `skills/bridge-adapter/references/ops-manual.md` (Bedienung/Deploy/Tuning/Diagnose) + `skills/bridge-adapter/references/wrapper-authoring.md` (SDK, Hooks, Minimal-Wrapper, Digest-Engine, Testing).

Kanal-Forensik/Einsatz (Retire-Prozedur, Diagnose-Ketten, Peer-Onboarding): separater Skill `bridge-adapter-ops`.

## Schnellorientierung — wer will was?

- **Plugin bedienen / konfigurieren / deployen** → `skills/bridge-adapter/references/ops-manual.md` (Manifest-Schema, Authz, Buffer-Tuning, Receipts, Deploy-Sync, Restart-Gates).
- **Eigenen Wrapper bauen** → `skills/bridge-adapter/references/wrapper-authoring.md` (SDK `BridgeRunner`, 4 Hooks, Minimal-Wrapper, Registry, optionaler `A2aDigest`, Testing-Checkliste); für Volltext/Neuerungen immer zuerst `WRAPPER_GUIDE.md` im Repo lesen.
- **Debug 'Nachricht kam nicht an'** → erst `delivery_receipts/<bridge>.jsonl` (drop_reason!), dann Skill `bridge-adapter-ops`.
- **Version/Stand prüfen** → deployed `~/.hermes/plugins/bridge-adapter/plugin.yaml` (`version: 2.5.0`), Suite im Repo: `PYTHONPATH=$HOME/.hermes/hermes-agent .venv/bin/python -m pytest tests/ -q`.

## Eisenregeln

1. **Release-Artefakt zählt, nicht der Branch:** maßgeblich ist der Katalog-Pin-SHA bzw. das DEPLOYED checkout (`~/.hermes/plugins/bridge-adapter/`, Version via `plugin.yaml`). Branches = Rollen: `dev` ist der laufende Arbeitszweig (Stand des Skills: v2.5.0 = Merge `bd3b97e`), der per Ronny-Beschluss irgendwann nach `main` überführt wird + dann folgt der Catalog-Bump — zieh Stände über `git log <branch>/<sha>`, nie über Branch-Namen-Annahme. Kein Catalog-Bump ohne Ronny-Anordnung; Deploy-Ziel EIN Ort (keine Profil-Klone).
2. **Restart-Gates:** Gateway-Restart = Ronny-Anruf. Wrapper-Restarts (`systemctl --user restart <unit>`) sind in-session-safe. Registry-Manifest-Änderungen sind restart-frei; der Agent-Instructions-Rider T-184 braucht einen Gateway-Restart, solange der deployed Core älter ist als der T-184-Commit (`dfc9600`).
3. **Trust-Grenze:** Wrapper claimt Sender + darf nur DROP/shaping (`inbound_rules`, drop-only) — Authorization (`BRIDGE_ALLOWED_USERS`, exact match `<bridge>~<sender>`) bleibt operator-owned im Core. Auth vor Buffer auf jedem Pfad.
