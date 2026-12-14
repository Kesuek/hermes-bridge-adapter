---
name: bridge-adapter
description: "Use when operating the v2.5.0 bridge-adapter plugin or authoring your own JSON-bridge wrapper."
version: 1.1.0
author: Kesuek
license: MIT
platforms: [linux]
metadata:
  hermes:
    tags: [hermes, bridge-adapter, messaging, wrappers, sdk]
---

# Bridge-Adapter (v2.5.0) — Operation + Wrapper Authoring

The plugin turns any messaging endpoint into a Hermes channel over a generic JSON-file contract: wrappers write `inbox/<bridge>/*.json` and consume `outbox/<bridge>/*.json` under a shared bridge dir; bridges self-register via `registry/<name>.yaml` (presence = registered, `rm` = unregistered, no restart). v2.5.0 = the release series: one generic adaptive-buffer machine in the core, the manifest-declared `inbound_rules` echo hook, an optional wrapper-side coalescing engine shipped in the SDK (worked example in the wrapper-authoring reference), and the `agent_instructions` rider.

**Source of truth (repo, always current):** `~/projects/hermes-bridge-adapter` — `README.md` (operation manual), `WRAPPER_GUIDE.md` (wrapper authoring), `UNIFIED_THREADS.md` (unified threads), `CHANGELOG.md`. Condensed here: `skills/bridge-adapter/references/ops-manual.md` (operation/deploy/tuning/diagnostics) + `skills/bridge-adapter/references/wrapper-authoring.md` (SDK, hooks, minimal wrapper, engine example, testing).

## Quick orientation — who wants what?

- **Operate / configure / deploy the plugin** → `skills/bridge-adapter/references/ops-manual.md` (manifest schema, authz, buffer tuning, receipts, deploy sync, restart gates).
- **Build your own wrapper** → `skills/bridge-adapter/references/wrapper-authoring.md` (SDK `BridgeRunner`, hooks, minimal wrapper, registry, optional coalescing, testing checklist); for full text and novelties, read `WRAPPER_GUIDE.md` in the repo first.
- **Debug "message did not arrive"** → first `delivery_receipts/<bridge>.jsonl` (check `drop_reason`), then the bridge-dir forensics (status files, wrapper journal) per the diagnose ladder in the ops manual.
- **Check version/state** → deployed `~/.hermes/plugins/bridge-adapter/plugin.yaml` (`version: 2.5.0`); repo suite: `PYTHONPATH=$HOME/.hermes/hermes-agent .venv/bin/python -m pytest tests/ -q`.

## Iron rules

1. **Branch model (final):** `main` = catalog pin base, `dev` = development; the `dev`→`main` migration plus a new catalog PR happen on the owner's decision — never read "dev is the pin base". Derive state via `git log <branch>/<sha>`, never via branch-name assumption; the deploy target is ONE place (no profile clones).
2. **Restart gates:** Gateway restart = owner call. When granted, run it DETACHED from the running gateway: `systemd-run --user --unit=<name>.timer --on-active=45s bash <restart-script>` — the transient unit lives outside the gateway process and proves the new state in a log file afterwards; the in-gateway guard blocks every restart/kill string, including ones inside referenced scripts/CLI help — construct unit names indirectly inside the script, transparently documented, never covertly. Wrapper restarts (`systemctl --user restart <unit>`, always with `--user` — without the flag `is-active` checks the system level and wrongly reports "inactive") are safe in-session. Registry manifest changes need no restart.
3. **Trust boundary:** the wrapper claims the sender identity and may only narrow its stream (drop/shaping — `inbound_rules`, drop-only); authorization (`BRIDGE_ALLOWED_USERS`, exact match `<bridge>~<sender>`) stays operator-owned in the core. Auth before buffer on every path.
4. **Package-shipped docs carry no task IDs (standing decision):** every doc that ships with the package (CHANGELOG, README, guides, bundled skill) contains no internal task IDs — wording stays functional ("release series", "fix commit"). Never build T-references; re-check after every doc sweep with `grep -rIn "T-[0-9]" <file>`.
5. **Release docs are branch-neutral:** texts reference the artifact (catalog pin SHA / deployed checkout + `plugin.yaml` version), not branch names — branch roles change at release time; mention the working-branch state only as dated context.
6. **Refactor/migration series = separate commits with a suite gate:** green after every move, never mixed with functional fixes in one commit — the catalog review reads commit deltas. Repo-touching agent work runs in a git worktree (own branch), NEVER with checkout/reset in the shared running checkout.
7. **Deploy sweep = the directory, since the package split:** `adapter.py` is the package `adapter/` (7 modules + facade) — copy the directory and DELETE the old `adapter.py` at the deploy target (the module file shadows the same-named package). Mirror the ENTIRE SDK directory via `git ls-tree` — never a file list from memory: the `__init__` imports submodules, and a partially mirrored SDK copy crashes every unit sharing it at the next restart (ModuleNotFoundError mid unit start). Import compatibility lives in the facade re-export — test files stay unchanged; run the suite in the worktree AND in the merged state before merging.
