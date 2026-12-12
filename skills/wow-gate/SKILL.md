---
name: wow-gate
description: Delegate, steer, tail, and cancel long-running coding harness jobs through the local wow-gate CLI.
---

# wow-gate
Use `wow-gate` for coding harness jobs that may outlast a quick command, need isolated worktrees, or must survive terminal/turn disconnects. Always pass `--json` for structured output.

The binary links no `net/http` and opens no inbound TCP port. Invoke it through a trusted local command runner; no SSH is used. Harness permissions still apply, and wow-gate is not a sandbox or approval boundary. Commands communicate with the local daemon over a Unix socket.

## Harnesses & Delegation Modes (`standard` vs `strict`)
Supported harnesses: `pi`, `omp`, `codex`, `claude`, `mock`. Lanes in `~/.config/wow-gate/config.yaml` support `extra_args` (for stripped static prefixes and tool allowlists) and opt-in `delegation_mode` (`standard` | `strict`), surfaced via `wow-gate doctor --json` (`lane_modes`).

For `strict` lanes (e.g., fast/local or smaller models), send bounded tasks with:
1. **Hard Read Fence:** exact 1–3 files/line ranges; no wandering across unrelated packages.
2. **Concrete Interfaces & Non-Goals:** exact types/signatures, edge cases, and untouched files.
3. **Deterministic Test Oracle + Retry Cap:** one exact verification command; stop after 3 failed attempts.
4. **1-Turn `submit && wait`:** `id=$(wow-gate submit --json ... | jq -r .job_id) && wow-gate wait --json --timeout 5m "$id"`.

## Golden Rules

1. Run `wow-gate --help` or `wow-gate <cmd> --help` to discover exact flags.
2. Always use `--json` and a deterministic `--client-id` on submit to avoid duplicate jobs on retries.
3. Set `--coordinator <bot-session-id>` so status, result, list, and wake metadata identify the originating session.
4. Use `--worktree auto` for concurrent edits in one repository; inspect before cleaning with `wow-gate clean <job_id>`.
5. Do not tight-loop poll. Use `wow-gate wait --json <job_id...>` (blocking over the local Unix socket) or wake callbacks instead of repeated `status` loops.
6. Page logs with `wow-gate logs <job_id> --after <next_event_id> --limit 50 --json`; steer a job instead of killing it when possible.

## Quick Reference

```bash
wow-gate submit --json --client-id <id> --coordinator <bot-session-id> --lane <lane> --cwd <dir> --worktree auto --prompt "<task>"
wow-gate status --json <job_id>
wow-gate wait --json <job_id> [<job_id>...] [--any] [--timeout 5m]
wow-gate logs --json <job_id> --after 0 --limit 50
wow-gate steer --json <job_id> --mode steer "<redirect>"
wow-gate cancel --json <job_id>
wow-gate result --json <job_id>
wow-gate clean --json <job_id>
wow-gate doctor --json
```

Outbound wake is optional: configure `notifications.on_event_cmd` (for example `scripts/wow-gate-wake-hook.sh`) and `notifications.on_event_events`. The hook receives metadata-only JSON and coordinator/job fields in its environment; failed exits are retried by the SQLite outbox.
