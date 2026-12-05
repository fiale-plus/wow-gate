# wow-gate — Agent Entry Point

`wow-gate` is a local-first durable job gateway for coding harnesses (OMP, Codex, Claude). Hard invariants: one cgo-disabled Go binary (`CGO_ENABLED=0`); no linked `net/http` (`make check-no-http`); zero inbound TCP ports (local IPC uses `0600` Unix sockets only), zero SSH; and strictly metadata-only `on_event_cmd` outbox payloads: `{job_id, state, lane, ts[, coordinator]}`—never prompts, code, paths, or logs.

Jobs, shims and notification commands are trusted local processes, not sandboxed by this tool. See [SECURITY.md](SECURITY.md).

## Quick Install & Verify

```sh
make install
wow-gate doctor --json
```

## Navigation Map

- [Installation and wiring](docs/INSTALL.md): local coordinators, OMP, Codex, Claude Code, optional MCP stdio and `systemd --user`.
- [Agent usage & golden rules](skills/wow-gate/SKILL.md)
- [Architecture, SQLite schema, shim protocol, adapters, outbox](docs/DESIGN.md)
- [Unified configuration example](config.example.yaml)
- [External wake hook](scripts/wow-gate-wake-hook.sh): Meta `sender_key` and Stripe-style `hmac_stripe` integration.

## Core Usage Cheat Sheet

Use `--json` for machine-readable output; choose a deterministic client ID when retrying submit.

```sh
wow-gate doctor --json
wow-gate submit --json --client-id <unique-id> --coordinator <bot-id> --worktree auto --prompt "<task>"
wow-gate status --json <job_id>
wow-gate logs --json <job_id> --after 0 --limit 50
wow-gate steer --json <job_id> --mode steer "<redirect>"
wow-gate cancel --json <job_id>
wow-gate result --json <job_id>
wow-gate clean --json <job_id>
```

Use `wow-gate <command> --help` to confirm exact flags. Avoid tight-loop polling; prefer configured wake callbacks.

## Development & Verification

```sh
make test
make build
make check-no-http
go vet ./...
```

Package map: `cmd/wow-gate` is the CLI; `internal/{config,store,core,shim,daemon,adapter,notify,mcp}` cover configuration/policy, SQLite, scheduling/worktrees, detached runner, Unix-socket RPC, harness integrations, notifications/outbox, and optional stdio MCP. Keep secrets in host environment/config files, not payloads or source control. Preserve the metadata-only callback contract and network-surface invariants in every change.
