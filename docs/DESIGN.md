# wow-gate — Engineering Design Specification

**Module:** `github.com/fiale-plus/wow-gate`
**Language:** Go, pure Go (`CGO_ENABLED=0`), single binary
**Dependencies:** `modernc.org/sqlite`, `gopkg.in/yaml.v3`, Go standard library.

---

## 1. Problem & Security Model

Coding harnesses (`omp`, `codex`, `claude`) have differing protocols; shell waits time out, connections drop, and polling is wasteful. `wow-gate` provides durable local job execution with a small network surface.

- One local daemon per execution host communicates over a Unix socket (`0600`).
- **Zero inbound TCP ports and zero SSH.** local coordinator drives `wow-gate --json` directly through its local command runner.
- **Every binary is permanently free of `net/http`.** `go list -deps ./cmd/wow-gate | grep -E '^net/http$'` is always empty. There are no build tags, profiles, or modes needed to obtain this guarantee.
- Optional outbound notifications run through configured `notifications.on_event_cmd`; they do not add an HTTP client or network stack to the binary. Hosts may use a local script to send a webhook.

## 2. System Architecture

```mermaid
flowchart LR
  subgraph Callers["Callers (zero inbound TCP, zero SSH)"]
    CLI["wow-gate --json CLI\n(local coordinator local command runner)"]
    StdioMCP["Optional local MCP stdio"]
  end
  subgraph Core["wow-gate daemon (Unix socket 0600)"]
    API["Local RPC server"]
    Policy["Lane policy engine"]
    Sched["Priority scheduler & stall detector"]
    DB[("SQLite WAL\njobs, events, approvals, artifacts, outbox")]
  end
  subgraph Workers["Detached per-job shims"]
    Shim["wow-gate _shim <job_id>"]
    Harness["omp / codex / claude"]
    Shim <-->|"stdin/stdout NDJSON"| Harness
  end
  Hook["Optional on_event_cmd\n(local wake hook)"]
  CLI --> API
  StdioMCP --> API
  API --> Policy --> DB
  Sched <--> DB
  Sched <--> Shim
  Sched --> Hook
```

## 3. Daemon Lifecycle

- **Lazy auto-start:** CLI commands connect to the configured socket, or acquire a lock and start the daemon if unavailable.
- **Managed service:** `wow-gate daemon --foreground` supports `systemd --user` or `launchd`.
- **Startup reconciliation:** Reattach live shims; mark jobs with dead shims `interrupted`, preserving resumable session information.

## 4. Detached Shim Protocol

The scheduler starts a detached `wow-gate _shim` process group. The shim owns the harness stdio, exposes a `0600` Unix control socket for ping/steer/cancel, tees output to logs, normalizes events into SQLite, and writes terminal state, artifacts, and outbox records transactionally.

## 5. Job State, Approvals, Stalls & Quotas

Jobs progress through queued, awaiting approval, running, blocked, and terminal states (`done`, `failed`, `cancelled`, `interrupted`). Approval is opt-in per lane. The scheduler marks silent jobs blocked after the configured idle timeout; output or steering resumes them. Quota errors can move jobs to a configured fallback lane.

## 6. SQLite Schema

The SQLite database uses WAL mode, `synchronous=NORMAL`, `busy_timeout=5000`, and foreign keys. Jobs persist `coordinator` alongside their state and harness metadata. The `outbox` stores notification target, strictly metadata-only payload, next retry time, delivery time, and last error. Job state changes and corresponding outbox events are committed atomically.

## 7. CLI & JSON Contracts

Global flags include `--json`, `--config <path>`, and `--state-dir <path>`.

| Command | Contract |
| --- | --- |
| `submit` | Supports `--client-id`, lane/harness/cwd/worktree/model/effort/priority options and `--coordinator <id>`; returns job id and state. |
| `status <id>` | Returns job metadata including coordinator. |
| `list` | Returns jobs (each including coordinator) and server time. |
| `logs <id>` | Cursor-paged normalized events. |
| `steer <id> <message>` / `cancel <id>` | Controls the running shim. |
| `approve <id>` / `result <id>` / `clean <id>` | Approval, compact result (including coordinator), and worktree cleanup. |
| `doctor` / `daemon` / `mcp stdio` | Local diagnostics, daemon mode, and optional stdio MCP. |

Coordinator identifies the originating session, is stored in `jobs.coordinator`, returned in `status`, `result`, and `list`, and passed to notification hooks.

## 8. Worktree Isolation

With `--worktree auto`, wow-gate creates a per-job Git worktree and branch, launches the harness there, and records worktree/branch/diff artifacts. Worktrees are not deleted automatically; clean them explicitly after review.

## 9. Harness Adapters

Adapters normalize bidirectional stdio protocols for OMP RPC, Codex app-server JSON-RPC, and Claude stream-json. They provide command construction, initialization, steering, cancellation, and event parsing. Keep captured-output fixtures for adapter parsing tests.

## 10. Outbound Wake via `on_event_cmd` & SQLite Outbox Retries

Outbound wake is optional and is performed by a local command, not by an HTTP package linked into wow-gate. Configure `notifications.on_event_cmd` (for example `scripts/wow-gate-wake-hook.sh`) and `notifications.on_event_events` to select which events invoke it. The hook receives JSON on stdin and these environment variables: `WOW_GATE_JOB_ID`, `WOW_GATE_STATE`, `WOW_GATE_LANE`, `WOW_GATE_TS`, and `WOW_GATE_COORDINATOR`.

The payload is strictly metadata-only: `{job_id, state, lane, ts, coordinator}`. It never contains prompts, code, paths, or logs. For example:

```json
{"job_id":"01J...","state":"done","lane":"omp-fast","ts":1796412000000,"coordinator":"meta-bot"}
```

The SQLite outbox records pending commands transactionally with job events. A non-zero command exit is retried with exponential backoff from 1 second to 60 seconds, up to 10 attempts (at-least-once delivery). Receivers should deduplicate on `(job_id, state)` (also sent in the `Idempotency-Key: <job_id>:<state>` header by `scripts/wow-gate-wake-hook.sh`). The hook feeds credentials and headers to `curl` over stdin (`--config -`) and computes HMAC in-process so secrets never appear in `ps` command-line arguments:

- **`sender_key`:** Reuse Meta's `"OMP job finished"` webhook/routine; read `~/.config/omp-delegate/webhook.env` (`OMP_WEBHOOK_URL`, `OMP_WEBHOOK_KEY`) and keep secrets private. This fits an existing shared receiver.
- **`hmac_stripe`:** A dedicated Stripe-HMAC routine can use a rotatable secret and signed request (`t=<unix_sec>,v1=<hex>`). Keep signing/authentication in the hook, not wow-gate; send no raw bearer credential with an HMAC signature.

Parallel local coordinator sessions may share a webhook routine. The coordinator field routes the notification to the originating session.

## 11. Package Layout

```text
cmd/wow-gate/
  main.go                  # CLI router, daemon startup, --json formatting
internal/
  config/                  # YAML config and lane policy
  store/                   # SQLite WAL, migrations, atomic job/event/outbox writes
  core/                    # state machine, scheduler, worktrees
  shim/                    # detached runner and control socket
  daemon/                  # local Unix-socket RPC server
  adapter/                 # harness adapters
  notify/                  # desktop notifications and on_event_cmd dispatch/retries
  mcp/                     # optional local stdio MCP server
scripts/
  wow-gate-wake-hook.sh    # optional host-specific outbound wake integration
skills/wow-gate/
  SKILL.md                 # companion skill for harnesses and local coordinator
```

## 12. Engineering Phases & Acceptance Checklist

1. **Core daemon, store, shims, worktrees, CLI:** Implement and test durable local execution and recovery.
2. **Harness adapters:** Verify OMP, Codex, and Claude adapters with captured protocol fixtures.
3. **Outbound notifications:** Verify metadata-only hook payload, coordinator propagation, SQLite outbox retries (1s–60s, maximum 10 attempts), and host-specific authentication in the hook.
4. **Packaging and rollout:** `make build` builds the single `CGO_ENABLED=0` binary and runs `check-no-http`; `make test` runs race tests and the same dependency check. Confirm zero `net/http`, zero inbound TCP ports, and zero SSH.
5. **Live integration:** Exercise the configured local coordinator routine wake path when credentials and receiver are available.
