# wow-gate Installation Guide

`wow-gate` runs locally with zero inbound TCP ports and zero SSH. Its daemon uses a private Unix socket; commands can start it lazily.

## 1. Install (optional)

Build first with `make build` if you do not want any install changes. To install, run from the repository root:

```sh
make install
```

This builds one cgo-disabled Go binary (`CGO_ENABLED=0`), checks that `net/http` is absent, and installs `wow-gate` and `wow-gate-wake-hook.sh` to `~/.local/bin`. It installs the skill to `~/.agents/skills/wow-gate` and links it into `~/.claude/skills/wow-gate` and `~/.codex/skills/wow-gate` when their parent directories exist. Ensure `~/.local/bin` is on `PATH`.

## 2. Configure (`~/.config/wow-gate/config.yaml`)

```sh
mkdir -p ~/.config/wow-gate && cp config.example.yaml ~/.config/wow-gate/config.yaml
```

Edit the lanes to select harnesses, models, concurrency, approvals, and fallback lanes. Optional per-lane `env` supplies environment variables, while `env_passthrough` selects variables to inherit. Keep credentials out of the config and source control. Set `notifications.desktop` to enable optional desktop notifications. External notifications are optional: omit `on_event_cmd` to disable them and use `on_event_events` to select events. The example disables hooks and includes only a mock lane. Configure a real harness and its native permissions yourself. Failed commands retry via the SQLite outbox with exponential backoff from 1 to 60 seconds, at most 10 attempts.

## 3. Optional local coordinator and wake hook

A trusted coordinator on the same host can invoke `wow-gate --json` with its local command runner. For an optional shared callback, tag a job with an opaque session ID. Enable the example lane first:

```sh
wow-gate submit --json --client-id <unique-id> --coordinator <bot-id> --lane omp-local --cwd <repo> --worktree auto --prompt "<task>"
```

`wow-gate-wake-hook.sh` defaults to `sender_key` mode and reads `OMP_WEBHOOK_URL` and `OMP_WEBHOOK_KEY` from `~/.config/omp-delegate/webhook.env` without evaluating the file. Set `WOW_GATE_WEBHOOK_AUTH_MODE=hmac_stripe` for Stripe-style HMAC instead. Optionally select `WOW_GATE_SIGNATURE_HEADER` (default `X-Webhook-Signature`), `WOW_GATE_URL_VAR`, `WOW_GATE_SECRET_VAR`, and `WOW_GATE_WEBHOOK_ENV`. Credentials and headers are passed to `curl` over stdin (`--config -`) and HMAC is computed in-process so credential values are not put on the curl command line. The supplied hook sends only `{job_id, state, lane, ts[, coordinator]}` (never prompts, code, paths, or logs) plus `Idempotency-Key: <job_id>:<state>` so webhook receivers can drop duplicate retry deliveries cleanly.

The hook is optional; the core does not configure or contact a webhook. Keep its credentials in an owner-readable file and do not use confidential values as lane or coordinator names. Lazy daemon startup needs no service setup. Optionally, on systems with systemd, create `~/.config/systemd/user/wow-gate.service` for an always-on daemon:

```ini
[Unit]
Description=wow-gate local job daemon

[Service]
ExecStart=%h/.local/bin/wow-gate daemon --foreground
Restart=on-failure

[Install]
WantedBy=default.target
```

Then run `systemctl --user daemon-reload && systemctl --user enable --now wow-gate.service`.

## 4. OMP, Codex & Claude Code Setup

Run `make install-skills` to install the shared skill and link it into existing Claude and Codex skill directories. OMP can discover the canonical `~/.agents/skills/wow-gate/SKILL.md`.

Optional MCP stdio provides a local interface without TCP. For Claude Code:

```sh
claude mcp add --transport stdio wow-gate -- ~/.local/bin/wow-gate mcp stdio
```

For Codex, add a stdio server to `~/.codex/config.toml` (replace the command with the absolute installed path):

```toml
[mcp_servers.wow-gate]
command = "/absolute/path/to/.local/bin/wow-gate"
args = ["mcp", "stdio"]
```

## 5. Verify

```sh
wow-gate doctor --json
wow-gate submit --json --harness mock --prompt "hello"
```

Copy the returned job ID and request its result after completion:

```sh
wow-gate result --json <id>
```

See [AGENTS.md](../AGENTS.md) for commands and development checks, and [DESIGN.md](DESIGN.md) for architecture.
