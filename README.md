# wow-gate

A local job queue for coding agents you don't want tied to an open terminal.

Submit from a script or assistant, get a job ID back, block cleanly with `wow-gate wait`, or return later to inspect logs, read the result, steer a supported harness, or cancel. wow-gate runs on the same machine as OMP, Pi (`pi --mode rpc`), Codex, or Claude Code, with opt-in `delegation_mode` (`standard` | `strict`) and lane `extra_args`. The built-in mock lets you try it without a model, account, or API key.

- **Reusable job IDs:** retry a submission with the same client ID without starting another copy.
- **Detached workers:** close the client without losing the job. A restarted daemon can reconnect to a worker that is still alive; a machine reboot or dead worker interrupts the job.
- **CLI and local stdio MCP:** structured status, results, and paged logs. Optional Git worktrees isolate concurrent changes to the same checkout, not the underlying processes.
- **Opt-in notifications:** a local hook can receive job status metadata. No webhook is configured by default.

## Try it locally

Requires Go 1.26.1 or later and a Unix-like host. The initial public smoke test was on macOS; Windows is not supported. The first Go build may fetch dependencies.

```sh
git clone https://github.com/fiale-plus/wow-gate.git
cd wow-gate
make build

demo=$(mktemp -d)
./wow-gate --state-dir "$demo" doctor --json
./wow-gate --state-dir "$demo" submit --json --harness mock --client-id first-job --prompt "hello"
# Copy the returned job ID:
./wow-gate --state-dir "$demo" result --json JOB_ID
```

[Install and configure real lanes](docs/INSTALL.md) · [Architecture](docs/DESIGN.md) · [Trust and data boundaries](SECURITY.md)

## Local does not mean sandboxed

Only use with trusted local users and configs. wow-gate is not an approval or security boundary. It uses a Unix socket and does not open a TCP listener. Your selected harness and explicitly enabled hooks can still access the network, run commands, and use credentials available to them. Prompts and outputs can be stored in local job state. See [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE) for wow-gate source and documentation. Go dependencies retain their respective licenses; `go.mod` and `go.sum` identify them. No dependency source or binaries are vendored here.
