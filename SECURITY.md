# Trust and data boundaries

wow-gate is for one trusted local user on one host. It is not a hosted service,
remote execution boundary, sandbox, permission broker, or general-purpose approval system.

- Keep config, state and socket directories under your own account, with no shared writers.
  The Unix socket is owner-only. Do not mount or forward it into an untrusted process
  or expose the CLI/MCP server to untrusted callers.
- Harnesses and hooks have the permissions of the OS account running them. Use
  a harness's own sandbox and confirmation settings. Lane approval controls queue
  admission only; it is not an independent authorization check. Git worktrees
  do not restrict access to the rest of the filesystem.
- The core process has no TCP listener and does not link Go's HTTP client/server package.
  Harnesses, Git where configured, and optional notification commands may use the network.
  Review the exact command, endpoint and inherited environment before enabling any hook.
- Local job state can hold prompts, output, workspace paths and other work details.
  Logs and database state may accumulate. Monitor local disk use and apply your own retention policy. Do not put secrets in prompts, configuration examples, lane names or coordinator IDs.
  The supplied optional wake hook sends only job metadata, not job contents.
- Disconnecting the client does not make the worker fail closed. Explicitly cancel jobs
  that should stop. A daemon can recover only while a corresponding worker is still alive.

Please report a suspected vulnerability privately to a maintainer rather than including
credentials, private logs, or operational details in a public issue.
