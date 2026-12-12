// Command wow-gate is the CLI entrypoint: job submission/inspection commands,
// the local daemon, the MCP stdio bridge and the internal detached shim.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/fiale-plus/wow-gate/internal/config"
	"github.com/fiale-plus/wow-gate/internal/core"
	"github.com/fiale-plus/wow-gate/internal/daemon"
	"github.com/fiale-plus/wow-gate/internal/mcp"
	"github.com/fiale-plus/wow-gate/internal/shim"
	"github.com/fiale-plus/wow-gate/internal/store"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// usageError marks errors caused by bad invocation (exit code 2).
type usageError struct{ msg string }

func (e usageError) Error() string { return e.msg }

func usagef(format string, a ...any) error { return usageError{fmt.Sprintf(format, a...)} }

// flagSpec maps a flag name to whether it takes a value (false = boolean).
type flagSpec map[string]bool

var globalSpec = flagSpec{"json": false, "config": true, "state-dir": true, "help": false, "h": false}

// parsed holds the result of parseArgs.
type parsed struct {
	vals map[string]string
	pos  []string
}

func (p parsed) bool(name string) bool {
	v, ok := p.vals[name]
	if !ok {
		return false
	}
	b, err := strconv.ParseBool(v)
	return err == nil && b
}

func (p parsed) str(name, def string) string {
	if v, ok := p.vals[name]; ok {
		return v
	}
	return def
}

func (p parsed) has(name string) bool { _, ok := p.vals[name]; return ok }

func (p parsed) intVal(name string, def int64) (int64, error) {
	v, ok := p.vals[name]
	if !ok {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, usagef("invalid --%s %q: expected integer", name, v)
	}
	return n, nil
}

// parseArgs parses flags in any position relative to positional arguments.
// Supports --flag val, --flag=val, -flag, boolean flags and the -- terminator.
func parseArgs(args []string, spec flagSpec) (parsed, error) {
	p := parsed{vals: map[string]string{}}
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			p.pos = append(p.pos, args[i+1:]...)
			break
		}
		if len(a) < 2 || a[0] != '-' {
			p.pos = append(p.pos, a)
			continue
		}
		name := strings.TrimLeft(a, "-")
		val, hasVal := "", false
		if k := strings.IndexByte(name, '='); k >= 0 {
			name, val, hasVal = name[:k], name[k+1:], true
		}
		takes, ok := spec[name]
		if !ok {
			return p, usagef("unknown flag %q", a)
		}
		switch {
		case !takes:
			if !hasVal {
				val = "true"
			} else if _, err := strconv.ParseBool(val); err != nil {
				return p, usagef("invalid boolean for --%s: %q", name, val)
			}
		case !hasVal:
			if i+1 >= len(args) {
				return p, usagef("flag --%s requires a value", name)
			}
			i++
			val = args[i]
		}
		if name == "h" {
			name = "help"
		}
		p.vals[name] = val
	}
	return p, nil
}

var jsonValueFlags = map[string]bool{
	"config": true, "state-dir": true, "client-id": true, "lane": true, "harness": true,
	"cwd": true, "worktree": true, "branch-prefix": true, "model": true, "effort": true,
	"priority": true, "fallback-lane": true, "prompt": true, "state": true, "since": true,
	"limit": true, "after": true, "mode": true, "reason": true, "decision": true,
	"note": true, "job-id": true, "coordinator": true, "timeout": true, "interval": true,
}

func wantJSON(args []string) bool {
	want := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			break
		}
		if !strings.HasPrefix(a, "-") {
			continue
		}
		name, value, hasValue := strings.TrimLeft(a, "-"), "", false
		if k := strings.IndexByte(name, '='); k >= 0 {
			name, value, hasValue = name[:k], name[k+1:], true
		}
		if jsonValueFlags[name] && !hasValue {
			i++
			continue
		}
		if name == "json" {
			if !hasValue || value == "true" {
				want = true
			}
			if value == "false" {
				want = false
			}
		}
	}
	return want
}

func merge(extra flagSpec) flagSpec {
	s := flagSpec{}
	for k, v := range globalSpec {
		s[k] = v
	}
	for k, v := range extra {
		s[k] = v
	}
	return s
}

// env carries per-invocation state for command handlers.
type env struct {
	ctx        context.Context
	stdin      io.Reader
	stdout     io.Writer
	stderr     io.Writer
	json       bool
	configPath string
	stateDir   string
}

type command struct {
	summary string
	usage   string
	spec    flagSpec
	run     func(e *env, p parsed) error
}

func (e *env) loadConfig() (*config.Config, error) {
	return config.Load(e.configPath, e.stateDir)
}

// client loads config and returns a client for a live daemon, lazily starting one.
func (e *env) client() (*daemon.Client, *config.Config, error) {
	cfg, err := e.loadConfig()
	if err != nil {
		return nil, nil, err
	}
	c, err := daemon.EnsureDaemon(e.ctx, daemon.EnsureOptions{SocketPath: cfg.SocketPath, StateDir: cfg.StateDir, StateDirOverride: e.stateDir, ConfigPath: e.configPath})
	if err != nil {
		return nil, nil, err
	}
	return c, cfg, nil
}

// emit prints v as JSON in --json mode, else the human text.
func (e *env) emit(v any, human string) error {
	if e.json {
		return json.NewEncoder(e.stdout).Encode(v)
	}
	if human == "" {
		b, _ := json.MarshalIndent(v, "", "  ")
		human = string(b)
	}
	_, err := fmt.Fprintln(e.stdout, human)
	return err
}

func needID(p parsed, cmd string) (string, error) {
	if len(p.pos) != 1 {
		return "", usagef("usage: wow-gate %s <id>", cmd)
	}
	return p.pos[0], nil
}

func parseSince(s string) (int64, error) {
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n, nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return 0, usagef("invalid --since %q: expected unix ms or RFC3339", s)
	}
	return t.UnixMilli(), nil
}

func commands() map[string]command {
	return map[string]command{
		"submit": {
			summary: "submit a job to a lane/harness",
			usage: `Usage: wow-gate submit [flags]

Submit a job. Starts the daemon if needed.

Flags:
  --prompt <text|->     job prompt ("-" reads stdin)
  --client-id <id>      idempotency key (duplicates return deduplicated=true)
  --coordinator <id>    coordinator identifier
  --lane <name>         lane name
  --harness <name>      omp|codex|claude|pi|mock
  --cwd <dir>           working directory (default ".")
  --worktree <mode>     none|auto (default none)
  --branch-prefix <p>   branch prefix for auto worktrees
  --model <m>           model override
  --effort <e>          effort override
  --priority <n>        integer priority
  --fallback-lane <l>   fallback lane on quota exhaustion`,
			spec: flagSpec{"client-id": true, "coordinator": true, "lane": true, "harness": true, "cwd": true, "worktree": true, "branch-prefix": true, "model": true, "effort": true, "priority": true, "fallback-lane": true, "prompt": true},
			run:  cmdSubmit,
		},
		"status": {
			summary: "show job status",
			usage:   "Usage: wow-gate status [--json] <id>\n\nShow the state of a job.",
			spec:    flagSpec{},
			run: func(e *env, p parsed) error {
				id, err := needID(p, "status")
				if err != nil {
					return err
				}
				c, _, err := e.client()
				if err != nil {
					return err
				}
				r, err := c.Status(e.ctx, id)
				if err != nil {
					return err
				}
				h := fmt.Sprintf("%s  state=%s lane=%s harness=%s elapsed=%ds", r.JobID, r.State, r.Lane, r.Harness, r.ElapsedS)
				if r.QueuePosition > 0 {
					h += fmt.Sprintf(" queue_position=%d", r.QueuePosition)
				}
				if r.BlockedReason != "" {
					h += " blocked=" + r.BlockedReason
				}
				if r.LastSummary != "" {
					h += "\n" + r.LastSummary
				}
				return e.emit(r, h)
			},
		},
		"list": {
			summary: "list jobs",
			usage: `Usage: wow-gate list [flags]

Flags:
  --state <a,b>   comma-separated states
  --lane <name>   filter by lane
  --since <t>     unix ms or RFC3339 timestamp
  --limit <n>     max jobs (default 20)`,
			spec: flagSpec{"state": true, "lane": true, "since": true, "limit": true},
			run: func(e *env, p parsed) error {
				if len(p.pos) > 0 {
					return usagef("list takes no positional arguments")
				}
				f := store.ListJobsFilter{Lane: p.str("lane", "")}
				for _, s := range strings.Split(p.str("state", ""), ",") {
					if s = strings.TrimSpace(s); s != "" {
						f.States = append(f.States, s)
					}
				}
				if p.has("since") {
					ms, err := parseSince(p.str("since", ""))
					if err != nil {
						return err
					}
					f.SinceMS = ms
				}
				lim, err := p.intVal("limit", 20)
				if err != nil {
					return err
				}
				f.Limit = int(lim)
				c, _, err := e.client()
				if err != nil {
					return err
				}
				r, err := c.List(e.ctx, f)
				if err != nil {
					return err
				}
				var b strings.Builder
				for _, j := range r.Jobs {
					fmt.Fprintf(&b, "%s  %-17s lane=%s harness=%s\n", j.ID, j.State, j.Lane, j.Harness)
				}
				h := strings.TrimRight(b.String(), "\n")
				if h == "" {
					h = "no jobs"
				}
				return e.emit(r, h)
			},
		},
		"logs": {
			summary: "show job events or raw log",
			usage: `Usage: wow-gate logs <id> [flags]

Flags:
  --after <n>   return events after this event id (default 0)
  --limit <n>   max events (default 50)
  --raw         read the raw NDJSON log file directly (no daemon needed)`,
			spec: flagSpec{"after": true, "limit": true, "raw": false},
			run:  cmdLogs,
		},
		"steer": {
			summary: "send a steering message to a running job",
			usage: `Usage: wow-gate steer <id> [--mode steer|follow_up] <message...>

Flags:
  --mode <m>   steer (default) or follow_up`,
			spec: flagSpec{"mode": true},
			run: func(e *env, p parsed) error {
				if len(p.pos) < 2 {
					return usagef("usage: wow-gate steer <id> [--mode steer|follow_up] <message>")
				}
				mode := p.str("mode", "steer")
				if mode != "steer" && mode != "follow_up" {
					return usagef("invalid --mode %q: expected steer or follow_up", mode)
				}
				c, _, err := e.client()
				if err != nil {
					return err
				}
				r, err := c.Steer(e.ctx, p.pos[0], mode, strings.Join(p.pos[1:], " "))
				if err != nil {
					return err
				}
				return e.emit(r, fmt.Sprintf("%s  %s delivered", r.JobID, r.Mode))
			},
		},
		"cancel": {
			summary: "cancel a job",
			usage:   "Usage: wow-gate cancel <id> [--reason <text>]",
			spec:    flagSpec{"reason": true},
			run: func(e *env, p parsed) error {
				id, err := needID(p, "cancel")
				if err != nil {
					return err
				}
				c, _, err := e.client()
				if err != nil {
					return err
				}
				r, err := c.Cancel(e.ctx, id, p.str("reason", ""))
				if err != nil {
					return err
				}
				return e.emit(r, fmt.Sprintf("%s  state=%s", r.JobID, r.State))
			},
		},
		"approve": {
			summary: "approve or reject a job awaiting approval",
			usage:   "Usage: wow-gate approve <id> --decision approve|reject [--note <text>]",
			spec:    flagSpec{"decision": true, "note": true},
			run: func(e *env, p parsed) error {
				id, err := needID(p, "approve")
				if err != nil {
					return err
				}
				d := p.str("decision", "")
				if d != "approve" && d != "reject" {
					return usagef("--decision is required: approve or reject")
				}
				c, _, err := e.client()
				if err != nil {
					return err
				}
				r, err := c.Approve(e.ctx, id, d, p.str("note", ""))
				if err != nil {
					return err
				}
				return e.emit(r, fmt.Sprintf("%s  state=%s", r.JobID, r.State))
			},
		},
		"result": {
			summary: "show a job's final result",
			usage:   "Usage: wow-gate result <id>",
			spec:    flagSpec{},
			run: func(e *env, p parsed) error {
				id, err := needID(p, "result")
				if err != nil {
					return err
				}
				c, _, err := e.client()
				if err != nil {
					return err
				}
				r, err := c.Result(e.ctx, id)
				if err != nil {
					return err
				}
				h := fmt.Sprintf("%s  state=%s", r.JobID, r.State)
				if r.ExitCode != nil {
					h += fmt.Sprintf(" exit_code=%d", *r.ExitCode)
				}
				if r.ErrorKind != "" {
					h += " error_kind=" + r.ErrorKind
				}
				if r.LogPath != "" {
					h += "\nlog: " + r.LogPath
				}
				if r.Summary != "" {
					h += "\n" + r.Summary
				}
				return e.emit(r, h)
			},
		},
		"wait": {
			summary: "wait for one or more jobs to settle",
			usage: `Usage: wow-gate wait [flags] <id> [<id>...]

Block until all specified jobs (or any job with --any) reach a terminal state
(done, failed, cancelled, interrupted) or require coordinator intervention
(blocked, awaiting_approval).

Flags:
  --timeout <dur>    max wait duration, e.g. 5m, 30s (default: no timeout)
  --interval <dur>   poll interval against local daemon (default: 500ms)
  --any              return as soon as any specified job settles`,
			spec: flagSpec{"timeout": true, "interval": true, "any": false},
			run:  cmdWait,
		},
		"clean": {
			summary: "remove a finished job's worktree",
			usage:   "Usage: wow-gate clean <id> [--force]",
			spec:    flagSpec{"force": false},
			run: func(e *env, p parsed) error {
				id, err := needID(p, "clean")
				if err != nil {
					return err
				}
				c, _, err := e.client()
				if err != nil {
					return err
				}
				r, err := c.Clean(e.ctx, id, p.bool("force"))
				if err != nil {
					return err
				}
				return e.emit(r, fmt.Sprintf("%s  cleaned", r.JobID))
			},
		},
		"doctor": {
			summary: "diagnose configuration and tools (no daemon needed)",
			usage:   "Usage: wow-gate doctor [--json] [--config <path>] [--state-dir <dir>]",
			spec:    flagSpec{},
			run:     cmdDoctor,
		},
		"daemon": {
			summary: "start (or ensure) the local daemon",
			usage: `Usage: wow-gate daemon [--foreground]

Without --foreground, ensures a daemon is running (starting it detached) and
prints its ping result. With --foreground, runs the daemon in this process.`,
			spec: flagSpec{"foreground": false},
			run:  cmdDaemon,
		},
		"mcp": {
			summary: "MCP bridge: wow-gate mcp stdio",
			usage:   "Usage: wow-gate mcp stdio\n\nServe MCP (newline-delimited JSON-RPC) on stdin/stdout, backed by the daemon.",
			spec:    flagSpec{},
			run:     cmdMCP,
		},
		"_shim": {
			summary: "", // internal
			usage:   "Usage: wow-gate _shim --job-id <id> [--state-dir <dir>] [--config <path>]\n\nInternal: detached per-job worker.",
			spec:    flagSpec{"job-id": true},
			run:     cmdShim,
		},
	}
}

func rootUsage(cmds map[string]command) string {
	var names []string
	for n, c := range cmds {
		if c.summary != "" {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	var b strings.Builder
	b.WriteString("wow-gate - local job gateway for coding-agent harnesses\n\nUsage: wow-gate [global flags] <command> [flags] [args]\n\nCommands:\n")
	for _, n := range names {
		fmt.Fprintf(&b, "  %-9s %s\n", n, cmds[n].summary)
	}
	b.WriteString("\nGlobal flags (accepted before or after the command):\n  --json               machine-readable JSON output; errors as {\"error\":\"...\"}\n  --config <path>      YAML config path\n  --state-dir <dir>    state directory override\n  -h, --help           show help (also per command)\n")
	return b.String()
}

// run executes the CLI and returns the process exit code.
func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	cmds := commands()
	// Find the command word, skipping leading global flags.
	cmdIdx := -1
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			break
		}
		if len(a) >= 2 && a[0] == '-' {
			name := strings.TrimLeft(a, "-")
			hasEq := strings.Contains(name, "=")
			if k := strings.IndexByte(name, '='); k >= 0 {
				name = name[:k]
			}
			takes, ok := globalSpec[name]
			if !ok {
				break // unknown before command: reported below
			}
			if takes && !hasEq {
				i++
			}
			continue
		}
		cmdIdx = i
		break
	}
	wantJSON := wantJSON(args)
	fail := func(err error) int {
		code := 1
		var ue usageError
		if errors.As(err, &ue) {
			code = 2
		}
		if wantJSON {
			_ = json.NewEncoder(stdout).Encode(map[string]string{"error": err.Error()})
		} else {
			fmt.Fprintf(stderr, "wow-gate: %v\n", err)
		}
		return code
	}

	if cmdIdx < 0 {
		p, err := parseArgs(args, globalSpec)
		if err != nil {
			return fail(err)
		}
		if p.bool("help") || len(p.pos) == 0 && len(args) == 0 {
			fmt.Fprint(stdout, rootUsage(cmds))
			return 0
		}
		return fail(usagef("missing command (try --help)"))
	}
	name := args[cmdIdx]
	rest := append(append([]string{}, args[:cmdIdx]...), args[cmdIdx+1:]...)
	if name == "help" {
		p, err := parseArgs(rest, globalSpec)
		if err == nil && len(p.pos) == 1 {
			if c, ok := cmds[p.pos[0]]; ok {
				fmt.Fprintln(stdout, c.usage)
				return 0
			}
		}
		fmt.Fprint(stdout, rootUsage(cmds))
		return 0
	}
	c, ok := cmds[name]
	if !ok {
		return fail(usagef("unknown command %q (try --help)", name))
	}
	p, err := parseArgs(rest, merge(c.spec))
	if err != nil {
		return fail(err)
	}
	if p.bool("help") {
		fmt.Fprintln(stdout, c.usage)
		return 0
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	e := &env{ctx: ctx, stdin: stdin, stdout: stdout, stderr: stderr, json: p.bool("json"), configPath: p.str("config", ""), stateDir: p.str("state-dir", "")}
	if err := c.run(e, p); err != nil {
		return fail(err)
	}
	return 0
}

func cmdSubmit(e *env, p parsed) error {
	if len(p.pos) > 0 {
		return usagef("submit takes no positional arguments (use --prompt)")
	}
	prompt := p.str("prompt", "")
	if prompt == "-" {
		b, err := io.ReadAll(e.stdin)
		if err != nil {
			return fmt.Errorf("read prompt from stdin: %w", err)
		}
		prompt = string(b)
	}
	if strings.TrimSpace(prompt) == "" {
		return usagef("--prompt is required")
	}
	wt := p.str("worktree", "none")
	if wt != "none" && wt != "auto" {
		return usagef("invalid --worktree %q: expected none or auto", wt)
	}
	prio, err := p.intVal("priority", 0)
	if err != nil {
		return err
	}
	cwd, err := filepath.Abs(p.str("cwd", "."))
	if err != nil {
		return err
	}
	c, _, err := e.client()
	if err != nil {
		return err
	}
	r, err := c.Submit(e.ctx, core.SubmitRequest{
		ClientJobID: p.str("client-id", ""), Lane: p.str("lane", ""), Harness: p.str("harness", ""),
		Coordinator: p.str("coordinator", ""),
		CWD:         cwd, WorktreeMode: wt, BranchPrefix: p.str("branch-prefix", ""), Model: p.str("model", ""),
		Effort: p.str("effort", ""), FallbackLane: p.str("fallback-lane", ""), Prompt: prompt, Priority: int(prio),
	})
	if err != nil {
		return err
	}
	h := fmt.Sprintf("submitted %s  state=%s queue_position=%d", r.JobID, r.State, r.QueuePosition)
	if r.Deduplicated {
		h += " (deduplicated)"
	}
	if r.WorktreePath != "" {
		h += "\nworktree: " + r.WorktreePath + " (" + r.BranchName + ")"
	}
	return e.emit(r, h)
}

func cmdLogs(e *env, p parsed) error {
	id, err := needID(p, "logs")
	if err != nil {
		return err
	}
	after, err := p.intVal("after", 0)
	if err != nil {
		return err
	}
	limit, err := p.intVal("limit", 50)
	if err != nil {
		return err
	}
	if p.bool("raw") {
		cfg, err := e.loadConfig()
		if err != nil {
			return err
		}
		if id != filepath.Base(id) || strings.HasPrefix(id, ".") {
			return usagef("invalid job id %q", id)
		}
		path := shim.LogPath(cfg.StateDir, id)
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if e.json {
			return json.NewEncoder(e.stdout).Encode(map[string]string{"job_id": id, "log_path": path, "raw": string(data)})
		}
		_, err = e.stdout.Write(data)
		return err
	}
	c, _, err := e.client()
	if err != nil {
		return err
	}
	r, err := c.Logs(e.ctx, id, after, int(limit))
	if err != nil {
		return err
	}
	var b strings.Builder
	for _, ev := range r.Events {
		line, _ := json.Marshal(ev)
		b.Write(line)
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "next_event_id=%d has_more=%v", r.NextEventID, r.HasMore)
	return e.emit(r, b.String())
}

type waitJob struct {
	JobID         string `json:"job_id"`
	State         string `json:"state"`
	Lane          string `json:"lane"`
	Harness       string `json:"harness"`
	Model         string `json:"model"`
	ElapsedS      int64  `json:"elapsed_s"`
	LastEventID   int64  `json:"last_event_id"`
	Summary       string `json:"summary,omitempty"`
	BlockedReason string `json:"blocked_reason,omitempty"`
	ExitCode      *int   `json:"exit_code,omitempty"`
	ErrorKind     string `json:"error_kind,omitempty"`
	LogPath       string `json:"log_path,omitempty"`
	SessionID     string `json:"session_id,omitempty"`
	WorktreePath  string `json:"worktree_path,omitempty"`
	BranchName    string `json:"branch_name,omitempty"`
	Coordinator   string `json:"coordinator,omitempty"`
}

type waitResult struct {
	TimedOut bool      `json:"timed_out"`
	Jobs     []waitJob `json:"jobs"`
}

func isWaitSettled(state string) bool {
	return store.IsTerminalState(state) || state == store.StateBlocked || state == store.StateAwaitingApproval
}

func cmdWait(e *env, p parsed) error {
	if len(p.pos) < 1 {
		return usagef("usage: wow-gate wait [--timeout <dur>] [--interval <dur>] [--any] <id> [<id>...]")
	}
	ids := make([]string, 0, len(p.pos))
	seen := make(map[string]bool, len(p.pos))
	for _, id := range p.pos {
		if id == "" {
			return usagef("job id cannot be empty")
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	var timeout time.Duration
	if p.has("timeout") {
		d, err := time.ParseDuration(p.str("timeout", ""))
		if err != nil || d < 0 {
			return usagef("invalid --timeout %q: expected non-negative Go duration (e.g. 30s, 5m)", p.str("timeout", ""))
		}
		timeout = d
	}
	interval := 500 * time.Millisecond
	if p.has("interval") {
		d, err := time.ParseDuration(p.str("interval", ""))
		if err != nil || d <= 0 {
			return usagef("invalid --interval %q: expected positive Go duration (e.g. 250ms, 1s)", p.str("interval", ""))
		}
		interval = d
	}
	anyMode := p.bool("any")

	c, _, err := e.client()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(e.ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var cancel context.CancelFunc
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	statuses := make([]*core.StatusResult, len(ids))
	check := func() (bool, error) {
		settledCount := 0
		for i, id := range ids {
			st, err := c.Status(ctx, id)
			if err != nil {
				return false, err
			}
			statuses[i] = st
			if isWaitSettled(st.State) {
				settledCount++
			}
		}
		if anyMode {
			return settledCount > 0, nil
		}
		return settledCount == len(ids), nil
	}

	done, err := check()
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("wait timed out after %s", timeout)
		}
		return err
	}
	if !done {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for !done {
			select {
			case <-ctx.Done():
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					return fmt.Errorf("wait timed out after %s", timeout)
				}
				return ctx.Err()
			case <-ticker.C:
				done, err = check()
				if err != nil {
					if errors.Is(err, context.DeadlineExceeded) {
						return fmt.Errorf("wait timed out after %s", timeout)
					}
					return err
				}
			}
		}
	}

	jobs := make([]waitJob, len(ids))
	var b strings.Builder
	for i, st := range statuses {
		wj := waitJob{
			JobID:         st.JobID,
			State:         st.State,
			Lane:          st.Lane,
			Harness:       st.Harness,
			Model:         st.Model,
			ElapsedS:      st.ElapsedS,
			LastEventID:   st.LastEventID,
			Summary:       st.LastSummary,
			BlockedReason: st.BlockedReason,
			SessionID:     st.SessionID,
			WorktreePath:  st.WorktreePath,
			BranchName:    st.BranchName,
			Coordinator:   st.Coordinator,
		}
		if store.IsTerminalState(st.State) {
			if res, rerr := c.Result(ctx, st.JobID); rerr == nil && res != nil {
				wj.ExitCode = res.ExitCode
				wj.ErrorKind = res.ErrorKind
				wj.LogPath = res.LogPath
				if res.Summary != "" {
					wj.Summary = res.Summary
				}
			}
		}
		jobs[i] = wj
		fmt.Fprintf(&b, "%s  state=%s lane=%s elapsed=%ds", wj.JobID, wj.State, wj.Lane, wj.ElapsedS)
		if wj.ExitCode != nil {
			fmt.Fprintf(&b, " exit_code=%d", *wj.ExitCode)
		}
		if wj.BlockedReason != "" {
			fmt.Fprintf(&b, " blocked=%s", wj.BlockedReason)
		}
		if i+1 < len(statuses) {
			b.WriteByte('\n')
		}
	}
	return e.emit(waitResult{TimedOut: false, Jobs: jobs}, b.String())
}

func cmdDoctor(e *env, p parsed) error {
	cfg, cerr := e.loadConfig()
	res := daemon.RunDoctor(e.ctx, cfg, e.configPath, daemon.DefaultRegistry())
	if cerr != nil && res.ConfigPath == "" {
		res.ConfigPath = e.configPath
	}
	if cerr != nil {
		res.ConfigValid = false
		res.ConfigError = cerr.Error()
	}
	var b strings.Builder
	fmt.Fprintf(&b, "network_free: %v\nconfig_valid: %v\n", res.NetworkFree, res.ConfigValid)
	if res.ConfigError != "" {
		fmt.Fprintf(&b, "config_error: %s\n", res.ConfigError)
	}
	fmt.Fprintf(&b, "state_dir: %s\nsocket: %s\ndb: %s\nlanes: %s\n", res.StateDir, res.SocketPath, res.DBPath, strings.Join(res.Lanes, ", "))
	var tools []string
	for n := range res.Tools {
		tools = append(tools, n)
	}
	sort.Strings(tools)
	for _, n := range tools {
		t := res.Tools[n]
		if t.Available {
			fmt.Fprintf(&b, "tool %s: ok (%s)\n", n, t.Version)
		} else {
			fmt.Fprintf(&b, "tool %s: missing (%s)\n", n, t.Error)
		}
	}
	return e.emit(res, strings.TrimRight(b.String(), "\n"))
}

func cmdDaemon(e *env, p parsed) error {
	if len(p.pos) > 0 {
		return usagef("daemon takes no positional arguments")
	}
	cfg, err := e.loadConfig()
	if err != nil {
		return err
	}
	if p.bool("foreground") {
		srv, err := daemon.NewServer(daemon.ServerOptions{Config: cfg, ConfigPath: e.configPath, Registry: daemon.DefaultRegistry()})
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(e.ctx, syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return srv.Serve(ctx)
	}
	c, err := daemon.EnsureDaemon(e.ctx, daemon.EnsureOptions{SocketPath: cfg.SocketPath, StateDir: cfg.StateDir, ConfigPath: e.configPath, StateDirOverride: e.stateDir})
	if err != nil {
		return err
	}
	r, err := c.Ping(e.ctx)
	if err != nil {
		return err
	}
	return e.emit(r, fmt.Sprintf("daemon running pid=%d socket=%s", r.PID, r.SocketPath))
}

// mcpBackend adapts *daemon.Client to mcp.Backend.
type mcpBackend struct{ *daemon.Client }

func (b mcpBackend) Doctor(ctx context.Context) (any, error) { return b.Client.Doctor(ctx) }

var _ mcp.Backend = mcpBackend{}

func cmdMCP(e *env, p parsed) error {
	if len(p.pos) != 1 || p.pos[0] != "stdio" {
		return usagef("usage: wow-gate mcp stdio")
	}
	c, _, err := e.client()
	if err != nil {
		return err
	}
	return mcp.NewServer(mcpBackend{c}).Serve(e.ctx, e.stdin, e.stdout)
}

func cmdShim(e *env, p parsed) error {
	id := p.str("job-id", "")
	if id == "" {
		return usagef("--job-id is required")
	}
	cfg, err := e.loadConfig()
	if err != nil {
		return err
	}
	return shim.Run(e.ctx, shim.RunOptions{JobID: id, StateDir: cfg.StateDir, Config: cfg, Registry: daemon.DefaultRegistry()})
}
