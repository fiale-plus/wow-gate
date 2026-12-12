package shim

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/fiale-plus/wow-gate/internal/adapter"
	"github.com/fiale-plus/wow-gate/internal/config"
	"github.com/fiale-plus/wow-gate/internal/notify"
	"github.com/fiale-plus/wow-gate/internal/store"
)

// lineResponder is optionally implemented by adapters (e.g. codex) that must
// answer harness stdout lines with additional stdin frames.
type lineResponder interface {
	RespondToLine(line []byte) ([][]byte, error)
}

// RunOptions configures Run.
type RunOptions struct {
	JobID    string
	StateDir string
	Config   *config.Config
	Store    *store.Store // optional; if nil, shim opens Config.DBPath and closes on exit
	Registry *adapter.Registry
}

const (
	maxSummaryLen    = 2000
	defaultGraceSec  = 5
	termWait         = 3 * time.Second
	defaultCooldownS = 60
)

func nowMS() int64 { return time.Now().UnixMilli() }

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	s = s[:n]
	for len(s) > 0 && !validTail(s) {
		s = s[:len(s)-1]
	}
	return s
}

// validTail reports whether s does not end in a partial UTF-8 sequence.
func validTail(s string) bool {
	return strings.ToValidUTF8(s, "\uFFFD") == s
}

// buildOutbox creates outbox rows for a state change; desktop carries summary,
// while cmd is strictly metadata-only ({job_id, state, lane, ts[, coordinator]}).
func buildOutbox(cfg *config.Config, job *store.Job, state, summary string) []store.OutboxItem {
	ts := nowMS()
	var items []store.OutboxItem
	if cfg.Notifications.Desktop {
		if b, err := json.Marshal(notify.Event{JobID: job.ID, State: state, Lane: job.Lane, Coordinator: job.Coordinator, Summary: summary, TS: ts}); err == nil {
			items = append(items, store.OutboxItem{JobID: job.ID, Target: "desktop", PayloadJSON: string(b), NextAttemptAt: ts})
		}
	}
	if strings.TrimSpace(cfg.Notifications.OnEventCmd) != "" && config.MatchesEvent(cfg.Notifications.OnEventEvents, state) {
		if b, err := json.Marshal(notify.Event{JobID: job.ID, State: state, Lane: job.Lane, Coordinator: job.Coordinator, TS: ts}); err == nil {
			items = append(items, store.OutboxItem{JobID: job.ID, Target: "cmd", PayloadJSON: string(b), NextAttemptAt: ts})
		}
	}
	return items
}

var errStdinClosed = errors.New("harness stdin already closed")

// Run executes one job to completion as the shim process.
func Run(ctx context.Context, opts RunOptions) error {
	cfg := opts.Config
	if cfg == nil {
		return errors.New("shim: nil config")
	}
	if opts.Registry == nil {
		return errors.New("shim: nil registry")
	}
	stateDir := opts.StateDir
	for _, d := range []string{"shims", "logs"} {
		if err := os.MkdirAll(stateDir+"/"+d, 0o700); err != nil {
			return fmt.Errorf("shim: mkdir %s: %w", d, err)
		}
	}
	st := opts.Store
	if st == nil {
		var err error
		st, err = store.Open(cfg.DBPath)
		if err != nil {
			return err
		}
		defer st.Close()
	}
	// Persistence must survive shim-context cancellation.
	pctx := context.WithoutCancel(ctx)

	job, err := st.GetJob(ctx, opts.JobID)
	if err != nil {
		return fmt.Errorf("shim: get job: %w", err)
	}

	fail := func(summary string, cause error) error {
		code := -1
		_ = st.FinalizeJob(pctx, store.FinalizeParams{
			JobID: job.ID, State: store.StateFailed, ExitCode: &code, ErrorKind: store.ErrorRuntime,
			Summary: summary, OutboxItems: buildOutbox(cfg, job, store.StateFailed, summary),
		})
		return cause
	}

	ad, ok := opts.Registry.Get(job.Harness)
	if !ok {
		e := fmt.Errorf("shim: unknown harness %q", job.Harness)
		return fail(e.Error(), e)
	}
	lane, ok := cfg.Lanes[job.Lane]
	if !ok {
		lane = config.LaneConfig{Harness: job.Harness}
	}
	env := lane.BuildEnv(os.Environ())
	effectiveDir := job.WorktreePath
	if effectiveDir == "" {
		effectiveDir = job.CWD
	}
	spec := adapter.JobSpec{JobID: job.ID, Prompt: job.Prompt, Model: job.Model, Effort: job.Effort, CWD: effectiveDir, SessionID: job.SessionID, Env: env, ExtraArgs: append([]string(nil), lane.ExtraArgs...)}

	bin, args, extraEnv := ad.BuildCommand(spec)
	cmd := exec.Command(bin, args...)
	cmd.Dir = effectiveDir
	// Lane env is already allow-listed; adapter extras are layered on top so
	// PATH etc. remain available (later entries win).
	cmd.Env = append(append([]string{}, env...), extraEnv...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fail(err.Error(), err)
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		return fail(err.Error(), err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		return fail(err.Error(), err)
	}
	cmd.Stdout, cmd.Stderr = outW, errW
	if err := cmd.Start(); err != nil {
		outR.Close()
		outW.Close()
		errR.Close()
		errW.Close()
		return fail("start failed: "+err.Error(), err)
	}
	outW.Close()
	errW.Close()
	childPGID := cmd.Process.Pid

	exited := make(chan struct{})
	var exitCode int
	go func() {
		_ = cmd.Wait()
		exitCode = cmd.ProcessState.ExitCode() // -1 when killed by signal
		close(exited)
	}()

	killGroup := func(sig syscall.Signal) {
		select {
		case <-exited:
			return
		default:
		}
		_ = syscall.Kill(-childPGID, sig)
	}
	// Ensure nothing is left running on early return.
	defer func() {
		_ = syscall.Kill(-childPGID, syscall.SIGKILL)
	}()

	sockPath := ControlSockPath(stateDir, job.ID)
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		killGroup(syscall.SIGKILL)
		return fail("control socket: "+err.Error(), err)
	}
	defer os.Remove(sockPath)
	defer ln.Close()
	if err := os.Chmod(sockPath, 0o600); err != nil {
		killGroup(syscall.SIGKILL)
		return fail("control socket chmod: "+err.Error(), err)
	}
	if err := st.UpdateShimInfo(pctx, job.ID, os.Getpid(), sockPath); err != nil {
		killGroup(syscall.SIGKILL)
		return fmt.Errorf("shim: update shim info: %w", err)
	}

	logPath := LogPath(stateDir, job.ID)
	logF, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		killGroup(syscall.SIGKILL)
		return fail("open log: "+err.Error(), err)
	}
	defer logF.Close()
	var logMu sync.Mutex

	var stdinMu sync.Mutex
	stdinClosed := false
	writeStdin := func(frame []byte) error {
		if len(frame) == 0 || frame[len(frame)-1] != '\n' {
			frame = append(append([]byte{}, frame...), '\n')
		}
		stdinMu.Lock()
		defer stdinMu.Unlock()
		if stdinClosed {
			return errStdinClosed
		}
		_, err := stdin.Write(frame)
		return err
	}
	closeStdin := func() {
		stdinMu.Lock()
		defer stdinMu.Unlock()
		if !stdinClosed {
			stdinClosed = true
			_ = stdin.Close()
		}
	}

	var cancelled atomic.Bool
	var cancelOnce sync.Once

	// ---- control socket ----
	handle := func(req ControlRequest) ControlResponse {
		switch req.Op {
		case "ping":
			return ControlResponse{OK: true, PID: os.Getpid(), PGID: childPGID}
		case "steer":
			select {
			case <-exited:
				return ControlResponse{Error: "job process has exited"}
			default:
			}
			frame, err := ad.SteerMessage(req.Mode, req.Message)
			if err != nil {
				return ControlResponse{Error: err.Error()}
			}
			if err := writeStdin(frame); err != nil {
				if errors.Is(err, errStdinClosed) {
					return ControlResponse{Error: errStdinClosed.Error()}
				}
				return ControlResponse{Error: "write stdin: " + err.Error()}
			}
			mode := req.Mode
			if mode == "" {
				mode = "steer"
			}
			pl, _ := json.Marshal(map[string]string{"mode": mode, "message": req.Message})
			if _, err := st.AppendEvent(pctx, store.Event{JobID: job.ID, TS: nowMS(), Kind: "steer", PayloadJSON: string(pl)}, "", true); err != nil {
				return ControlResponse{Error: "record steer: " + err.Error()}
			}
			return ControlResponse{OK: true}
		case "cancel":
			select {
			case <-exited:
				return ControlResponse{Error: "job process has exited"}
			default:
			}
			cancelOnce.Do(func() {
				cancelled.Store(true)
				grace := time.Duration(req.GraceSec) * time.Second
				if req.GraceSec <= 0 {
					grace = defaultGraceSec * time.Second
				}
				sent := false
				if frame, err := ad.AbortMessage(); err == nil && frame != nil {
					sent = writeStdin(frame) == nil
				}
				if !sent {
					killGroup(syscall.SIGINT)
				}
				go func() {
					select {
					case <-exited:
						return
					case <-time.After(grace):
					}
					killGroup(syscall.SIGTERM)
					select {
					case <-exited:
						return
					case <-time.After(termWait):
					}
					killGroup(syscall.SIGKILL)
				}()
			})
			return ControlResponse{OK: true}
		default:
			return ControlResponse{Error: fmt.Sprintf("unknown op %q", req.Op)}
		}
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(10 * time.Second))
				line, err := bufio.NewReader(io.LimitReader(c, 4<<20)).ReadBytes('\n')
				if err != nil && len(line) == 0 {
					return
				}
				var req ControlRequest
				var resp ControlResponse
				if err := json.Unmarshal(line, &req); err != nil {
					resp = ControlResponse{Error: "bad request: " + err.Error()}
				} else {
					resp = handle(req)
				}
				b, _ := json.Marshal(resp)
				_, _ = c.Write(append(b, '\n'))
			}(conn)
		}
	}()

	// ---- init frames ----
	initFrames, err := ad.InitMessages(spec)
	if err != nil {
		killGroup(syscall.SIGKILL)
		<-exited
		return fail("init messages: "+err.Error(), err)
	}
	for _, f := range initFrames {
		if err := writeStdin(f); err != nil {
			break // child may have exited already; handled via exit code
		}
	}

	// ---- stream output ----
	var mu sync.Mutex
	var (
		sessionID  string
		lastSumm   string
		sawQuota   bool
		retryAfter int
		urls       []adapter.ExtractedURL
		seenURL    = map[string]bool{}
	)
	record := func(ev adapter.NormalizedEvent) {
		mu.Lock()
		if ev.SessionID != "" {
			sessionID = ev.SessionID
		}
		if ev.Kind == "assistant" && strings.TrimSpace(ev.Text) != "" {
			lastSumm = truncate(ev.Text, maxSummaryLen)
		}
		for _, u := range ev.URLs {
			if (u.Kind == "pr_url" || u.Kind == "ci_url") && !seenURL[u.Kind+"\x00"+u.URI] {
				seenURL[u.Kind+"\x00"+u.URI] = true
				urls = append(urls, u)
			}
		}
		if ev.IsQuotaError {
			sawQuota = true
			if ev.QuotaRetryAfterSec > retryAfter {
				retryAfter = ev.QuotaRetryAfterSec
			}
		}
		mu.Unlock()
		pl, _ := json.Marshal(ev)
		_, _ = st.AppendEvent(pctx, store.Event{JobID: job.ID, TS: nowMS(), Kind: ev.Kind, PayloadJSON: string(pl)}, ev.SessionID, true)
	}
	tee := func(line []byte) {
		logMu.Lock()
		_, _ = logF.Write(append(append([]byte{}, line...), '\n'))
		logMu.Unlock()
	}
	pump := func(r io.Reader, onLine func([]byte)) {
		br := bufio.NewReaderSize(r, 1<<20)
		for {
			line, err := br.ReadBytes('\n')
			if len(line) > 0 {
				line = bytes.TrimRight(line, "\r\n")
				tee(line)
				onLine(line)
			}
			if err != nil {
				return
			}
		}
	}
	lr, _ := ad.(lineResponder)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		pump(outR, func(line []byte) {
			evs, _ := ad.ParseLine(line)
			for _, ev := range evs {
				record(ev)
				if ev.TurnComplete {
					closeStdin()
				}
			}
			if lr != nil {
				frames, err := lr.RespondToLine(line)
				if err == nil {
					for _, f := range frames {
						_ = writeStdin(f)
					}
				}
			}
		})
	}()
	go func() {
		defer wg.Done()
		pump(errR, func(line []byte) {
			text := string(line)
			if strings.TrimSpace(text) == "" {
				return
			}
			ev := adapter.NormalizedEvent{Kind: "stderr", Text: text}
			if adapter.IsQuotaText(text) {
				ev.Kind, ev.IsQuotaError = "quota", true
			}
			record(ev)
		})
	}()

	<-exited
	drained := make(chan struct{})
	go func() { wg.Wait(); close(drained) }()
	select {
	case <-drained:
	case <-time.After(2 * time.Second):
		// Descendants still hold the pipes; kill the group and force EOF.
		_ = syscall.Kill(-childPGID, syscall.SIGKILL)
		outR.Close()
		errR.Close()
		<-drained
	}
	outR.Close()
	errR.Close()
	code := exitCode

	// ---- artifacts ----
	var arts []store.Artifact
	arts = append(arts, store.Artifact{JobID: job.ID, Kind: "log", URI: logPath})
	if ds := gitDiffStat(effectiveDir); ds != "" {
		arts = append(arts, store.Artifact{JobID: job.ID, Kind: "diff_stat", URI: ds, Label: "git diff --stat HEAD"})
	}
	mu.Lock()
	for _, u := range urls {
		arts = append(arts, store.Artifact{JobID: job.ID, Kind: u.Kind, URI: u.URI, Label: u.Label})
	}
	summary, sid, quota, retry := lastSumm, sessionID, sawQuota, retryAfter
	mu.Unlock()

	final := func(state, errKind string, outbox []store.OutboxItem) error {
		return st.FinalizeJob(pctx, store.FinalizeParams{
			JobID: job.ID, State: state, ExitCode: &code, ErrorKind: errKind,
			Summary: summary, SessionID: sid, Artifacts: arts, OutboxItems: outbox,
		})
	}

	switch {
	case cancelled.Load():
		return final(store.StateCancelled, store.ErrorCancelled, buildOutbox(cfg, job, "cancelled", summary))
	case quota:
		cool := retry
		if cool <= 0 {
			cool = defaultCooldownS
		}
		until := time.Now().Add(time.Duration(cool) * time.Second).UnixMilli()
		_ = st.SetLaneCooldown(pctx, job.Lane, until, "quota_exhausted")
		fbName := job.FallbackLane
		if fbName == "" {
			fbName = lane.FallbackLane
		}
		if fbCfg, ok := cfg.Lanes[fbName]; ok && fbName != "" && !job.FallbackUsed {
			okFB, err := st.FallbackJob(pctx, job.ID, fbName, fbCfg.Harness, fbCfg.Model, fbCfg.Effort, buildOutbox(cfg, job, "quota_exhausted", summary))
			if err != nil {
				return err
			}
			if okFB {
				return st.AddArtifacts(pctx, arts)
			}
		}
		out := append(buildOutbox(cfg, job, "failed", summary), buildOutbox(cfg, job, "quota_exhausted", summary)...)
		return final(store.StateFailed, store.ErrorQuota, out)
	case code == 0:
		return final(store.StateDone, store.ErrorNone, buildOutbox(cfg, job, "done", summary))
	default:
		return final(store.StateFailed, store.ErrorRuntime, buildOutbox(cfg, job, "failed", summary))
	}
}

func gitDiffStat(dir string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	chk := exec.CommandContext(ctx, "git", "-C", dir, "rev-parse", "--is-inside-work-tree")
	if out, err := chk.Output(); err != nil || strings.TrimSpace(string(out)) != "true" {
		return ""
	}
	out, err := exec.CommandContext(ctx, "git", "-C", dir, "diff", "--stat", "HEAD").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// SpawnDetached starts "<exe> _shim ..." in its own session and waits until
// its control socket answers ping.
func SpawnDetached(ctx context.Context, exePath, jobID, stateDir, configPath string) (pid int, sockPath string, err error) {
	for _, d := range []string{"shims", "logs"} {
		if err := os.MkdirAll(stateDir+"/"+d, 0o700); err != nil {
			return 0, "", err
		}
	}
	args := []string{"_shim", "--job-id", jobID}
	if stateDir != "" {
		args = append(args, "--state-dir", stateDir)
	}
	if configPath != "" {
		args = append(args, "--config", configPath)
	}
	cmd := exec.Command(exePath, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		return 0, "", err
	}
	defer devNull.Close()
	cmd.Stdin, cmd.Stdout = devNull, devNull
	errF, err := os.OpenFile(stateDir+"/logs/"+jobID+".shim.err", os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return 0, "", err
	}
	defer errF.Close()
	cmd.Stderr = errF
	if err := cmd.Start(); err != nil {
		return 0, "", err
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	sockPath = ControlSockPath(stateDir, jobID)
	deadline := time.Now().Add(5 * time.Second)
	for {
		pctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		_, _, perr := Ping(pctx, sockPath)
		cancel()
		if perr == nil {
			return cmd.Process.Pid, sockPath, nil
		}
		select {
		case werr := <-exited:
			if werr == nil {
				// Fast job completed and finalized cleanly before our first ping.
				return cmd.Process.Pid, sockPath, nil
			}
			return 0, "", fmt.Errorf("shim exited before control socket was ready (%v; see %s.shim.err)", werr, jobID)
		case <-ctx.Done():
			return 0, "", ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return 0, "", fmt.Errorf("shim control socket not ready within 5s: %v", perr)
		}
	}
}
