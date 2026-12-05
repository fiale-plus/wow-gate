package shim

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/fiale-plus/wow-gate/internal/adapter"
	"github.com/fiale-plus/wow-gate/internal/config"
	"github.com/fiale-plus/wow-gate/internal/store"
)

type env struct {
	st       *store.Store
	cfg      *config.Config
	stateDir string
	reg      *adapter.Registry
}

func newEnv(t *testing.T) *env {
	t.Helper()
	// Short path: unix socket paths are limited to ~104 bytes on macOS.
	dir, err := os.MkdirTemp("/tmp", "wg")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	cfg := config.DefaultConfig(dir)
	cfg.Lanes["a"] = config.LaneConfig{Harness: "mock", FallbackLane: "b", Concurrency: 1}
	cfg.Lanes["b"] = config.LaneConfig{Harness: "mock", Model: "m2", Concurrency: 1}
	st, err := store.Open(cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	reg := adapter.NewRegistry()
	reg.Register(adapter.NewMockAdapter())
	return &env{st: st, cfg: cfg, stateDir: dir, reg: reg}
}

func (e *env) submit(t *testing.T, prompt, cwd string) *store.Job {
	t.Helper()
	if cwd == "" {
		cwd = t.TempDir()
	}
	j, _, err := e.st.SubmitJob(context.Background(), store.Job{Lane: "a", Harness: "mock", CWD: cwd, Prompt: prompt}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.st.TransitionToRunning(context.Background(), j.ID, 0, "", "", "", nil); err != nil {
		t.Fatal(err)
	}
	return j
}

func (e *env) runAsync(id string) chan error {
	ch := make(chan error, 1)
	go func() {
		ch <- Run(context.Background(), RunOptions{JobID: id, StateDir: e.stateDir, Config: e.cfg, Store: e.st, Registry: e.reg})
	}()
	return ch
}

func (e *env) wait(t *testing.T, ch chan error) {
	t.Helper()
	select {
	case err := <-ch:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Run timed out")
	}
}

func (e *env) waitSock(t *testing.T, id string) (string, int, int) {
	t.Helper()
	sock := ControlSockPath(e.stateDir, id)
	deadline := time.Now().Add(10 * time.Second)
	for {
		pid, pgid, err := Ping(context.Background(), sock)
		if err == nil {
			return sock, pid, pgid
		}
		if time.Now().After(deadline) {
			t.Fatalf("ping never succeeded: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (e *env) kinds(t *testing.T, id string) map[string]int {
	t.Helper()
	evs, _, _, err := e.st.ListEvents(context.Background(), id, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]int{}
	for _, ev := range evs {
		m[ev.Kind]++
	}
	return m
}

func git(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

func TestNormalCompletion(t *testing.T) {
	e := newEnv(t)
	repo := t.TempDir()
	git(t, repo, "init", "-q")
	git(t, repo, "config", "user.email", "t@example.com")
	git(t, repo, "config", "user.name", "t")
	f := filepath.Join(repo, "f.txt")
	os.WriteFile(f, []byte("one\n"), 0o644)
	git(t, repo, "add", ".")
	git(t, repo, "commit", "-q", "-m", "init")
	os.WriteFile(f, []byte("one\ntwo\n"), 0o644)

	j := e.submit(t, "do it https://github.com/o/r/pull/7", repo)
	e.wait(t, e.runAsync(j.ID))

	got, err := e.st.GetJob(context.Background(), j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != store.StateDone || got.ErrorKind != store.ErrorNone || got.ExitCode == nil || *got.ExitCode != 0 {
		t.Fatalf("unexpected job: %+v", got)
	}
	if !strings.HasPrefix(got.SessionID, "mock-sess-") {
		t.Fatalf("session id = %q", got.SessionID)
	}
	if got.Summary == "" {
		t.Fatal("empty summary")
	}
	raw, err := os.ReadFile(LogPath(e.stateDir, j.ID))
	if err != nil || !strings.Contains(string(raw), `"type":"session"`) {
		t.Fatalf("log: %v %q", err, raw)
	}
	if k := e.kinds(t, j.ID); k["assistant"] == 0 || k["session"] == 0 {
		t.Fatalf("events: %v", k)
	}
	arts, _ := e.st.GetArtifacts(context.Background(), j.ID)
	have := map[string]string{}
	for _, a := range arts {
		have[a.Kind] = a.URI
	}
	if have["log"] != LogPath(e.stateDir, j.ID) {
		t.Fatalf("artifacts: %v", have)
	}
	if !strings.Contains(have["diff_stat"], "f.txt") {
		t.Fatalf("diff_stat: %v", have)
	}
	if have["pr_url"] != "https://github.com/o/r/pull/7" {
		t.Fatalf("pr_url: %v", have)
	}
	if _, err := os.Stat(ControlSockPath(e.stateDir, j.ID)); !os.IsNotExist(err) {
		t.Fatalf("sock not cleaned: %v", err)
	}
	items, _ := e.st.ListPendingOutbox(context.Background(), time.Now().UnixMilli()+1000, 10)
	_ = items // no notification targets configured; outbox may be empty
}

func TestBuildOutboxCoordinator(t *testing.T) {
	cfg := config.DefaultConfig("")
	cfg.Notifications.Desktop = true
	cfg.Notifications.OnEventCmd = "echo hi"
	cfg.Notifications.OnEventEvents = []string{"done"}
	items := buildOutbox(cfg, &store.Job{ID: "j1", Lane: "a", Coordinator: "coord-1"}, "done", "summary")
	if len(items) != 2 {
		t.Fatalf("items=%v", items)
	}
	for _, it := range items {
		var m map[string]any
		if err := json.Unmarshal([]byte(it.PayloadJSON), &m); err != nil {
			t.Fatal(err)
		}
		if m["coordinator"] != "coord-1" || m["job_id"] != "j1" || m["state"] != "done" || m["lane"] != "a" {
			t.Fatalf("%s: %v", it.Target, m)
		}
		if it.Target == "desktop" && m["summary"] != "summary" {
			t.Fatalf("desktop summary: %v", m)
		}
		if it.Target == "cmd" {
			if _, ok := m["summary"]; ok {
				t.Fatalf("cmd must omit summary: %v", m)
			}
		}
	}
	items = buildOutbox(cfg, &store.Job{ID: "j1", Lane: "a"}, "failed", "x")
	if len(items) != 1 || items[0].Target != "desktop" {
		t.Fatalf("filtered items=%v", items)
	}
}

func TestSteer(t *testing.T) {
	e := newEnv(t)
	j := e.submit(t, "MOCK_WAIT_STEER MOCK_EXIT_ON_STEER", "")
	ch := e.runAsync(j.ID)
	sock, pid, pgid := e.waitSock(t, j.ID)
	if pid != os.Getpid() || pgid <= 0 || pgid == pid {
		t.Fatalf("ping pid=%d pgid=%d", pid, pgid)
	}
	if err := Steer(context.Background(), sock, "steer", "go left"); err != nil {
		t.Fatal(err)
	}
	e.wait(t, ch)
	got, _ := e.st.GetJob(context.Background(), j.ID)
	if got.State != store.StateDone {
		t.Fatalf("state = %s", got.State)
	}
	k := e.kinds(t, j.ID)
	if k["steer"] != 1 || k["assistant"] == 0 {
		t.Fatalf("events: %v", k)
	}
}

func cancelCase(t *testing.T, prompt string, grace int) {
	e := newEnv(t)
	j := e.submit(t, prompt, "")
	ch := e.runAsync(j.ID)
	sock, _, pgid := e.waitSock(t, j.ID)
	time.Sleep(300 * time.Millisecond) // let the child reach its main loop
	start := time.Now()
	if err := Cancel(context.Background(), sock, grace); err != nil {
		t.Fatal(err)
	}
	e.wait(t, ch)
	if d := time.Since(start); d > 15*time.Second {
		t.Fatalf("cancel too slow: %v", d)
	}
	got, _ := e.st.GetJob(context.Background(), j.ID)
	if got.State != store.StateCancelled || got.ErrorKind != store.ErrorCancelled {
		t.Fatalf("job: %+v", got)
	}
	if err := syscall.Kill(-pgid, 0); err != syscall.ESRCH {
		t.Fatalf("process group %d still alive: %v", pgid, err)
	}
	if _, err := os.Stat(ControlSockPath(e.stateDir, j.ID)); !os.IsNotExist(err) {
		t.Fatalf("sock not cleaned: %v", err)
	}
}

func TestCancelNative(t *testing.T) { cancelCase(t, "MOCK_WAIT_STEER", 5) }

func TestCancelForcedPGID(t *testing.T) { cancelCase(t, "MOCK_IGNORE_ABORT", 1) }

func TestQuotaFallbackThenFail(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	j := e.submit(t, "MOCK_QUOTA", "")
	e.wait(t, e.runAsync(j.ID))

	got, _ := e.st.GetJob(ctx, j.ID)
	if got.State != store.StateQueued || got.Lane != "b" || !got.FallbackUsed {
		t.Fatalf("after first quota: %+v", got)
	}
	if !strings.HasPrefix(got.SessionID, "mock-sess-") {
		t.Fatalf("session not preserved: %q", got.SessionID)
	}
	ls, err := e.st.GetLaneState(ctx, "a")
	if err != nil || ls.CooldownUntil <= time.Now().UnixMilli() || ls.Reason != "quota_exhausted" {
		t.Fatalf("cooldown: %+v %v", ls, err)
	}

	if err := e.st.TransitionToRunning(ctx, j.ID, 0, "", "", "", nil); err != nil {
		t.Fatal(err)
	}
	e.wait(t, e.runAsync(j.ID))
	got, _ = e.st.GetJob(ctx, j.ID)
	if got.State != store.StateFailed || got.ErrorKind != store.ErrorQuota {
		t.Fatalf("after second quota: %+v", got)
	}
}

// persistAdapter runs a child that emits a turn-complete line and then blocks
// reading stdin until EOF, like persistent stdio harnesses.
type persistAdapter struct{}

func (persistAdapter) Name() string                                { return "persist" }
func (persistAdapter) CheckBinary(context.Context) (string, error) { return "1", nil }
func (persistAdapter) BuildCommand(adapter.JobSpec) (string, []string, []string) {
	return "/bin/sh", []string{"-c", "echo DONE; cat >/dev/null"}, nil
}
func (persistAdapter) InitMessages(adapter.JobSpec) ([][]byte, error) { return nil, nil }
func (persistAdapter) SteerMessage(mode, text string) ([]byte, error) { return []byte(text), nil }
func (persistAdapter) AbortMessage() ([]byte, error)                  { return nil, nil }
func (persistAdapter) ParseLine(line []byte) ([]adapter.NormalizedEvent, error) {
	return []adapter.NormalizedEvent{{Kind: "assistant", Text: "all finished", TurnComplete: true}}, nil
}

func TestTurnCompleteClosesStdin(t *testing.T) {
	e := newEnv(t)
	e.reg.Register(persistAdapter{})
	e.cfg.Notifications.Desktop = true
	e.cfg.Notifications.OnEventCmd = "true"
	e.cfg.Notifications.OnEventEvents = []string{"done"}
	ctx := context.Background()
	j, _, err := e.st.SubmitJob(ctx, store.Job{Lane: "a", Harness: "persist", CWD: t.TempDir(), Prompt: "p"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.st.TransitionToRunning(ctx, j.ID, 0, "", "", "", nil); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	ch := e.runAsync(j.ID)
	select {
	case err := <-ch:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run hung; stdin not closed on turn completion")
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("too slow: %v", d)
	}
	got, _ := e.st.GetJob(ctx, j.ID)
	if got.State != store.StateDone {
		t.Fatalf("state = %s", got.State)
	}
	items, err := e.st.ListPendingOutbox(ctx, time.Now().UnixMilli()+1000, 10)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, it := range items {
		var m map[string]any
		if err := json.Unmarshal([]byte(it.PayloadJSON), &m); err != nil {
			t.Fatal(err)
		}
		seen[it.Target] = true
		if it.Target == "desktop" {
			if m["summary"] != "all finished" {
				t.Fatalf("%s summary missing: %v", it.Target, m)
			}
		}
		if it.Target == "cmd" {
			if _, ok := m["summary"]; ok {
				t.Fatalf("cmd must omit summary: %v", m)
			}
		}
	}
	for _, want := range []string{"desktop", "cmd"} {
		if !seen[want] {
			t.Fatalf("missing outbox %s: %v", want, seen)
		}
	}
}
