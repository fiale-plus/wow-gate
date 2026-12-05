package core

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/fiale-plus/wow-gate/internal/config"
	"github.com/fiale-plus/wow-gate/internal/notify"
	"github.com/fiale-plus/wow-gate/internal/store"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type fakeShim struct{ started []string }

func (s *fakeShim) Spawn(_ context.Context, j store.Job) (int, string, error) {
	s.started = append(s.started, j.ID)
	return 1, j.ID, nil
}
func (s *fakeShim) Ping(_ context.Context, sock string) (int, int, error) {
	if sock == "dead" {
		return 0, 0, errors.New("dead")
	}
	return 1, 1, nil
}
func (s *fakeShim) Steer(context.Context, string, string, string) error { return nil }
func (s *fakeShim) Cancel(context.Context, string, int) error           { return nil }
func TestWorktree(t *testing.T) {
	ctx := context.Background()
	repo := t.TempDir()
	run := func(dir string, args ...string) {
		t.Helper()
		c := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if b, e := c.CombinedOutput(); e != nil {
			t.Fatalf("git: %v %s", e, b)
		}
	}
	run(repo, "init")
	run(repo, "config", "user.email", "test@example.com")
	run(repo, "config", "user.name", "test")
	run(repo, "commit", "--allow-empty", "-m", "initial")
	w := NewWorktreeManager()
	p, b, e := w.Create(ctx, repo, t.TempDir(), "one", "")
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(p, "file"), []byte("x"), 0600); e != nil {
		t.Fatal(e)
	}
	if e = w.Clean(ctx, repo, p, b, false); e == nil || !strings.Contains(e.Error(), "dirty") {
		t.Fatal(e)
	}
	run(p, "add", "file")
	run(p, "commit", "-m", "change")
	if e = w.Clean(ctx, repo, p, b, false); e == nil || !strings.Contains(e.Error(), "unmerged") {
		t.Fatal(e)
	}
	if e = w.Clean(ctx, repo, p, b, true); e != nil {
		t.Fatal(e)
	}
	p, b, e = w.Create(ctx, repo, t.TempDir(), "two", "")
	if e != nil {
		t.Fatal(e)
	}
	if e = w.Clean(ctx, repo, p, b, false); e != nil {
		t.Fatal(e)
	}
}
func TestEngine(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cfg := config.DefaultConfig(t.TempDir())
	cfg.Lanes["a"] = config.LaneConfig{Harness: "mock", Concurrency: 1}
	cfg.Lanes["b"] = config.LaneConfig{Harness: "mock", Concurrency: 1}
	cfg.Lanes["approval"] = config.LaneConfig{Harness: "mock", Concurrency: 1, RequireApproval: true}
	cfg.IdleTimeout = config.Duration(time.Nanosecond)
	s := &fakeShim{}
	e := NewEngine(EngineOptions{Config: cfg, Store: st, Shims: s})
	submit := func(r SubmitRequest) *SubmitResult {
		t.Helper()
		v, err := e.Submit(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	low := submit(SubmitRequest{Lane: "a", Priority: 1, ClientJobID: "id"})
	high := submit(SubmitRequest{Lane: "a", Priority: 5})
	submit(SubmitRequest{Lane: "b", Priority: 10})
	if err = st.SetLaneCooldown(ctx, "b", time.Now().Add(time.Hour).UnixMilli(), "test"); err != nil {
		t.Fatal(err)
	}
	again := submit(SubmitRequest{Lane: "a", ClientJobID: "id"})
	if !again.Deduplicated || again.JobID != low.JobID {
		t.Fatal(again)
	}
	n, err := e.DispatchOnce(ctx)
	if err != nil || n != 1 || s.started[0] != high.JobID {
		t.Fatalf("%d %v %v", n, err, s.started)
	}
	if _, err = e.Steer(ctx, high.JobID, "steer", "hello"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	blocked, err := e.CheckStallsOnce(ctx)
	if err != nil || len(blocked) != 1 {
		t.Fatalf("%v %v", blocked, err)
	}
	j, _ := st.GetJob(ctx, high.JobID)
	if j.BlockedReason != "idle_timeout" {
		t.Fatal(j)
	}
	if _, err = e.Cancel(ctx, high.JobID, ""); err != nil {
		t.Fatal(err)
	}
	a := submit(SubmitRequest{Lane: "approval"})
	if a.State != store.StateAwaitingApproval {
		t.Fatal(a)
	}
	if x, err := e.Approve(ctx, a.JobID, "approve", ""); err != nil || x.State != store.StateQueued {
		t.Fatal(x, err)
	}
	a = submit(SubmitRequest{Lane: "approval"})
	if x, err := e.Approve(ctx, a.JobID, "reject", ""); err != nil || x.State != store.StateCancelled {
		t.Fatal(x, err)
	}
}

func TestSubmitCoordinator(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cfg := config.DefaultConfig(t.TempDir())
	cfg.Lanes["a"] = config.LaneConfig{Harness: "mock", Concurrency: 1}
	cfg.Notifications.OnEventCmd = "true"
	e := NewEngine(EngineOptions{Config: cfg, Store: st, Shims: &fakeShim{}})
	if _, err := e.Submit(ctx, SubmitRequest{Lane: "a", Coordinator: "bad id!"}); err == nil {
		t.Fatal("expected invalid coordinator error")
	}
	r, err := e.Submit(ctx, SubmitRequest{Lane: "a", Coordinator: " coord-1 "})
	if err != nil {
		t.Fatal(err)
	}
	s, err := e.Status(ctx, r.JobID)
	if err != nil || s.Coordinator != "coord-1" {
		t.Fatalf("%+v %v", s, err)
	}
	res, err := e.Result(ctx, r.JobID)
	if err != nil || res.Coordinator != "coord-1" {
		t.Fatalf("%+v %v", res, err)
	}
	items, err := st.ListPendingOutbox(ctx, time.Now().Add(time.Hour).UnixMilli(), 10)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, it := range items {
		if it.Target == "cmd" {
			found = true
			var ev notify.Event
			if err := json.Unmarshal([]byte(it.PayloadJSON), &ev); err != nil || ev.Coordinator != "coord-1" {
				t.Fatalf("payload %s %v", it.PayloadJSON, err)
			}
		}
	}
	if !found {
		t.Fatal("no cmd outbox item")
	}
}
func TestPayload(t *testing.T) {
	cfg := config.DefaultConfig("")
	cfg.Notifications.Desktop = true
	cfg.Notifications.OnEventCmd = "echo"
	cfg.Notifications.OnEventEvents = []string{"done"}
	items := BuildOutboxItems(cfg, "id", "done", "lane", "coord", "sum", time.Now().UnixMilli())
	if len(items) != 2 || items[0].Target != "desktop" || items[1].Target != "cmd" {
		t.Fatal(items)
	}
	for _, it := range items {
		var ev notify.Event
		if err := json.Unmarshal([]byte(it.PayloadJSON), &ev); err != nil || ev.JobID != "id" || ev.Coordinator != "coord" || ev.Lane != "lane" || ev.State != "done" {
			t.Fatalf("%s %+v %v", it.Target, ev, err)
		}
		if it.Target == "desktop" && ev.Summary != "sum" {
			t.Fatalf("desktop summary: %+v", ev)
		}
		if it.Target == "cmd" && ev.Summary != "" {
			t.Fatalf("cmd must be metadata-only without summary: %+v", ev)
		}
	}
	items = BuildOutboxItems(cfg, "id", "failed", "lane", "coord", "sum", 1)
	if len(items) != 1 || items[0].Target != "desktop" {
		t.Fatalf("filter: %v", items)
	}
	cfg.Notifications.Desktop = false
	if items = BuildOutboxItems(cfg, "id", "failed", "lane", "coord", "sum", 1); len(items) != 0 {
		t.Fatalf("filter: %v", items)
	}
}

func TestOutbox(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cfg := config.DefaultConfig("")
	cfg.Notifications = config.NotificationsConfig{Desktop: true, OnEventCmd: "true"}
	j := store.Job{ID: "job", Lane: "a", Harness: "mock"}
	_, _, err = st.SubmitJob(ctx, j, BuildOutboxItems(cfg, j.ID, "queued", j.Lane, "", "summary", time.Now().UnixMilli()))
	if err != nil {
		t.Fatal(err)
	}
	desktopCalls, cmdCalls := 0, 0
	failCmd := true
	n := notify.New(notify.Config{Desktop: true, OnEventCmd: "true"}).WithGOOS("linux").WithExec(func(_ context.Context, name string, _ []string, _ []string, _ []byte) error {
		if name == "true" || strings.HasSuffix(name, "sh") {
			cmdCalls++
			if failCmd {
				return errors.New("failed")
			}
			return nil
		}
		desktopCalls++
		return nil
	})
	worker := NewOutboxWorker(st, cfg, n)
	if got := worker.ProcessOnce(ctx); got != 1 || desktopCalls != 1 || cmdCalls != 1 {
		t.Fatalf("delivered %d desktop %d cmd %d", got, desktopCalls, cmdCalls)
	}
	items, err := st.ListPendingOutbox(ctx, time.Now().Add(time.Hour).UnixMilli(), 10)
	if err != nil || len(items) != 1 || items[0].Target != "cmd" || items[0].Attempts != 1 {
		t.Fatalf("%v %v", items, err)
	}
	now := time.Now().UnixMilli()
	if d := notify.BackoffDuration(1).Milliseconds(); items[0].NextAttemptAt < now+d-2000 || items[0].NextAttemptAt > now+d+2000 {
		t.Fatalf("next %d now %d backoff %d", items[0].NextAttemptAt, now, d)
	}
	if got := worker.ProcessOnce(ctx); got != 0 || cmdCalls != 1 {
		t.Fatalf("retried too early: %d %d", got, cmdCalls)
	}
	if err = st.MarkOutboxRetry(ctx, items[0].ID, 1, 0, ""); err != nil {
		t.Fatal(err)
	}
	failCmd = false
	if got := worker.ProcessOnce(ctx); got != 1 || cmdCalls != 2 {
		t.Fatalf("delivered %d cmd %d", got, cmdCalls)
	}
	if items, _ = st.ListPendingOutbox(ctx, time.Now().Add(time.Hour).UnixMilli(), 10); len(items) != 0 {
		t.Fatalf("still pending: %v", items)
	}
}
func TestReconcile(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for _, id := range []string{"alive", "dead"} {
		_, _, err = st.SubmitJob(ctx, store.Job{ID: id, Lane: "a", Harness: "mock"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = st.TransitionToRunning(ctx, id, 1, id, "", "", nil); err != nil {
			t.Fatal(err)
		}
		if _, err = st.AppendEvent(ctx, store.Event{JobID: id, Kind: "session", PayloadJSON: "{}"}, "session-"+id, false); err != nil {
			t.Fatal(err)
		}
	}
	e := NewEngine(EngineOptions{Config: config.DefaultConfig(""), Store: st, Shims: &fakeShim{}})
	alive, dead, err := e.ReconcileStartup(ctx)
	if err != nil || len(alive) != 1 || alive[0] != "alive" || len(dead) != 1 || dead[0] != "dead" {
		t.Fatal(alive, dead, err)
	}
	j, err := st.GetJob(ctx, "dead")
	if err != nil || j.State != store.StateInterrupted || j.SessionID != "session-dead" {
		t.Fatal(j, err)
	}
}

func TestWorktreeLifecycleAndFallback(t *testing.T) {
	ctx := context.Background()
	repo := t.TempDir()
	run := func(dir string, args ...string) {
		t.Helper()
		if out, err := exec.Command("git", append([]string{"-C", dir}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("git: %v: %s", err, out)
		}
	}
	run(repo, "init")
	run(repo, "config", "user.email", "test@example.com")
	run(repo, "config", "user.name", "test")
	run(repo, "commit", "--allow-empty", "-m", "initial")
	st, err := store.Open(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cfg := config.DefaultConfig(t.TempDir())
	cfg.Lanes["a"] = config.LaneConfig{Harness: "mock", Concurrency: 1}
	cfg.Lanes["approval"] = config.LaneConfig{Harness: "mock", Concurrency: 1, RequireApproval: true}
	e := NewEngine(EngineOptions{Config: cfg, Store: st, Shims: &fakeShim{}})
	for _, lane := range []string{"a", "approval"} {
		j, err := e.Submit(ctx, SubmitRequest{Lane: lane, CWD: repo, WorktreeMode: "auto"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.Clean(ctx, j.JobID, true); err == nil || err.Error() != "cannot clean worktree for non-terminal job" {
			t.Fatalf("clean %s: %v", lane, err)
		}
		if lane == "approval" {
			if _, err := e.Cancel(ctx, j.JobID, ""); err != nil {
				t.Fatal(err)
			}
			if _, err := e.Clean(ctx, j.JobID, true); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if n, err := e.DispatchOnce(ctx); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		if ok, err := st.FallbackJob(ctx, j.JobID, "a", "mock", "", "", nil); err != nil || !ok {
			t.Fatal(ok, err)
		}
		if n, err := e.DispatchOnce(ctx); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		arts, err := st.GetArtifacts(ctx, j.JobID)
		if err != nil || len(arts) != 2 {
			t.Fatal(arts, err)
		}
		counts := map[string]int{}
		for _, a := range arts {
			counts[a.Kind]++
		}
		if counts["worktree"] != 1 || counts["branch"] != 1 {
			t.Fatal(counts)
		}
		run(j.WorktreePath, "commit", "--allow-empty", "-m", "change")
		if _, err := e.Cancel(ctx, j.JobID, ""); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Clean(ctx, j.JobID, false); err == nil || !strings.Contains(err.Error(), "unmerged") {
			t.Fatal(err)
		}
		run(repo, "merge", j.BranchName)
		if _, err := e.Clean(ctx, j.JobID, false); err != nil {
			t.Fatal(err)
		}
	}
}
