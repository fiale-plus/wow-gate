package daemon

import (
	"context"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/fiale-plus/wow-gate/internal/adapter"
	"github.com/fiale-plus/wow-gate/internal/config"
	"github.com/fiale-plus/wow-gate/internal/core"
	"github.com/fiale-plus/wow-gate/internal/shim"
	"github.com/fiale-plus/wow-gate/internal/store"
)

const (
	waitSteer = "MOCK_WAIT_STEER MOCK_EXIT_ON_STEER"
	longWait  = 15 * time.Second
)

// TestMain lets the test binary act as the daemon executable for EnsureDaemon.
func TestMain(m *testing.M) {
	if os.Getenv("WG_DAEMON_HELPER") == "1" && len(os.Args) > 1 && os.Args[1] == "daemon" {
		stateDir := ""
		for i, a := range os.Args {
			if a == "--state-dir" && i+1 < len(os.Args) {
				stateDir = os.Args[i+1]
			}
		}
		srv, err := NewServer(ServerOptions{Config: config.DefaultConfig(stateDir)})
		if err != nil {
			os.Stderr.WriteString(err.Error() + "\n")
			os.Exit(1)
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
		defer stop()
		if err := srv.Serve(ctx); err != nil {
			os.Stderr.WriteString(err.Error() + "\n")
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// inprocShims runs shim.Run in goroutines with real control sockets and children.
type inprocShims struct {
	ctx      context.Context
	stateDir string
	cfg      *config.Config
	st       *store.Store
	reg      *adapter.Registry
	wg       sync.WaitGroup
	mu       sync.Mutex
	socks    map[string]string
}

func (s *inprocShims) Spawn(ctx context.Context, j store.Job) (int, string, error) {
	sock := shim.ControlSockPath(s.stateDir, j.ID)
	s.mu.Lock()
	s.socks[j.ID] = sock
	s.mu.Unlock()
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		_ = shim.Run(s.ctx, shim.RunOptions{JobID: j.ID, StateDir: s.stateDir, Config: s.cfg, Store: s.st, Registry: s.reg})
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, _, err := shim.Ping(ctx, sock); err == nil {
			return os.Getpid(), sock, nil
		}
		if time.Now().After(deadline) {
			return 0, "", context.DeadlineExceeded
		}
		time.Sleep(10 * time.Millisecond)
	}
}
func (s *inprocShims) Ping(ctx context.Context, sock string) (int, int, error) {
	return shim.Ping(ctx, sock)
}
func (s *inprocShims) Steer(ctx context.Context, sock, mode, msg string) error {
	return shim.Steer(ctx, sock, mode, msg)
}
func (s *inprocShims) Cancel(ctx context.Context, sock string, g int) error {
	return shim.Cancel(ctx, sock, g)
}

type testEnv struct {
	t     *testing.T
	dir   string
	cfg   *config.Config
	st    *store.Store
	shims *inprocShims
}

func newEnv(t *testing.T, mut func(*config.Config)) *testEnv {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "wg-d-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	cfg := config.DefaultConfig(dir)
	cfg.Lanes["work"] = config.LaneConfig{Harness: "mock", Concurrency: 1}
	cfg.Lanes["wide"] = config.LaneConfig{Harness: "mock", Concurrency: 3}
	if mut != nil {
		mut(cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	reg := adapter.NewRegistry()
	reg.Register(adapter.NewMockAdapter())
	sh := &inprocShims{ctx: context.Background(), stateDir: dir, cfg: cfg, st: st, reg: reg, socks: map[string]string{}}
	t.Cleanup(func() {
		sh.mu.Lock()
		for _, sock := range sh.socks {
			cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = shim.Cancel(cctx, sock, 1)
			cancel()
		}
		sh.mu.Unlock()
		done := make(chan struct{})
		go func() { sh.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
		}
		st.Close()
	})
	return &testEnv{t: t, dir: dir, cfg: cfg, st: st, shims: sh}
}

type running struct {
	srv    *Server
	cancel context.CancelFunc
	done   chan error
	c      *Client
	once   sync.Once
}

func (e *testEnv) start() *running {
	e.t.Helper()
	srv, err := NewServer(ServerOptions{
		Config: e.cfg, Store: e.st, Registry: e.shims.reg, Shims: e.shims,
		TickInterval: 20 * time.Millisecond, StallCheckInterval: 50 * time.Millisecond, OutboxInterval: 50 * time.Millisecond,
	})
	if err != nil {
		e.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	select {
	case <-srv.Ready():
	case err := <-done:
		cancel()
		e.t.Fatalf("serve exited early: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		e.t.Fatal("server not ready")
	}
	r := &running{srv: srv, cancel: cancel, done: done, c: NewClient(srv.SocketPath())}
	e.t.Cleanup(func() { r.stop(e.t) })
	return r
}

func (r *running) stop(t *testing.T) {
	r.once.Do(func() {
		r.cancel()
		select {
		case <-r.done:
		case <-time.After(10 * time.Second):
			t.Error("server did not stop")
		}
	})
}

func ctxT() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	time.AfterFunc(30*time.Second, cancel)
	return ctx
}

func waitState(t *testing.T, c *Client, id string, want ...string) *core.StatusResult {
	t.Helper()
	deadline := time.Now().Add(longWait)
	var last *core.StatusResult
	for time.Now().Before(deadline) {
		st, err := c.Status(ctxT(), id)
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		last = st
		for _, w := range want {
			if st.State == w {
				return st
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("job %s never reached %v (last %+v)", id, want, last)
	return nil
}

func listJob(t *testing.T, c *Client, id string) store.Job {
	t.Helper()
	res, err := c.List(ctxT(), store.ListJobsFilter{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, j := range res.Jobs {
		if j.ID == id {
			return j
		}
	}
	t.Fatalf("job %s not in list", id)
	return store.Job{}
}

func TestLifecycleRPC(t *testing.T) {
	e := newEnv(t, nil)
	r := e.start()
	c := r.c

	// socket permissions are 0600
	fi, err := os.Stat(e.cfg.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("socket mode %v, want 0600", fi.Mode().Perm())
	}
	pr, err := c.Ping(ctxT())
	if err != nil || !pr.OK || pr.PID != os.Getpid() {
		t.Fatalf("ping: %+v %v", pr, err)
	}
	doc, err := c.Doctor(ctxT())
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"omp", "codex", "claude", "git"} {
		if _, ok := doc.Tools[k]; !ok {
			t.Errorf("doctor missing tool %s", k)
		}
	}
	if !doc.ConfigValid || doc.SocketPath != e.cfg.SocketPath || doc.DBPath != e.cfg.DBPath || doc.StateDir != e.dir || !doc.NetworkFree {
		t.Errorf("doctor: %+v", doc)
	}
	if strings.Join(doc.Lanes, ",") != "wide,work" {
		t.Errorf("doctor lanes: %v", doc.Lanes)
	}

	// blocker occupies the single "work" slot
	b, err := c.Submit(ctxT(), core.SubmitRequest{ClientJobID: "cid-b", Lane: "work", Prompt: waitSteer})
	if err != nil {
		t.Fatal(err)
	}
	dup, err := c.Submit(ctxT(), core.SubmitRequest{ClientJobID: "cid-b", Lane: "work", Prompt: waitSteer})
	if err != nil || !dup.Deduplicated || dup.JobID != b.JobID {
		t.Fatalf("idempotent submit: %+v %v", dup, err)
	}
	waitState(t, c, b.JobID, "running")

	low, err := c.Submit(ctxT(), core.SubmitRequest{ClientJobID: "cid-low", Lane: "work", Prompt: "MOCK_SLEEP:0.3", Priority: 1})
	if err != nil {
		t.Fatal(err)
	}
	high, err := c.Submit(ctxT(), core.SubmitRequest{ClientJobID: "cid-high", Lane: "work", Prompt: "MOCK_SLEEP:0.3", Priority: 9})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond) // several ticks; cap must hold
	for id, pos := range map[string]int{high.JobID: 1, low.JobID: 2} {
		st := waitState(t, c, id, "queued")
		if st.QueuePosition != pos {
			t.Errorf("job %s queue position %d, want %d", id, st.QueuePosition, pos)
		}
	}
	runningList, err := c.List(ctxT(), store.ListJobsFilter{States: []string{"running"}, Lane: "work"})
	if err != nil || len(runningList.Jobs) != 1 || runningList.Jobs[0].ID != b.JobID {
		t.Fatalf("lane cap violated: %+v %v", runningList, err)
	}

	if _, err := c.Steer(ctxT(), b.JobID, "steer", "go"); err != nil {
		t.Fatal(err)
	}
	waitState(t, c, b.JobID, "done")
	waitState(t, c, high.JobID, "done")
	waitState(t, c, low.JobID, "done")
	hj, lj := listJob(t, c, high.JobID), listJob(t, c, low.JobID)
	if hj.StartedAt == nil || lj.StartedAt == nil || hj.FinishedAt == nil || *lj.StartedAt < *hj.FinishedAt {
		t.Fatalf("priority order violated: high=%+v low=%+v", hj, lj)
	}

	// logs cursor pagination
	p1, err := c.Logs(ctxT(), b.JobID, 0, 2)
	if err != nil || len(p1.Events) != 2 || !p1.HasMore {
		t.Fatalf("logs page1: %+v %v", p1, err)
	}
	seen := map[int64]bool{}
	for _, ev := range p1.Events {
		seen[ev.EventID] = true
	}
	p2, err := c.Logs(ctxT(), b.JobID, p1.NextEventID, 100)
	if err != nil || len(p2.Events) == 0 || p2.HasMore {
		t.Fatalf("logs page2: %+v %v", p2, err)
	}
	for _, ev := range p2.Events {
		if seen[ev.EventID] || ev.EventID <= p1.NextEventID {
			t.Fatalf("cursor overlap at event %d", ev.EventID)
		}
	}
	all, _ := c.Logs(ctxT(), b.JobID, 0, 1000)
	if len(all.Events) != len(p1.Events)+len(p2.Events) {
		t.Fatalf("pagination lost events: %d vs %d+%d", len(all.Events), len(p1.Events), len(p2.Events))
	}

	res, err := c.Result(ctxT(), b.JobID)
	if err != nil || res.State != "done" || res.ExitCode == nil || *res.ExitCode != 0 || res.LogPath == "" || res.SessionID == "" {
		t.Fatalf("result: %+v %v", res, err)
	}
	st, err := c.Status(ctxT(), b.JobID)
	if err != nil || st.State != "done" || st.QueuePosition != 0 || st.LastEventID == 0 {
		t.Fatalf("status: %+v %v", st, err)
	}
	if _, err := c.Status(ctxT(), "nope"); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("unknown job error: %v", err)
	}
}

func TestSteerAndForcedCancel(t *testing.T) {
	e := newEnv(t, nil)
	c := e.start().c

	s, err := c.Submit(ctxT(), core.SubmitRequest{Lane: "wide", Prompt: waitSteer})
	if err != nil {
		t.Fatal(err)
	}
	k, err := c.Submit(ctxT(), core.SubmitRequest{Lane: "wide", Prompt: "MOCK_IGNORE_ABORT"})
	if err != nil {
		t.Fatal(err)
	}
	waitState(t, c, s.JobID, "running")
	waitState(t, c, k.JobID, "running")

	sr, err := c.Steer(ctxT(), s.JobID, "", "hello")
	if err != nil || !sr.OK || sr.Mode != "steer" {
		t.Fatalf("steer: %+v %v", sr, err)
	}
	waitState(t, c, s.JobID, "done")
	res, _ := c.Result(ctxT(), s.JobID)
	if res.Summary != "steered" {
		t.Errorf("summary %q", res.Summary)
	}
	if _, err := c.Steer(ctxT(), s.JobID, "steer", "late"); err == nil {
		t.Error("steer on finished job should fail")
	}

	job, err := e.st.GetJob(ctxT(), k.JobID)
	if err != nil {
		t.Fatal(err)
	}
	_, pgid, err := shim.Ping(ctxT(), job.ShimSock)
	if err != nil || pgid <= 1 {
		t.Fatalf("shim ping: pgid=%d err=%v", pgid, err)
	}
	cr, err := c.Cancel(ctxT(), k.JobID, "test")
	if err != nil || cr.State != "cancelled" {
		t.Fatalf("cancel: %+v %v", cr, err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for syscall.Kill(-pgid, 0) == nil {
		if time.Now().After(deadline) {
			t.Fatal("process group still alive after forced cancel")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if st := waitState(t, c, k.JobID, "cancelled"); st.State != "cancelled" {
		t.Fatal(st.State)
	}
}

func TestStallBlockedSteerDone(t *testing.T) {
	e := newEnv(t, func(c *config.Config) { c.IdleTimeout = config.Duration(200 * time.Millisecond) })
	c := e.start().c
	j, err := c.Submit(ctxT(), core.SubmitRequest{Lane: "wide", Prompt: waitSteer})
	if err != nil {
		t.Fatal(err)
	}
	st := waitState(t, c, j.JobID, "blocked")
	if st.BlockedReason != "idle_timeout" {
		t.Errorf("blocked reason %q", st.BlockedReason)
	}
	if _, err := c.Steer(ctxT(), j.JobID, "steer", "wake up"); err != nil {
		t.Fatal(err)
	}
	waitState(t, c, j.JobID, "done")
	logs, _ := c.Logs(ctxT(), j.JobID, 0, 1000)
	resumed := false
	for _, ev := range logs.Events {
		if ev.Kind == "state" && strings.Contains(ev.PayloadJSON, "running") && strings.Contains(ev.PayloadJSON, "resumed") {
			resumed = true
		}
	}
	if !resumed {
		t.Error("no blocked->running resume event recorded")
	}
}

func TestRestartReattach(t *testing.T) {
	e := newEnv(t, nil)
	r1 := e.start()
	j, err := r1.c.Submit(ctxT(), core.SubmitRequest{Lane: "wide", Prompt: waitSteer})
	if err != nil {
		t.Fatal(err)
	}
	waitState(t, r1.c, j.JobID, "running")

	// second server on a live socket must refuse
	dup, err := NewServer(ServerOptions{Config: e.cfg, Store: e.st, Registry: e.shims.reg, Shims: e.shims})
	if err != nil {
		t.Fatal(err)
	}
	if err := dup.Serve(context.Background()); err == nil || !strings.Contains(err.Error(), "already running") {
		t.Fatalf("expected already-running error, got %v", err)
	}
	if _, err := r1.c.Ping(ctxT()); err != nil {
		t.Fatalf("first daemon damaged by second Serve: %v", err)
	}

	r1.stop(t)
	if _, err := os.Stat(e.cfg.SocketPath); !os.IsNotExist(err) {
		t.Fatalf("socket not removed on shutdown: %v", err)
	}
	if st, _ := e.st.GetJob(ctxT(), j.JobID); st.State != "running" {
		t.Fatalf("job should stay running while daemon is down: %s", st.State)
	}

	r2 := e.start()
	re, in := r2.srv.Reconciled()
	if len(re) != 1 || re[0] != j.JobID || len(in) != 0 {
		t.Fatalf("reconcile: reattached=%v interrupted=%v", re, in)
	}
	waitState(t, r2.c, j.JobID, "running")
	if _, err := r2.c.Steer(ctxT(), j.JobID, "steer", "finish"); err != nil {
		t.Fatal(err)
	}
	waitState(t, r2.c, j.JobID, "done")
}

func TestRestartDeadShimInterrupted(t *testing.T) {
	e := newEnv(t, nil)
	r1 := e.start()
	j, err := r1.c.Submit(ctxT(), core.SubmitRequest{Lane: "wide", Prompt: "MOCK_WAIT_STEER"})
	if err != nil {
		t.Fatal(err)
	}
	var sid string
	deadline := time.Now().Add(longWait)
	for sid == "" && time.Now().Before(deadline) {
		st := waitState(t, r1.c, j.JobID, "running")
		sid = st.SessionID
		time.Sleep(20 * time.Millisecond)
	}
	if sid == "" {
		t.Fatal("no session id recorded")
	}
	r1.stop(t)
	// simulate a dead shim: control socket no longer reachable
	if err := e.st.UpdateShimInfo(ctxT(), j.JobID, 99999, filepath.Join(e.dir, "shims", "gone.sock")); err != nil {
		t.Fatal(err)
	}
	r2 := e.start()
	re, in := r2.srv.Reconciled()
	if len(in) != 1 || in[0] != j.JobID || len(re) != 0 {
		t.Fatalf("reconcile: reattached=%v interrupted=%v", re, in)
	}
	st := waitState(t, r2.c, j.JobID, "interrupted")
	if st.SessionID != sid {
		t.Errorf("session_id %q not preserved (want %q)", st.SessionID, sid)
	}
}

func gitRun(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@t"}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return string(out)
}

func TestWorktreeAutoAndSafeClean(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	repo, err := os.MkdirTemp("/tmp", "wg-r-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(repo) })
	gitRun(t, repo, "init", "-q")
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	gitRun(t, repo, "add", ".")
	gitRun(t, repo, "commit", "-q", "-m", "init")

	e := newEnv(t, nil)
	c := e.start().c
	sub, err := c.Submit(ctxT(), core.SubmitRequest{Lane: "wide", CWD: repo, WorktreeMode: "auto", Prompt: "MOCK_SLEEP:0.2"})
	if err != nil {
		t.Fatal(err)
	}
	if sub.WorktreePath == "" || sub.BranchName == "" {
		t.Fatalf("submit: %+v", sub)
	}
	waitState(t, c, sub.JobID, "done")
	wt := sub.WorktreePath
	if _, err := os.Stat(wt); err != nil {
		t.Fatal(err)
	}
	// dirty -> refuse
	dirty := filepath.Join(wt, "dirty.txt")
	if err := os.WriteFile(dirty, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Clean(ctxT(), sub.JobID, false); err == nil || !strings.Contains(err.Error(), "dirty") {
		t.Fatalf("expected dirty refusal, got %v", err)
	}
	// committed but unmerged -> refuse
	gitRun(t, wt, "add", ".")
	gitRun(t, wt, "commit", "-q", "-m", "work")
	if _, err := c.Clean(ctxT(), sub.JobID, false); err == nil || !strings.Contains(err.Error(), "unmerged") {
		t.Fatalf("expected unmerged refusal, got %v", err)
	}
	if _, err := os.Stat(wt); err != nil {
		t.Fatal("worktree removed despite refusal")
	}
	// force succeeds
	cr, err := c.Clean(ctxT(), sub.JobID, true)
	if err != nil || !cr.OK {
		t.Fatalf("force clean: %+v %v", cr, err)
	}
	if _, err := os.Stat(wt); !os.IsNotExist(err) {
		t.Fatalf("worktree still exists: %v", err)
	}
	if st, _ := c.Status(ctxT(), sub.JobID); st.WorktreePath != "" {
		t.Errorf("worktree_path not cleared: %q", st.WorktreePath)
	}
}

func TestOnEventCoordinator(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "event")
	e := newEnv(t, func(cfg *config.Config) {
		cfg.Notifications.OnEventCmd = "printf '%s' \"$WOW_GATE_COORDINATOR\" > " + path
		cfg.Notifications.OnEventEvents = []string{"done"}
	})
	r := e.start()
	job, err := r.c.Submit(ctxT(), core.SubmitRequest{Lane: "work", Prompt: "hello", Coordinator: "meta-bot"})
	if err != nil {
		t.Fatal(err)
	}
	waitState(t, r.c, job.JobID, "done")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(path); err == nil && string(b) == "meta-bot" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	b, err := os.ReadFile(path)
	t.Fatalf("on_event_cmd output %q: %v", b, err)
}

func TestEnsureDaemonLazyStart(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("WG_DAEMON_HELPER", "1")
	dir, err := os.MkdirTemp("/tmp", "wg-d-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := config.DefaultConfig(dir).SocketPath
	opts := EnsureOptions{SocketPath: sock, StateDir: dir, ExePath: exe, Timeout: 10 * time.Second}

	var wg sync.WaitGroup
	pids := make([]int, 4)
	errs := make([]error, 4)
	for i := range pids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := EnsureDaemon(context.Background(), opts)
			if err != nil {
				errs[i] = err
				return
			}
			p, err := c.Ping(context.Background())
			if err != nil {
				errs[i] = err
				return
			}
			pids[i] = p.PID
		}()
	}
	wg.Wait()
	for i := range pids {
		if errs[i] != nil {
			t.Fatalf("ensure[%d]: %v", i, errs[i])
		}
		if pids[i] != pids[0] || pids[i] == os.Getpid() {
			t.Fatalf("expected a single separate daemon process, pids=%v", pids)
		}
	}
	fi, err := os.Stat(sock)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("socket: %v %v", fi, err)
	}
	c := NewClient(sock)
	if d, err := c.Doctor(context.Background()); err != nil || !d.ConfigValid {
		t.Fatalf("doctor: %+v %v", d, err)
	}
	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(sock); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("socket not removed after shutdown")
		}
		time.Sleep(25 * time.Millisecond)
	}
}
