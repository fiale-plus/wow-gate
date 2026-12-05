package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"
)

func newStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "sub", "wg.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func mk(t *testing.T, s *Store, j Job) *Job {
	t.Helper()
	if j.Lane == "" {
		j.Lane = "l1"
	}
	if j.State == "" {
		j.State = StateQueued
	}
	j.Harness, j.CWD, j.Prompt = "mock", "/tmp", "p"
	out, _, err := s.SubmitJob(context.Background(), j, nil)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestCoordinatorRoundTripAndMigration(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	j, _, err := s.SubmitJob(ctx, Job{Lane: "l1", Harness: "mock", CWD: "/tmp", Prompt: "p", Coordinator: "coord-1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	check := func(got *Job) {
		t.Helper()
		if got.Coordinator != "coord-1" {
			t.Fatalf("coordinator = %q", got.Coordinator)
		}
	}
	got, err := s.GetJob(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	check(got)
	list, err := s.ListJobs(ctx, ListJobsFilter{})
	if err != nil || len(list) != 1 {
		t.Fatal(list, err)
	}
	check(&list[0])
	if _, err := s.FallbackJob(ctx, j.ID, "l2", "mock", "", "", nil); err != nil {
		t.Fatal(err)
	}
	got, err = s.GetJob(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	check(got)
}

func TestCoordinatorMigration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE jobs (id TEXT PRIMARY KEY, client_job_id TEXT UNIQUE, state TEXT NOT NULL, lane TEXT NOT NULL, harness TEXT NOT NULL, model TEXT NOT NULL DEFAULT '', effort TEXT NOT NULL DEFAULT '', cwd TEXT NOT NULL, worktree_mode TEXT NOT NULL DEFAULT 'none', worktree_path TEXT NOT NULL DEFAULT '', branch_name TEXT NOT NULL DEFAULT '', prompt TEXT NOT NULL, priority INTEGER NOT NULL DEFAULT 0, fallback_lane TEXT NOT NULL DEFAULT '', fallback_used INTEGER NOT NULL DEFAULT 0, session_id TEXT NOT NULL DEFAULT '', shim_pid INTEGER NOT NULL DEFAULT 0, shim_sock TEXT NOT NULL DEFAULT '', summary TEXT NOT NULL DEFAULT '', exit_code INTEGER, error_kind TEXT NOT NULL DEFAULT 'none', blocked_reason TEXT NOT NULL DEFAULT '', metadata_json TEXT NOT NULL DEFAULT '{}', created_at INTEGER NOT NULL, started_at INTEGER, last_event_at INTEGER, updated_at INTEGER NOT NULL, finished_at INTEGER)`)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var found bool
	rows, err := s.db.Query(`PRAGMA table_info(jobs)`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var cid, notnull, pk int
		var name, typ string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			t.Fatal(err)
		}
		found = found || name == "coordinator"
	}
	if err := rows.Err(); err != nil || !found {
		t.Fatal("coordinator migration missing", err)
	}
}

func ob(target string) []OutboxItem {
	return []OutboxItem{{Target: target, PayloadJSON: `{"x":1}`}}
}

func TestULID(t *testing.T) {
	base := time.UnixMilli(1_700_000_000_000)
	var ids []string
	for i := 0; i < 50; i++ {
		id := NewULID(base.Add(time.Duration(i) * time.Millisecond))
		if len(id) != 26 {
			t.Fatalf("len %d", len(id))
		}
		for _, c := range id {
			if !containsRune(crockford, c) {
				t.Fatalf("bad char %q in %s", c, id)
			}
		}
		ids = append(ids, id)
	}
	if !sort.StringsAreSorted(ids) {
		t.Fatal("not sorted")
	}
	if NewULID(base) == NewULID(base) {
		t.Fatal("same-ms ULIDs collided")
	}
}

func containsRune(s string, r rune) bool {
	for _, c := range s {
		if c == r {
			return true
		}
	}
	return false
}

func TestSubmitIdempotentAndEmptyClientID(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	base := Job{Lane: "l", Harness: "mock", CWD: "/", Prompt: "p", State: StateQueued, ClientJobID: "abc"}
	a, dup, err := s.SubmitJob(ctx, base, nil)
	if err != nil || dup {
		t.Fatal(err, dup)
	}
	b, dup, err := s.SubmitJob(ctx, base, nil)
	if err != nil || !dup || b.ID != a.ID {
		t.Fatalf("dedup failed: %v %v", err, dup)
	}
	e := base
	e.ClientJobID = ""
	x, _, err := s.SubmitJob(ctx, e, nil)
	if err != nil {
		t.Fatal(err)
	}
	y, dup, err := s.SubmitJob(ctx, e, nil)
	if err != nil || dup || x.ID == y.ID {
		t.Fatalf("empty client ids: %v %v", err, dup)
	}
	g, err := s.GetJob(ctx, x.ID)
	if err != nil || g.ClientJobID != "" || g.WorktreeMode != "none" || g.ErrorKind != "none" || g.MetadataJSON != "{}" {
		t.Fatalf("defaults: %+v %v", g, err)
	}
	if _, err := s.GetJob(ctx, "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	evs, _, _, _ := s.ListEvents(ctx, x.ID, 0, 10)
	if len(evs) != 1 || evs[0].Kind != "state" {
		t.Fatalf("initial event: %+v", evs)
	}
}

func TestSubmitAwaitingApprovalAndOutbox(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	j, _, err := s.SubmitJob(ctx, Job{Lane: "l", Harness: "mock", CWD: "/", Prompt: "p", State: StateAwaitingApproval}, ob("desktop"))
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM approvals WHERE job_id=? AND kind='launch' AND status='pending'`, j.ID).Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	items, err := s.ListPendingOutbox(ctx, nowMS()+1000, 10)
	if err != nil || len(items) != 1 || items[0].JobID != j.ID || items[0].EventID == nil {
		t.Fatalf("%+v %v", items, err)
	}
}

func TestPriorityAndQueuePosition(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	now := nowMS()
	lo1 := mk(t, s, Job{Priority: 0, CreatedAt: now})
	lo2 := mk(t, s, Job{Priority: 0, CreatedAt: now + 1})
	hi := mk(t, s, Job{Priority: 5, CreatedAt: now + 2})
	other := mk(t, s, Job{Lane: "l2", Priority: 9, CreatedAt: now})
	want := map[string]int{hi.ID: 1, lo1.ID: 2, lo2.ID: 3, other.ID: 1}
	for id, w := range want {
		got, err := s.QueuePosition(ctx, id)
		if err != nil || got != w {
			t.Fatalf("%s: got %d want %d (%v)", id, got, w, err)
		}
	}
	q, err := s.ListQueuedJobs(ctx)
	if err != nil || len(q) != 4 || q[0].ID != other.ID || q[1].ID != hi.ID || q[2].ID != lo1.ID || q[3].ID != lo2.ID {
		t.Fatalf("queued order wrong: %v", err)
	}
	if err := s.TransitionToRunning(ctx, hi.ID, 1, "/s", "", "", nil); err != nil {
		t.Fatal(err)
	}
	if p, _ := s.QueuePosition(ctx, hi.ID); p != 0 {
		t.Fatal(p)
	}
	if p, _ := s.QueuePosition(ctx, lo1.ID); p != 1 {
		t.Fatal(p)
	}
	l, err := s.ListJobs(ctx, ListJobsFilter{States: []string{StateQueued}, Lane: "l1"})
	if err != nil || len(l) != 2 || l[0].ID != lo2.ID {
		t.Fatalf("list: %+v %v", l, err)
	}
	l, _ = s.ListJobs(ctx, ListJobsFilter{Limit: 2})
	if len(l) != 2 {
		t.Fatal(len(l))
	}
	l, _ = s.ListJobs(ctx, ListJobsFilter{SinceMS: now + 1_000_000})
	if len(l) != 0 {
		t.Fatal(len(l))
	}
}

func TestTransitionToRunning(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	j := mk(t, s, Job{})
	arts := []Artifact{{Kind: "worktree", URI: "/wt"}, {Kind: "branch", URI: "b"}}
	if err := s.TransitionToRunning(ctx, j.ID, 42, "/sock", "/wt", "wow-gate/x", arts); err != nil {
		t.Fatal(err)
	}
	g, _ := s.GetJob(ctx, j.ID)
	if g.State != StateRunning || g.ShimPID != 42 || g.ShimSock != "/sock" || g.WorktreePath != "/wt" || g.BranchName != "wow-gate/x" || g.StartedAt == nil || g.LastEventAt == nil {
		t.Fatalf("%+v", g)
	}
	if a, _ := s.GetArtifacts(ctx, j.ID); len(a) != 2 {
		t.Fatal(len(a))
	}
	if err := s.TransitionToRunning(ctx, j.ID, 1, "", "", "", nil); !errors.Is(err, ErrInvalidTransition) {
		t.Fatal(err)
	}
	if n, _ := s.CountActiveByLane(ctx, "l1"); n != 1 {
		t.Fatal(n)
	}
	if act, _ := s.ListActiveJobs(ctx); len(act) != 1 {
		t.Fatal(len(act))
	}
	if err := s.UpdateShimInfo(ctx, j.ID, 7, "/s2"); err != nil {
		t.Fatal(err)
	}
	g, _ = s.GetJob(ctx, j.ID)
	if g.ShimPID != 7 || g.ShimSock != "/s2" {
		t.Fatal("shim info")
	}
	if err := s.ClearWorktreePath(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	g, _ = s.GetJob(ctx, j.ID)
	if g.WorktreePath != "" {
		t.Fatal("worktree not cleared")
	}
	if err := s.AddArtifacts(ctx, []Artifact{{JobID: j.ID, Kind: "log", URI: "/l"}}); err != nil {
		t.Fatal(err)
	}
	if a, _ := s.GetArtifacts(ctx, j.ID); len(a) != 3 {
		t.Fatal(len(a))
	}
}

func TestEventsPaginationAndResume(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	j := mk(t, s, Job{})
	if err := s.TransitionToRunning(ctx, j.ID, 1, "", "", "", nil); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		sid := ""
		if i == 2 {
			sid = "sess-1"
		}
		id, err := s.AppendEvent(ctx, Event{JobID: j.ID, Kind: "assistant", PayloadJSON: fmt.Sprintf(`{"i":%d}`, i)}, sid, false)
		if err != nil || id == 0 {
			t.Fatal(id, err)
		}
	}
	g, _ := s.GetJob(ctx, j.ID)
	if g.SessionID != "sess-1" {
		t.Fatal("session id")
	}
	// events: 2 state + 5 assistant = 7
	var all []Event
	var cur int64
	pages := 0
	for {
		evs, next, more, err := s.ListEvents(ctx, j.ID, cur, 3)
		if err != nil {
			t.Fatal(err)
		}
		pages++
		all = append(all, evs...)
		cur = next
		if !more {
			break
		}
	}
	if len(all) != 7 || pages != 3 {
		t.Fatalf("events=%d pages=%d", len(all), pages)
	}
	last, _ := s.LastEventID(ctx, j.ID)
	if last != cur {
		t.Fatal(last, cur)
	}
	evs, next, more, _ := s.ListEvents(ctx, j.ID, last, 3)
	if len(evs) != 0 || next != last || more {
		t.Fatal("empty page")
	}
	// blocked -> running
	ok, err := s.MarkBlocked(ctx, j.ID, "idle_timeout", ob("desktop"))
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	g, _ = s.GetJob(ctx, j.ID)
	if g.State != StateBlocked || g.BlockedReason != "idle_timeout" {
		t.Fatalf("%+v", g)
	}
	ok, _ = s.MarkBlocked(ctx, j.ID, "again", nil)
	if ok {
		t.Fatal("double block")
	}
	if _, err := s.AppendEvent(ctx, Event{JobID: j.ID, Kind: "stderr", PayloadJSON: "{}"}, "", false); err != nil {
		t.Fatal(err)
	}
	if g, _ = s.GetJob(ctx, j.ID); g.State != StateBlocked {
		t.Fatal("should stay blocked")
	}
	if _, err := s.AppendEvent(ctx, Event{JobID: j.ID, Kind: "assistant", PayloadJSON: "{}"}, "", true); err != nil {
		t.Fatal(err)
	}
	g, _ = s.GetJob(ctx, j.ID)
	if g.State != StateRunning || g.BlockedReason != "" {
		t.Fatalf("%+v", g)
	}
	if g.SessionID != "sess-1" {
		t.Fatal("session id lost")
	}
	if _, err := s.AppendEvent(ctx, Event{JobID: "nope", Kind: "x"}, "", false); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestApproveJob(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	a := mk(t, s, Job{State: StateAwaitingApproval})
	r := mk(t, s, Job{State: StateAwaitingApproval})
	got, err := s.ApproveJob(ctx, a.ID, "approve", "ok", ob("desktop"))
	if err != nil || got.State != StateQueued {
		t.Fatal(got, err)
	}
	var st string
	s.db.QueryRow(`SELECT status FROM approvals WHERE job_id=?`, a.ID).Scan(&st)
	if st != "approved" {
		t.Fatal(st)
	}
	got, err = s.ApproveJob(ctx, r.ID, "reject", "no", nil)
	if err != nil || got.State != StateCancelled || got.ErrorKind != ErrorCancelled || got.FinishedAt == nil {
		t.Fatalf("%+v %v", got, err)
	}
	s.db.QueryRow(`SELECT status FROM approvals WHERE job_id=?`, r.ID).Scan(&st)
	if st != "rejected" {
		t.Fatal(st)
	}
	if _, err := s.ApproveJob(ctx, a.ID, "approve", "", nil); !errors.Is(err, ErrInvalidTransition) {
		t.Fatal(err)
	}
	if _, err := s.ApproveJob(ctx, "nope", "approve", "", nil); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestCancelJob(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	w := mk(t, s, Job{State: StateAwaitingApproval})
	got, err := s.CancelJob(ctx, w.ID, "user", ob("desktop"))
	if err != nil || got.State != StateCancelled || got.ErrorKind != ErrorCancelled || got.FinishedAt == nil {
		t.Fatalf("%+v %v", got, err)
	}
	var st string
	s.db.QueryRow(`SELECT status FROM approvals WHERE job_id=?`, w.ID).Scan(&st)
	if st != "rejected" {
		t.Fatal(st)
	}
	if _, err := s.CancelJob(ctx, w.ID, "again", nil); !errors.Is(err, ErrInvalidTransition) {
		t.Fatal(err)
	}
	q := mk(t, s, Job{})
	s.TransitionToRunning(ctx, q.ID, 1, "", "", "", nil)
	if got, err = s.CancelJob(ctx, q.ID, "x", nil); err != nil || got.State != StateCancelled {
		t.Fatal(got, err)
	}
}

func TestFinalizeJobAtomic(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	j := mk(t, s, Job{})
	s.TransitionToRunning(ctx, j.ID, 1, "", "", "", nil)
	ec := 0
	err := s.FinalizeJob(ctx, FinalizeParams{JobID: j.ID, State: StateDone, ExitCode: &ec, Summary: "all good", SessionID: "S1",
		Artifacts: []Artifact{{Kind: "pr_url", URI: "http://pr"}}, OutboxItems: ob("webhook:a")})
	if err != nil {
		t.Fatal(err)
	}
	g, _ := s.GetJob(ctx, j.ID)
	if g.State != StateDone || g.ExitCode == nil || *g.ExitCode != 0 || g.Summary != "all good" || g.SessionID != "S1" || g.FinishedAt == nil || g.ErrorKind != ErrorNone {
		t.Fatalf("%+v", g)
	}
	if a, _ := s.GetArtifacts(ctx, j.ID); len(a) != 1 {
		t.Fatal("artifacts")
	}
	items, _ := s.ListPendingOutbox(ctx, nowMS()+1000, 10)
	if len(items) != 1 || items[0].EventID == nil {
		t.Fatalf("%+v", items)
	}
	last, _ := s.LastEventID(ctx, j.ID)
	if *items[0].EventID != last {
		t.Fatal("outbox not tied to final state event")
	}
	// cancelled is not overwritten
	c := mk(t, s, Job{})
	s.TransitionToRunning(ctx, c.ID, 1, "", "", "", nil)
	s.CancelJob(ctx, c.ID, "x", nil)
	err = s.FinalizeJob(ctx, FinalizeParams{JobID: c.ID, State: StateFailed, ErrorKind: ErrorRuntime, Artifacts: []Artifact{{Kind: "log", URI: "/l"}}, OutboxItems: ob("desktop")})
	if err != nil {
		t.Fatal(err)
	}
	g, _ = s.GetJob(ctx, c.ID)
	if g.State != StateCancelled || g.ErrorKind != ErrorCancelled {
		t.Fatalf("cancelled overwritten: %+v", g)
	}
	if a, _ := s.GetArtifacts(ctx, c.ID); len(a) != 1 {
		t.Fatal("artifact should still be stored")
	}
	if err := s.FinalizeJob(ctx, FinalizeParams{JobID: "nope", State: StateDone}); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestMarkInterrupted(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	j := mk(t, s, Job{})
	if err := s.MarkInterrupted(ctx, j.ID, "r", nil); !errors.Is(err, ErrInvalidTransition) {
		t.Fatal(err)
	}
	s.TransitionToRunning(ctx, j.ID, 1, "", "", "", nil)
	s.AppendEvent(ctx, Event{JobID: j.ID, Kind: "assistant", PayloadJSON: "{}"}, "SESS", false)
	if err := s.MarkInterrupted(ctx, j.ID, "host reboot", ob("desktop")); err != nil {
		t.Fatal(err)
	}
	g, _ := s.GetJob(ctx, j.ID)
	if g.State != StateInterrupted || g.SessionID != "SESS" || g.ErrorKind != ErrorInterrupted || g.Summary != "host reboot" || g.FinishedAt == nil {
		t.Fatalf("%+v", g)
	}
	if items, _ := s.ListPendingOutbox(ctx, nowMS()+1000, 10); len(items) != 1 {
		t.Fatal("outbox")
	}
}

func TestFallbackOnce(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	j := mk(t, s, Job{FallbackLane: "l2"})
	s.TransitionToRunning(ctx, j.ID, 9, "/s", "", "", nil)
	s.AppendEvent(ctx, Event{JobID: j.ID, Kind: "assistant", PayloadJSON: "{}"}, "SID", false)
	ok, err := s.FallbackJob(ctx, j.ID, "l2", "codex", "m", "high", ob("desktop"))
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	g, _ := s.GetJob(ctx, j.ID)
	if g.Lane != "l2" || g.Harness != "codex" || g.Model != "m" || g.Effort != "high" || !g.FallbackUsed || g.State != StateQueued || g.ShimPID != 0 || g.ShimSock != "" || g.SessionID != "" || g.FinishedAt != nil {
		t.Fatalf("%+v", g)
	}
	ok, err = s.FallbackJob(ctx, j.ID, "l3", "omp", "", "", nil)
	if err != nil || ok {
		t.Fatal("second fallback must be refused", ok, err)
	}
	if g, _ = s.GetJob(ctx, j.ID); g.Lane != "l2" {
		t.Fatal("lane changed")
	}
}

func TestFallbackSameHarnessPreservesSession(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	j := mk(t, s, Job{})
	if _, err := s.AppendEvent(ctx, Event{JobID: j.ID, Kind: "assistant", PayloadJSON: "{}"}, "SID", false); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.FallbackJob(ctx, j.ID, "other", "mock", "", "", nil); err != nil || !ok {
		t.Fatal(ok, err)
	}
	got, err := s.GetJob(ctx, j.ID)
	if err != nil || got.SessionID != "SID" {
		t.Fatal(got, err)
	}
}

func TestFinalizeCancelledDoesNotNotifyTwice(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	j := mk(t, s, Job{})
	if _, err := s.CancelJob(ctx, j.ID, "user", ob("desktop")); err != nil {
		t.Fatal(err)
	}
	code := 42
	if err := s.FinalizeJob(ctx, FinalizeParams{JobID: j.ID, State: StateCancelled, ExitCode: &code, Summary: "finished", SessionID: "sid", Artifacts: []Artifact{{Kind: "log", URI: "/log"}}, OutboxItems: ob("desktop")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetJob(ctx, j.ID)
	if err != nil || got.State != StateCancelled || got.ErrorKind != ErrorCancelled || got.ExitCode == nil || *got.ExitCode != code || got.Summary != "finished" || got.SessionID != "sid" {
		t.Fatal(got, err)
	}
	arts, err := s.GetArtifacts(ctx, j.ID)
	if err != nil || len(arts) != 1 {
		t.Fatal(arts, err)
	}
	var events, outbox int
	if err := s.db.QueryRow(`SELECT count(*) FROM events WHERE job_id=? AND kind='state' AND json_extract(payload_json,'$.state')='cancelled'`, j.ID).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow(`SELECT count(*) FROM outbox WHERE job_id=?`, j.ID).Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if events != 1 || outbox != 1 {
		t.Fatalf("events=%d outbox=%d", events, outbox)
	}
}

func TestLaneCooldown(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	if _, err := s.GetLaneState(ctx, "x"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if err := s.SetLaneCooldown(ctx, "x", 12345, "quota"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetLaneCooldown(ctx, "x", 99999, "quota2"); err != nil {
		t.Fatal(err)
	}
	ls, err := s.GetLaneState(ctx, "x")
	if err != nil || ls.CooldownUntil != 99999 || ls.Reason != "quota2" || ls.UpdatedAt == 0 {
		t.Fatalf("%+v %v", ls, err)
	}
}

func TestOutboxDeliveryAndRetry(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	j := mk(t, s, Job{})
	now := nowMS()
	err := s.EnqueueOutbox(ctx, []OutboxItem{
		{JobID: j.ID, Target: "a", PayloadJSON: "{}", NextAttemptAt: now},
		{JobID: j.ID, Target: "b", PayloadJSON: "{}", NextAttemptAt: now + 100000},
	})
	if err != nil {
		t.Fatal(err)
	}
	items, _ := s.ListPendingOutbox(ctx, now+10, 10)
	if len(items) != 1 || items[0].Target != "a" {
		t.Fatalf("%+v", items)
	}
	if err := s.MarkOutboxRetry(ctx, items[0].ID, 1, now+50000, "boom"); err != nil {
		t.Fatal(err)
	}
	if items, _ = s.ListPendingOutbox(ctx, now+10, 10); len(items) != 0 {
		t.Fatal("should be deferred")
	}
	items, _ = s.ListPendingOutbox(ctx, now+60000, 10)
	if len(items) != 1 || items[0].Attempts != 1 || items[0].LastError != "boom" {
		t.Fatalf("%+v", items)
	}
	if err := s.MarkOutboxDelivered(ctx, items[0].ID, now+60000); err != nil {
		t.Fatal(err)
	}
	items, _ = s.ListPendingOutbox(ctx, now+200000, 10)
	if len(items) != 1 || items[0].Target != "b" {
		t.Fatalf("%+v", items)
	}
	if err := s.MarkOutboxDelivered(ctx, 9999, 1); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestConcurrentStoresWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.db")
	s1, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	var mode string
	if err := s1.db.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil || mode != "wal" {
		t.Fatal(mode, err)
	}
	ctx := context.Background()
	const n = 25
	var wg sync.WaitGroup
	errs := make(chan error, 2*n)
	for _, s := range []*Store{s1, s2} {
		wg.Add(1)
		go func(s *Store) {
			defer wg.Done()
			for i := 0; i < n; i++ {
				_, _, err := s.SubmitJob(ctx, Job{Lane: "l", Harness: "mock", CWD: "/", Prompt: "p", State: StateQueued}, ob("desktop"))
				if err != nil {
					errs <- err
				}
			}
		}(s)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	l, err := s1.ListJobs(ctx, ListJobsFilter{Limit: 1000})
	if err != nil || len(l) != 2*n {
		t.Fatalf("s1 sees %d (%v)", len(l), err)
	}
	l, _ = s2.ListJobs(ctx, ListJobsFilter{Limit: 1000})
	if len(l) != 2*n {
		t.Fatalf("s2 sees %d", len(l))
	}
}
