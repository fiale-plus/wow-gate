package notify

import (
	"context"
	"os/exec"
	"reflect"
	"testing"
	"time"
)

func TestDesktopArgs(t *testing.T) {
	ev := Event{Summary: `hello "world"; do evil()`, State: "done"}
	var name string
	var args []string
	n := New(Config{Desktop: true}).WithGOOS("darwin").WithExec(func(_ context.Context, n string, a, _ []string, _ []byte) error { name = n; args = a; return nil })
	if err := n.NotifyDesktop(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	if name != "osascript" || !reflect.DeepEqual(args, []string{"-e", "on run argv", "-e", "display notification (item 1 of argv) with title (item 2 of argv)", "-e", "end run", "--", ev.Summary, "wow-gate: done"}) {
		t.Fatalf("%s %#v", name, args)
	}
	n.WithGOOS("linux")
	if err := n.NotifyDesktop(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	if name != "notify-send" || !reflect.DeepEqual(args, []string{"wow-gate: done", ev.Summary}) {
		t.Fatalf("%s %#v", name, args)
	}
}
func TestNoopAndMissingBinary(t *testing.T) {
	called := false
	n := New(Config{}).WithExec(func(context.Context, string, []string, []string, []byte) error { called = true; return nil })
	if err := n.NotifyDesktop(context.Background(), Event{}); err != nil || called {
		t.Fatal(err, called)
	}
	n = New(Config{Desktop: true}).WithGOOS("linux").WithExec(func(context.Context, string, []string, []string, []byte) error { return exec.ErrNotFound })
	if err := n.NotifyDesktop(context.Background(), Event{}); err != nil {
		t.Fatal(err)
	}
}
func TestRunOnEventCmd(t *testing.T) {
	ev := Event{JobID: "job-1", State: "done", Lane: "fast", Summary: "secret text must not leak", TS: 42, Coordinator: "coord-1"}
	cmd := `body=$(cat); test "$WOW_GATE_JOB_ID" = job-1 && test "$WOW_GATE_STATE" = done && test "$WOW_GATE_LANE" = fast && test "$WOW_GATE_TS" = 42 && test "$WOW_GATE_COORDINATOR" = coord-1 && printf '%s' "$body" | grep -q '"job_id":"job-1"' && printf '%s' "$body" | grep -q '"coordinator":"coord-1"' && ! printf '%s' "$body" | grep -q 'summary'`
	if err := New(Config{OnEventCmd: cmd}).RunOnEventCmd(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	err := New(Config{OnEventCmd: "echo failure >&2; exit 7"}).RunOnEventCmd(context.Background(), ev)
	if err == nil {
		t.Fatal("expected on_event_cmd error")
	}
}

func TestBackoffDuration(t *testing.T) {
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, 60 * time.Second, 60 * time.Second}
	for i, expected := range want {
		if got := BackoffDuration(i + 1); got != expected {
			t.Errorf("BackoffDuration(%d) = %v, want %v", i+1, got, expected)
		}
	}
	if BackoffDuration(0) != time.Second {
		t.Error("attempt zero should use 1s")
	}
}
