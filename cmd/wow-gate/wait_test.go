package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func submitJob(t *testing.T, b bin, work string, prompt string) string {
	t.Helper()
	s := b.json("submit", "--json", "--harness", "mock", "--cwd", work, "--prompt", prompt)
	id, _ := s["job_id"].(string)
	if id == "" {
		t.Fatalf("submit %q: %v", prompt, s)
	}
	return id
}

func TestWaitSingleJobDone(t *testing.T) {
	exe := buildBinary(t)
	b := bin{t: t, exe: exe, sd: shortDir(t)}
	work := t.TempDir()

	id := submitJob(t, b, work, "hello")
	out, _, code := b.run("", "wait", "--json", id)
	if code != 0 {
		t.Fatalf("wait exit %d: %s", code, out)
	}
	var r waitResult
	if err := json.Unmarshal([]byte(out), &r); err != nil {
		t.Fatalf("bad json %q: %v", out, err)
	}
	if r.TimedOut {
		t.Errorf("timed_out=true: %v", r)
	}
	if len(r.Jobs) != 1 {
		t.Fatalf("jobs=%d: %v", len(r.Jobs), r)
	}
	j := r.Jobs[0]
	if j.JobID != id || j.State != "done" || j.ExitCode == nil || *j.ExitCode != 0 || j.LogPath == "" {
		t.Errorf("bad job: %+v", j)
	}

	hout, _, code := b.run("", "wait", id)
	if code != 0 || !strings.Contains(hout, "state=done") || !strings.Contains(hout, "exit_code=0") {
		t.Errorf("human wait: code=%d out=%q", code, hout)
	}
}

func TestWaitMultipleJobs(t *testing.T) {
	exe := buildBinary(t)
	b := bin{t: t, exe: exe, sd: shortDir(t)}
	work := t.TempDir()

	fast := submitJob(t, b, work, "hello")
	slow := submitJob(t, b, work, "MOCK_SLEEP:2")

	// Default: waits for ALL jobs; duplicate IDs deduplicated.
	out, _, code := b.run("", "wait", "--json", fast, slow, fast)
	if code != 0 {
		t.Fatalf("wait exit %d: %s", code, out)
	}
	var r waitResult
	if err := json.Unmarshal([]byte(out), &r); err != nil {
		t.Fatalf("bad json %q: %v", out, err)
	}
	if len(r.Jobs) != 2 {
		t.Fatalf("expected 2 deduplicated jobs, got %d: %v", len(r.Jobs), r)
	}
	for _, j := range r.Jobs {
		if j.State != "done" {
			t.Errorf("job %s not done: %+v", j.JobID, j)
		}
	}

	// --any: returns as soon as the fast job settles while slow is still running.
	slow2 := submitJob(t, b, work, "MOCK_SLEEP:3")
	fast2 := submitJob(t, b, work, "hello")
	start := time.Now()
	out, _, code = b.run("", "wait", "--json", "--any", slow2, fast2)
	if code != 0 {
		t.Fatalf("wait --any exit %d: %s", code, out)
	}
	if time.Since(start) > 10*time.Second {
		t.Errorf("wait --any took too long: %s", time.Since(start))
	}
	if err := json.Unmarshal([]byte(out), &r); err != nil {
		t.Fatalf("bad json %q: %v", out, err)
	}
	if len(r.Jobs) != 2 {
		t.Fatalf("jobs=%d: %v", len(r.Jobs), r)
	}
	var fastState, slowState string
	for _, j := range r.Jobs {
		if j.JobID == fast2 {
			fastState = j.State
		}
		if j.JobID == slow2 {
			slowState = j.State
		}
	}
	if fastState != "done" {
		t.Errorf("fast job state=%q, want done", fastState)
	}
	if slowState == "done" {
		t.Errorf("slow job unexpectedly done in --any mode")
	}
}

func TestWaitAwaitingApproval(t *testing.T) {
	exe := buildBinary(t)
	b := bin{t: t, exe: exe, sd: shortDir(t)}
	work := t.TempDir()

	cfg := filepath.Join(t.TempDir(), "config.yaml")
	os.WriteFile(cfg, []byte("lanes:\n  approval:\n    harness: mock\n    require_approval: true\n    concurrency: 1\n"), 0o600)

	s := b.json("submit", "--json", "--config", cfg, "--lane", "approval", "--cwd", work, "--prompt", "hello")
	id, _ := s["job_id"].(string)
	if id == "" {
		t.Fatalf("submit: %v", s)
	}

	start := time.Now()
	out, _, code := b.run("", "wait", "--json", "--config", cfg, id)
	if code != 0 {
		t.Fatalf("wait exit %d: %s", code, out)
	}
	if time.Since(start) > 5*time.Second {
		t.Errorf("wait did not return immediately: %s", time.Since(start))
	}
	var r waitResult
	if err := json.Unmarshal([]byte(out), &r); err != nil {
		t.Fatalf("bad json %q: %v", out, err)
	}
	if len(r.Jobs) != 1 || r.Jobs[0].State != "awaiting_approval" {
		t.Errorf("expected awaiting_approval, got: %+v", r.Jobs)
	}
}

func TestWaitTimeout(t *testing.T) {
	exe := buildBinary(t)
	b := bin{t: t, exe: exe, sd: shortDir(t)}
	work := t.TempDir()

	id := submitJob(t, b, work, "MOCK_SLEEP:5")
	out, errs, code := b.run("", "wait", "--timeout", "1s", id)
	if code != 1 {
		t.Fatalf("expected exit 1, got %d: out=%s errs=%s", code, out, errs)
	}
	if !strings.Contains(errs, "timed out") {
		t.Errorf("error lacks 'timed out': %q", errs)
	}
}

func TestWaitUnknownJobFailsFast(t *testing.T) {
	exe := buildBinary(t)
	b := bin{t: t, exe: exe, sd: shortDir(t)}

	start := time.Now()
	out, errs, code := b.run("", "wait", "--timeout", "10s", "NOPE")
	if code != 1 {
		t.Fatalf("expected exit 1, got %d: out=%s errs=%s", code, out, errs)
	}
	if time.Since(start) > 5*time.Second {
		t.Errorf("unknown job wait did not fail immediately: %s", time.Since(start))
	}
}

func TestWaitFlagValidation(t *testing.T) {
	exe := buildBinary(t)
	b := bin{t: t, exe: exe, sd: shortDir(t)}

	cases := [][]string{
		{"wait"},
		{"wait", "--timeout", "abc", "J1"},
		{"wait", "--timeout", "-1s", "J1"},
		{"wait", "--interval", "abc", "J1"},
		{"wait", "--interval", "0s", "J1"},
		{"wait", "--interval", "-1s", "J1"},
	}
	for _, args := range cases {
		_, errs, code := b.run("", args...)
		if code != 2 {
			t.Errorf("%v: exit %d, want 2 (errs=%q)", args, code, errs)
		}
	}
}
