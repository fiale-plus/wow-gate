package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/fiale-plus/wow-gate/internal/daemon"
)

func shortDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("/tmp", "wg-cli-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

func TestParseArgsFlexiblePositions(t *testing.T) {
	spec := merge(flagSpec{"mode": true, "after": true, "raw": false})
	cases := []struct {
		args []string
		pos  []string
		vals map[string]string
	}{
		{[]string{"--json", "ID", "--mode", "steer", "hello world"}, []string{"ID", "hello world"}, map[string]string{"json": "true", "mode": "steer"}},
		{[]string{"ID", "--after=0", "--raw", "--json=false"}, []string{"ID"}, map[string]string{"after": "0", "raw": "true", "json": "false"}},
		{[]string{"ID", "--", "--json", "-x"}, []string{"ID", "--json", "-x"}, map[string]string{}},
		{[]string{"--state-dir", "/x", "ID", "--config", "c.yaml"}, []string{"ID"}, map[string]string{"state-dir": "/x", "config": "c.yaml"}},
	}
	for _, c := range cases {
		p, err := parseArgs(c.args, spec)
		if err != nil {
			t.Fatalf("%v: %v", c.args, err)
		}
		if !reflect.DeepEqual(p.pos, c.pos) || !reflect.DeepEqual(p.vals, c.vals) {
			t.Errorf("%v: got pos=%v vals=%v", c.args, p.pos, p.vals)
		}
	}
	if _, err := parseArgs([]string{"--nope"}, spec); err == nil {
		t.Error("expected unknown flag error")
	}
	if _, err := parseArgs([]string{"--mode"}, spec); err == nil {
		t.Error("expected missing value error")
	}
}

func TestWantJSON(t *testing.T) {
	cases := []struct {
		args []string
		want bool
	}{
		{[]string{"submit", "--prompt", "--json"}, false},
		{[]string{"submit", "--json=false"}, false},
		{[]string{"submit", "--json", "--json=false"}, false},
		{[]string{"submit", "--coordinator", "--json"}, false},
		{[]string{"submit", "--", "--json"}, false},
		{[]string{"submit", "--json"}, true},
	}
	for _, tc := range cases {
		if got := wantJSON(tc.args); got != tc.want {
			t.Errorf("wantJSON(%v) = %v, want %v", tc.args, got, tc.want)
		}
	}
}

func inproc(args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	code := run(args, strings.NewReader(""), &out, &errb)
	return code, out.String(), errb.String()
}

func TestInProcessDoctorAndHelp(t *testing.T) {
	sd := shortDir(t)
	for _, args := range [][]string{{"doctor", "--json", "--state-dir", sd}, {"--json", "--state-dir", sd, "doctor"}} {
		code, out, errs := inproc(args...)
		if code != 0 {
			t.Fatalf("%v exit %d: %s %s", args, code, out, errs)
		}
		var d map[string]any
		if err := json.Unmarshal([]byte(out), &d); err != nil {
			t.Fatal(err, out)
		}
		if d["network_free"] != true || d["config_valid"] != true {
			t.Errorf("bad doctor: %v", d)
		}
		if _, ok := d["tools"].(map[string]any)["git"]; !ok {
			t.Errorf("no git tool: %v", d["tools"])
		}
	}

	// Invalid config is reported, not fatal.
	bad := filepath.Join(sd, "bad.yaml")
	os.WriteFile(bad, []byte("lanes: [unclosed"), 0o600)
	code, out, _ := inproc("doctor", "--json", "--config", bad)
	var d map[string]any
	if code != 0 || json.Unmarshal([]byte(out), &d) != nil || d["config_valid"] != false || d["config_error"] == "" {
		t.Errorf("invalid config doctor: code=%d out=%s", code, out)
	}

	for _, args := range [][]string{{"--help"}, {"-h"}, {"submit", "--help"}, {"logs", "-h"}, {"mcp", "--help"}, {"help", "steer"}} {
		code, out, _ := inproc(args...)
		if code != 0 || !strings.Contains(out, "Usage") && !strings.Contains(out, "usage") {
			t.Errorf("help %v: code=%d out=%q", args, code, out)
		}
	}

	code, out, _ = inproc("--json", "bogus")
	if code == 0 || !strings.Contains(out, `"error"`) {
		t.Errorf("unknown command: code=%d out=%q", code, out)
	}
	code, out, _ = inproc("status", "--json")
	if code == 0 || !strings.Contains(out, `"error"`) {
		t.Errorf("missing id: code=%d out=%q", code, out)
	}
}

func TestInProcessRawLogs(t *testing.T) {
	sd := shortDir(t)
	os.MkdirAll(filepath.Join(sd, "logs"), 0o700)
	os.WriteFile(filepath.Join(sd, "logs", "J1.ndjson"), []byte("{\"a\":1}\n"), 0o600)
	code, out, _ := inproc("logs", "J1", "--raw", "--state-dir", sd)
	if code != 0 || out != "{\"a\":1}\n" {
		t.Errorf("raw: %d %q", code, out)
	}
	code, out, _ = inproc("logs", "J1", "--raw", "--json", "--state-dir", sd)
	var m map[string]string
	if code != 0 || json.Unmarshal([]byte(out), &m) != nil || m["job_id"] != "J1" || m["raw"] != "{\"a\":1}\n" {
		t.Errorf("raw json: %d %q", code, out)
	}
}

// ---- real binary tests ----

func buildBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "wow-gate")
	cmd := exec.Command("go", "build", "-o", bin, ".")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

type bin struct {
	t   *testing.T
	exe string
	sd  string
}

func (b bin) run(stdin string, args ...string) (string, string, int) {
	b.t.Helper()
	full := append([]string{"--state-dir", b.sd}, args...)
	cmd := exec.Command(b.exe, full...)
	cmd.Stdin = strings.NewReader(stdin)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	done := make(chan error, 1)
	if err := cmd.Start(); err != nil {
		b.t.Fatal(err)
	}
	go func() { done <- cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		cmd.Process.Kill()
		b.t.Fatalf("timeout running %v", args)
	}
	return out.String(), errb.String(), cmd.ProcessState.ExitCode()
}

func (b bin) json(args ...string) map[string]any {
	b.t.Helper()
	out, errs, code := b.run("", args...)
	if code != 0 {
		b.t.Fatalf("%v exit %d\nstdout=%s\nstderr=%s", args, code, out, errs)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(out), &m); err != nil {
		b.t.Fatalf("%v: bad json %q: %v", args, out, err)
	}
	return m
}

func (b bin) waitState(id string, want ...string) string {
	b.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var st string
	for time.Now().Before(deadline) {
		st, _ = b.json("status", "--json", id)["state"].(string)
		for _, w := range want {
			if st == w {
				return st
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	b.t.Fatalf("job %s: state %q never reached %v", id, st, want)
	return ""
}

func TestRealBinaryLifecycle(t *testing.T) {
	exe := buildBinary(t)
	b := bin{t: t, exe: exe, sd: shortDir(t)}
	work := t.TempDir()

	// Daemon shutdown at end: no stray processes.
	t.Cleanup(func() {
		c := daemon.NewClient(filepath.Join(b.sd, "wow-gate.sock"))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		pr, err := c.Ping(ctx)
		if err != nil {
			return
		}
		_ = c.Shutdown(ctx)
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if syscall.Kill(pr.PID, 0) != nil {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		syscall.Kill(pr.PID, syscall.SIGKILL)
		t.Errorf("daemon pid %d did not exit after shutdown", pr.PID)
	})

	// 1. doctor
	d := b.json("doctor", "--json")
	if d["network_free"] != true || d["config_valid"] != true {
		t.Fatalf("doctor: %v", d)
	}
	if _, ok := d["tools"].(map[string]any)["git"]; !ok {
		t.Fatalf("doctor tools: %v", d["tools"])
	}

	// 2. submit (lazy daemon start + detached shim)
	s1 := b.json("submit", "--json", "--client-id", "cid-1", "--coordinator", "meta-bot", "--harness", "mock", "--cwd", work, "--prompt", "hello")
	id, _ := s1["job_id"].(string)
	if id == "" || s1["deduplicated"] == true {
		t.Fatalf("submit: %v", s1)
	}
	s2 := b.json("--json", "submit", "--client-id", "cid-1", "--harness", "mock", "--cwd", work, "--prompt", "hello")
	if s2["deduplicated"] != true || s2["job_id"] != id {
		t.Fatalf("dedup: %v", s2)
	}
	b.waitState(id, "done")

	st := b.json("status", "--json", id)
	if st["job_id"] != id || st["state"] != "done" || st["coordinator"] != "meta-bot" {
		t.Fatalf("status: %v", st)
	}

	since := time.Now().Add(-time.Hour).UnixMilli()
	for _, sinceArg := range []string{strings.TrimSpace(time.UnixMilli(since).UTC().Format(time.RFC3339)), "" + itoa(since)} {
		l := b.json("list", "--json", "--since", sinceArg)
		jobs, _ := l["jobs"].([]any)
		found := false
		for _, j := range jobs {
			if jm, ok := j.(map[string]any); ok && jm["job_id"] == id {
				found = true
			}
		}
		if !found {
			t.Fatalf("list --since %s missing %s: %v", sinceArg, id, l)
		}
	}

	lg := b.json("logs", id, "--after", "0", "--limit", "50", "--json")
	if evs, _ := lg["events"].([]any); len(evs) == 0 || lg["job_id"] != id {
		t.Fatalf("logs: %v", lg)
	}
	raw, _, code := b.run("", "logs", id, "--raw")
	if code != 0 || !strings.Contains(raw, "mock completed: hello") {
		t.Fatalf("raw logs code=%d: %q", code, raw)
	}
	res := b.json("result", "--json", id)
	if res["state"] != "done" || res["job_id"] != id || res["coordinator"] != "meta-bot" {
		t.Fatalf("result: %v", res)
	}

	// Human output path + JSON error path.
	if out, _, code := b.run("", "status", id); code != 0 || !strings.Contains(out, "state=done") {
		t.Fatalf("human status: %d %q", code, out)
	}
	out, _, code := b.run("", "status", "--json", "NOPE")
	if code == 0 || !strings.Contains(out, `"error"`) {
		t.Fatalf("status of missing job: %d %q", code, out)
	}

	// 3. steer + cancel
	w := b.json("submit", "--json", "--harness", "mock", "--cwd", work, "--prompt", "MOCK_WAIT_STEER")
	wid, _ := w["job_id"].(string)
	b.waitState(wid, "running")
	sr := b.json("steer", "--json", wid, "--mode", "steer", "keep going")
	if sr["ok"] != true || sr["mode"] != "steer" {
		t.Fatalf("steer: %v", sr)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		out, _, _ := b.run("", "logs", "--json", wid, "--after", "0")
		if strings.Contains(out, "steered") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("steer response never logged: %s", out)
		}
		time.Sleep(100 * time.Millisecond)
	}
	cr := b.json("cancel", "--json", wid, "--reason", "test done")
	if cr["job_id"] != wid {
		t.Fatalf("cancel: %v", cr)
	}
	b.waitState(wid, "cancelled")

	// 4. mcp stdio
	in := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"0"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"wow_gate_doctor","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"wow_gate_list","arguments":{}}}`,
	}, "\n") + "\n"
	mout, merr, mcode := b.run(in, "mcp", "stdio")
	if mcode != 0 {
		t.Fatalf("mcp exit %d: %s", mcode, merr)
	}
	resp := map[float64]map[string]any{}
	for _, line := range strings.Split(strings.TrimSpace(mout), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("mcp non-json stdout line %q", line)
		}
		resp[m["id"].(float64)] = m
	}
	if len(resp) != 4 {
		t.Fatalf("expected 4 mcp responses, got %d: %s", len(resp), mout)
	}
	for id, m := range resp {
		if m["error"] != nil {
			t.Errorf("mcp id %v error: %v", id, m["error"])
		}
	}
	tl, _ := json.Marshal(resp[2]["result"])
	for _, n := range []string{"wow_gate_doctor", "wow_gate_list", "wow_gate_submit"} {
		if !strings.Contains(string(tl), n) {
			t.Errorf("tools/list missing %s", n)
		}
	}
	for _, id := range []float64{3, 4} {
		r, _ := resp[id]["result"].(map[string]any)
		if r["isError"] == true {
			t.Errorf("mcp call %v isError: %v", id, r)
		}
	}
	dr, _ := json.Marshal(resp[3]["result"])
	if !strings.Contains(string(dr), "network_free") {
		t.Errorf("doctor tool result lacks network_free: %s", dr)
	}

	// daemon (no --foreground) reports the running daemon.
	pg := b.json("daemon", "--json")
	if pg["ok"] != true {
		t.Fatalf("daemon ping: %v", pg)
	}
}

func itoa(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}
