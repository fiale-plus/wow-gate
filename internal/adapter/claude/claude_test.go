package claude

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/fiale-plus/wow-gate/internal/adapter"
)

func fixtureEvents(t *testing.T) [][]adapter.NormalizedEvent {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", "stream.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	a := New()
	var out [][]adapter.NormalizedEvent
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		evs, err := a.ParseLine(sc.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, evs)
	}
	return out
}

func TestParseGolden(t *testing.T) {
	g := fixtureEvents(t)
	if len(g) != 12 {
		t.Fatalf("got %d lines", len(g))
	}
	// 0: init
	if len(g[0]) != 1 || g[0][0].Kind != "state" || g[0][0].SessionID != "sess-123" {
		t.Errorf("init: %+v", g[0])
	}
	// 1: assistant: state, progress, assistant, tool
	k := []string{}
	for _, e := range g[1] {
		k = append(k, e.Kind)
	}
	if !reflect.DeepEqual(k, []string{"state", "progress", "assistant", "tool"}) {
		t.Fatalf("assistant kinds: %v", k)
	}
	as := g[1][2]
	if len(as.URLs) != 2 || as.URLs[0].Kind != "pr_url" || as.URLs[0].URI != "https://github.com/acme/repo/pull/42" ||
		as.URLs[1].Kind != "ci_url" || as.URLs[1].URI != "https://github.com/acme/repo/actions/runs/999" {
		t.Errorf("urls: %+v", as.URLs)
	}
	if tl := g[1][3]; tl.Text != "Bash" || tl.Data["id"] != "toolu_1" {
		t.Errorf("tool: %+v", tl)
	}
	// 2: tool_result
	if len(g[2]) != 1 || g[2][0].Kind != "tool" || g[2][0].Text != "file.txt" || g[2][0].Data["tool_use_id"] != "toolu_1" {
		t.Errorf("tool_result: %+v", g[2])
	}
	// 3: stream delta
	if len(g[3]) != 1 || g[3][0].Kind != "assistant" || len(g[3][0].URLs) != 1 {
		t.Errorf("delta: %+v", g[3])
	}
	// 4: result success
	if len(g[4]) != 1 || g[4][0].Kind != "assistant" || g[4][0].Text != "All done" || g[4][0].SessionID != "sess-123" {
		t.Errorf("result ok: %+v", g[4])
	}
	// 5: result quota error
	if len(g[5]) != 1 || g[5][0].Kind != "quota" || !g[5][0].IsQuotaError {
		t.Errorf("result quota: %+v", g[5])
	}
	// 6: result non-quota error
	if len(g[6]) != 1 || g[6][0].Kind != "stderr" || g[6][0].IsQuotaError || g[6][0].Text != "tool crashed" {
		t.Errorf("result err: %+v", g[6])
	}
	// 7: rate_limit_event
	if len(g[7]) != 1 || g[7][0].Kind != "quota" || !g[7][0].IsQuotaError || g[7][0].QuotaRetryAfterSec != 120 {
		t.Errorf("rate_limit_event: %+v", g[7])
	}
	// 8: overloaded error
	if len(g[8]) != 1 || g[8][0].Kind != "quota" || g[8][0].QuotaRetryAfterSec != 30 {
		t.Errorf("overloaded: %+v", g[8])
	}
	// 9: assistant error field
	if len(g[9]) != 1 || g[9][0].Kind != "quota" || !g[9][0].IsQuotaError {
		t.Errorf("assistant error: %+v", g[9])
	}
	// 10: unknown
	if len(g[10]) != 1 || g[10][0].Kind != "progress" || g[10][0].SessionID != "sess-9" {
		t.Errorf("unknown: %+v", g[10])
	}
	// 11: non-JSON
	if len(g[11]) != 1 || g[11][0].Kind != "progress" || g[11][0].Text != "not json at all" {
		t.Errorf("nonjson: %+v", g[11])
	}
}

func TestParseEmptyAndAllowedRateLimit(t *testing.T) {
	a := New()
	for _, l := range []string{"", "   \t"} {
		if evs, err := a.ParseLine([]byte(l)); evs != nil || err != nil {
			t.Errorf("%q: %v %v", l, evs, err)
		}
	}
	evs, _ := a.ParseLine([]byte(`{"type":"rate_limit_event","rate_limit_info":{"status":"allowed"}}`))
	if len(evs) != 1 || evs[0].Kind != "progress" || evs[0].IsQuotaError {
		t.Errorf("allowed: %+v", evs)
	}
}

func TestBuildCommand(t *testing.T) {
	a := NewWithBin("/x/claude")
	if a.Name() != "claude" {
		t.Fatal("name")
	}
	env := []string{"A=1"}
	bin, args, ex := a.BuildCommand(adapter.JobSpec{Model: "opus", SessionID: "s1", Env: env})
	want := []string{"-p", "--output-format", "stream-json", "--input-format", "stream-json", "--verbose", "--model", "opus", "--resume", "s1"}
	if bin != "/x/claude" || !reflect.DeepEqual(args, want) || !reflect.DeepEqual(ex, env) {
		t.Errorf("%s %v %v", bin, args, ex)
	}
	ex[0] = "changed"
	if env[0] != "A=1" {
		t.Error("env not copied")
	}
	_, args, _ = New().BuildCommand(adapter.JobSpec{})
	if len(args) != 6 {
		t.Errorf("base args: %v", args)
	}
}

func TestMessages(t *testing.T) {
	a := New()
	msgs, err := a.InitMessages(adapter.JobSpec{Prompt: "hi \"there\""})
	if err != nil || len(msgs) != 1 {
		t.Fatal(msgs, err)
	}
	var got struct {
		Type    string `json:"type"`
		Message struct {
			Role    string `json:"role"`
			Content []struct{ Type, Text string }
		} `json:"message"`
	}
	if err := json.Unmarshal(msgs[0], &got); err != nil {
		t.Fatal(err)
	}
	if got.Type != "user" || got.Message.Role != "user" || len(got.Message.Content) != 1 ||
		got.Message.Content[0].Type != "text" || got.Message.Content[0].Text != `hi "there"` {
		t.Errorf("%s", msgs[0])
	}
	for _, m := range []string{"", "steer", "follow_up"} {
		b, err := a.SteerMessage(m, "go")
		if err != nil || !strings.Contains(string(b), `"text":"go"`) {
			t.Errorf("%q: %s %v", m, b, err)
		}
	}
	if _, err := a.SteerMessage("bogus", "x"); err == nil {
		t.Error("expected error")
	}
	if b, err := a.AbortMessage(); b != nil || err != nil {
		t.Errorf("abort: %v %v", b, err)
	}
}

func TestCheckBinary(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "fakeclaude")
	if err := os.WriteFile(p, []byte("#!/bin/sh\necho '2.1.332 (Claude Code)'\necho extra\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	v, err := NewWithBin(p).CheckBinary(context.Background())
	if err != nil || v != "2.1.332 (Claude Code)" {
		t.Errorf("%q %v", v, err)
	}
	if _, err := NewWithBin(filepath.Join(dir, "missing")).CheckBinary(context.Background()); err == nil {
		t.Error("expected error")
	}
}

func TestEffortAndTurnComplete(t *testing.T) {
	_, args, _ := New().BuildCommand(adapter.JobSpec{Effort: "high"})
	if !strings.Contains(strings.Join(args, " "), "--effort high") {
		t.Errorf("args: %v", args)
	}
	_, args, _ = New().BuildCommand(adapter.JobSpec{})
	if strings.Contains(strings.Join(args, " "), "--effort") {
		t.Errorf("unexpected effort: %v", args)
	}
	evs, _ := New().ParseLine([]byte(`{"type":"result","subtype":"success","result":"ok","session_id":"s"}`))
	if len(evs) == 0 || !evs[len(evs)-1].TurnComplete {
		t.Errorf("result: %+v", evs)
	}
}
