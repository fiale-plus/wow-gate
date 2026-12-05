package codex

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/fiale-plus/wow-gate/internal/adapter"
)

func fixtures(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	b, err := os.ReadFile("testdata/protocol.json")
	if err != nil {
		t.Fatal(err)
	}
	var f map[string]json.RawMessage
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	return f
}
func equalJSON(t *testing.T, got, want []byte) {
	t.Helper()
	var a, b any
	if err := json.Unmarshal(got, &a); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(want, &b); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("got %s; want %s", got, want)
	}
}
func TestHandshakeAndControls(t *testing.T) {
	f := fixtures(t)
	a := New()
	spec := adapter.JobSpec{Prompt: "hello", CWD: "/work", Model: "m", Effort: "high", Env: []string{"X=1"}}
	if a.Name() != "codex" {
		t.Fatal(a.Name())
	}
	bin, args, env := a.BuildCommand(spec)
	if bin != "codex" || !reflect.DeepEqual(args, []string{"app-server"}) {
		t.Fatal(bin, args)
	}
	env[0] = "changed"
	if spec.Env[0] != "X=1" {
		t.Fatal("env aliases spec")
	}
	frames, err := a.InitMessages(spec)
	if err != nil || len(frames) != 3 {
		t.Fatal(frames, err)
	}
	for i, k := range []string{"expectedInit", "expectedInitialized", "expectedThread"} {
		equalJSON(t, frames[i], f[k])
	}
	if events, err := a.ParseLine(f["initializeResponse"]); err != nil || len(events) != 0 {
		t.Fatal(events, err)
	}
	if frames, err := a.RespondToLine(f["initializeResponse"]); err != nil || len(frames) != 0 {
		t.Fatal(frames, err)
	}
	frames, err = a.RespondToLine(f["threadResponse"])
	if err != nil || len(frames) != 1 {
		t.Fatal(frames, err)
	}
	equalJSON(t, frames[0], f["expectedTurn"])
	if frames, err := a.RespondToLine(f["threadStarted"]); err != nil || len(frames) != 0 {
		t.Fatal(frames, err)
	}
	if _, err := a.ParseLine(f["turnStarted"]); err != nil {
		t.Fatal(err)
	}
	steer, err := a.SteerMessage("", "change")
	if err != nil {
		t.Fatal(err)
	}
	equalJSON(t, steer, f["expectedSteer"])
	follow, err := a.SteerMessage("follow_up", "next")
	if err != nil {
		t.Fatal(err)
	}
	equalJSON(t, follow, f["expectedFollow"])
	abort, err := a.AbortMessage()
	if err != nil {
		t.Fatal(err)
	}
	equalJSON(t, abort, f["expectedAbort"])
	if _, err := a.SteerMessage("bad", ""); err == nil {
		t.Fatal("expected mode error")
	}
	spec.SessionID = "thread-1"
	frames, err = a.InitMessages(spec)
	if err != nil || len(frames) != 4 {
		t.Fatal(frames, err)
	}
	equalJSON(t, frames[2], f["expectedResume"])
	equalJSON(t, frames[3], f["expectedResumeTurn"])
	if frames, err = a.RespondToLine(f["threadResponse"]); err != nil || len(frames) != 0 {
		t.Fatal(frames, err)
	}
	a = New()
	spec.SessionID = ""
	_, _ = a.InitMessages(spec)
	frames, err = a.RespondToLine(f["threadStarted"])
	if err != nil || len(frames) != 1 {
		t.Fatal(frames, err)
	}
	equalJSON(t, frames[0], f["expectedTurn"])
}
func TestEvents(t *testing.T) {
	f := fixtures(t)
	a := New()
	_, _ = a.InitMessages(adapter.JobSpec{})
	_, _ = a.ParseLine(f["threadResponse"])
	for _, tc := range []struct {
		key, kind string
		quota     bool
		urls      int
	}{
		{"threadStarted", "progress", false, 0}, {"turnStarted", "progress", false, 0}, {"delta", "assistant", false, 2}, {"assistantCompleted", "assistant", false, 1}, {"toolStarted", "tool", false, 0}, {"toolCompleted", "tool", false, 0}, {"rateNormal", "progress", false, 0}, {"rateExhausted", "quota", true, 0}, {"errorCode", "quota", true, 0}, {"errorText", "quota", true, 0}, {"turnFailed", "quota", true, 0}, {"turnCompleted", "progress", false, 0},
	} {
		t.Run(tc.key, func(t *testing.T) {
			events, err := a.ParseLine(f[tc.key])
			if err != nil || len(events) != 1 {
				t.Fatal(events, err)
			}
			e := events[0]
			if e.Kind != tc.kind || e.IsQuotaError != tc.quota || len(e.URLs) != tc.urls {
				t.Fatalf("%+v", e)
			}
			if tc.key == "delta" && (e.URLs[0].Kind != "pr_url" || e.URLs[1].Kind != "ci_url") {
				t.Fatal(e.URLs)
			}
		})
	}
	if _, err := a.ParseLine([]byte("{")); err == nil {
		t.Fatal("expected invalid JSON error")
	}
	if _, err := a.RespondToLine([]byte("{")); err == nil {
		t.Fatal("expected invalid JSON error")
	}
}
func TestCheckBinary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "codex")
	if err := os.WriteFile(path, []byte("#!/bin/sh\nprintf ' codex-cli 0.172.0  \\nsecond line\\n'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	a := NewWithBin(path)
	v, err := a.CheckBinary(context.Background())
	if err != nil || v != "codex-cli 0.172.0" {
		t.Fatal(v, err)
	}
	bin, _, _ := a.BuildCommand(adapter.JobSpec{})
	if bin != path {
		t.Fatal(bin)
	}
	if _, err := NewWithBin(filepath.Join(t.TempDir(), "missing")).CheckBinary(context.Background()); err == nil {
		t.Fatal("expected error")
	}
}

func TestTurnCompleted(t *testing.T) {
	a := New()
	evs, err := a.ParseLine([]byte(`{"method":"turn/completed","params":{"turn":{"status":"completed"}}}`))
	if err != nil || len(evs) != 1 || !evs[0].TurnComplete {
		t.Fatalf("%+v %v", evs, err)
	}
}
