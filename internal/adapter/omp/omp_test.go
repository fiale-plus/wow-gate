package omp

import (
	"bufio"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/fiale-plus/wow-gate/internal/adapter"
)

func TestGoldenEvents(t *testing.T) {
	f, err := os.Open("testdata/events.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	a := New()
	var all [][]adapter.NormalizedEvent
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		evs, err := a.ParseLine(sc.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, evs)
	}
	if len(all) != 6 {
		t.Fatalf("got %d lines", len(all))
	}
	if e := all[0]; len(e) != 1 || e[0].Kind != "state" || e[0].SessionID != "sess-123" {
		t.Errorf("session: %+v", e)
	}
	e := all[1]
	if len(e) != 1 || e[0].Kind != "assistant" || len(e[0].URLs) != 2 || e[0].URLs[0].Kind != "pr_url" || e[0].URLs[1].Kind != "ci_url" {
		t.Errorf("assistant: %+v", e)
	}
	if e := all[2]; len(e) != 1 || e[0].Kind != "tool" || e[0].Text != "bash start" {
		t.Errorf("tool start: %+v", e)
	}
	if e := all[3]; len(e) != 1 || e[0].Kind != "tool" || e[0].Text != "bash end" {
		t.Errorf("tool end: %+v", e)
	}
	if e := all[4]; len(e) != 1 || e[0].Kind != "quota" || !e[0].IsQuotaError {
		t.Errorf("quota: %+v", e)
	}
	if e := all[5]; len(e) != 1 || !e[0].IsQuotaError || e[0].QuotaRetryAfterSec != 30 {
		t.Errorf("rate_limit: %+v", e)
	}
}

func TestParseMisc(t *testing.T) {
	a := New()
	if e, _ := a.ParseLine([]byte("  \n")); e != nil {
		t.Error("blank")
	}
	if e, _ := a.ParseLine([]byte(" hello ")); len(e) != 1 || e[0].Kind != "progress" || e[0].Text != "hello" {
		t.Errorf("plain: %+v", e)
	}
	if e, _ := a.ParseLine([]byte(`{"type":"weird","x":1}`)); len(e) != 1 || e[0].Kind != "progress" {
		t.Errorf("unknown: %+v", e)
	}
	if e, _ := a.ParseLine([]byte(`{"type":"error","message":"boom"}`)); len(e) != 1 || e[0].Kind != "stderr" {
		t.Errorf("error: %+v", e)
	}
	if e, _ := a.ParseLine([]byte(`{"type":"assistant","message":{"content":[{"type":"text","text":"hi"}]}}`)); len(e) != 1 || e[0].Text != "hi" {
		t.Errorf("content array: %+v", e)
	}
}

func TestBuildAndMessages(t *testing.T) {
	a := New()
	bin, args, env := a.BuildCommand(adapter.JobSpec{Model: "m", Effort: "high", SessionID: "s1", Env: []string{"A=B"}})
	if bin != "omp" || !reflect.DeepEqual(args, []string{"--mode", "rpc", "--model", "m", "--thinking", "high", "--resume", "s1"}) || !reflect.DeepEqual(env, []string{"A=B"}) {
		t.Errorf("%v %v %v", bin, args, env)
	}
	_, args, _ = a.BuildCommand(adapter.JobSpec{})
	if !reflect.DeepEqual(args, []string{"--mode", "rpc"}) {
		t.Errorf("%v", args)
	}
	msgs, err := a.InitMessages(adapter.JobSpec{Prompt: "do it"})
	if err != nil || len(msgs) != 2 || string(msgs[0]) != `{"id":"init-state","type":"get_state"}` || string(msgs[1]) != `{"id":"init-prompt","message":"do it","type":"prompt"}` {
		t.Errorf("%q %v", msgs, err)
	}
	b, _ := a.SteerMessage("", "x")
	if string(b) != `{"id":"steer-1","message":"x","type":"steer"}` {
		t.Error(string(b))
	}
	b, _ = a.SteerMessage("follow_up", "y")
	if string(b) != `{"id":"followup-2","message":"y","type":"follow_up"}` {
		t.Error(string(b))
	}
	if _, err := a.SteerMessage("bogus", "z"); err == nil {
		t.Error("want error")
	}
	b, _ = a.AbortMessage()
	if string(b) != `{"id":"abort","type":"abort"}` {
		t.Error(string(b))
	}
}

func TestCheckBinary(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "fakeomp")
	if err := os.WriteFile(p, []byte("#!/bin/sh\necho omp/19.4.1\necho extra\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	v, err := NewWithBin(p).CheckBinary(ctx)
	if err != nil || v != "omp/19.4.1" {
		t.Errorf("%q %v", v, err)
	}
	if _, err := NewWithBin(filepath.Join(dir, "missing")).CheckBinary(ctx); err == nil {
		t.Error("want error")
	}
}

func TestTurnComplete(t *testing.T) {
	a := New()
	for _, l := range []string{`{"type":"prompt_result","text":"hi"}`, `{"type":"prompt_result"}`, `{"type":"agent_end"}`} {
		evs, _ := a.ParseLine([]byte(l))
		done := false
		for _, e := range evs {
			done = done || e.TurnComplete
		}
		if !done {
			t.Errorf("%s: no TurnComplete: %+v", l, evs)
		}
	}
	evs, _ := a.ParseLine([]byte(`{"type":"turn_end"}`))
	for _, e := range evs {
		if e.TurnComplete {
			t.Errorf("turn_end must not complete: %+v", evs)
		}
	}
}
