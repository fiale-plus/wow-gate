package pi

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/fiale-plus/wow-gate/internal/adapter"
)

func parse(t *testing.T, s string) []adapter.NormalizedEvent {
	t.Helper()
	evs, err := New().ParseLine([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return evs
}

func TestNameAndCheckBinary(t *testing.T) {
	if New().Name() != "pi" {
		t.Fatal("name")
	}
	if _, err := NewWithBin("/nonexistent/pi-bin").CheckBinary(context.Background()); err == nil {
		t.Fatal("expected error")
	}
}

func TestBuildCommand(t *testing.T) {
	a := New()
	bin, args, env := a.BuildCommand(adapter.JobSpec{Model: "m", Effort: "high", Env: []string{"A=1"},
		ExtraArgs: []string{"--no-extensions", "--tools", "read,bash", "--no-session"}})
	want := []string{"--mode", "rpc", "--model", "m", "--thinking", "high", "--no-extensions", "--tools", "read,bash", "--no-session"}
	if bin != "pi" || !reflect.DeepEqual(args, want) || !reflect.DeepEqual(env, []string{"A=1"}) {
		t.Fatalf("got %s %v %v", bin, args, env)
	}
	_, args, _ = a.BuildCommand(adapter.JobSpec{SessionID: "s1", ExtraArgs: []string{"--no-session", "--no-skills"}})
	want = []string{"--mode", "rpc", "--session", "s1", "--no-skills"}
	if !reflect.DeepEqual(args, want) {
		t.Fatalf("resume args: %v", args)
	}
	_, args, _ = a.BuildCommand(adapter.JobSpec{})
	if !reflect.DeepEqual(args, []string{"--mode", "rpc"}) {
		t.Fatalf("base args: %v", args)
	}
}

func TestMessages(t *testing.T) {
	a := New()
	fr, err := a.InitMessages(adapter.JobSpec{Prompt: "hi"})
	if err != nil || len(fr) != 2 {
		t.Fatal(err, fr)
	}
	var m0, m1 map[string]any
	_ = json.Unmarshal(fr[0], &m0)
	_ = json.Unmarshal(fr[1], &m1)
	if m0["type"] != "get_state" || m0["id"] != "init-state" || m1["type"] != "prompt" || m1["message"] != "hi" || m1["id"] != "init-prompt" {
		t.Fatalf("%v %v", m0, m1)
	}
	b, _ := a.SteerMessage("follow_up", "x")
	if string(b) != `{"message":"x","type":"follow_up"}` {
		t.Fatal(string(b))
	}
	b, _ = a.SteerMessage("steer", "y")
	if string(b) != `{"message":"y","type":"steer"}` {
		t.Fatal(string(b))
	}
	b, _ = a.SteerMessage("", "z")
	if string(b) != `{"message":"z","type":"steer"}` {
		t.Fatal(string(b))
	}
	if _, err := a.SteerMessage("invalid", "z"); err == nil {
		t.Fatal("expected error for invalid steer mode")
	}
	b, _ = a.AbortMessage()
	if string(b) != `{"type":"abort"}` {
		t.Fatal(string(b))
	}
}

func TestParseResponses(t *testing.T) {
	evs := parse(t, `{"id":"s1","type":"response","command":"get_state","success":true,"data":{"sessionId":"sess-9"}}`)
	if len(evs) != 1 || evs[0].Kind != "state" || evs[0].SessionID != "sess-9" || evs[0].TurnComplete {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}`)
	if len(evs) != 1 || evs[0].Kind != "state" {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"response","command":"prompt","success":false,"error":"429 rate limit exceeded"}`)
	if len(evs) != 1 || evs[0].Kind != "quota" || !evs[0].IsQuotaError {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"response","command":"prompt","success":false,"error":"bad thing"}`)
	if len(evs) != 1 || evs[0].Kind != "stderr" || evs[0].Text != "bad thing" {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"response","command":"prompt","success":false,"error":{"message":"429 rate limit","retry_after":42}}`)
	if len(evs) != 1 || evs[0].Kind != "quota" || !evs[0].IsQuotaError || evs[0].QuotaRetryAfterSec != 42 {
		t.Fatalf("nested quota error: %+v", evs)
	}
	evs = parse(t, `{"type":"response","success":false}`)
	if len(evs) != 1 || evs[0].Kind != "stderr" || evs[0].Text != "pi command failed" {
		t.Fatalf("empty command fallback: %+v", evs)
	}
}

func TestParseStreamingAndFinal(t *testing.T) {
	evs := parse(t, `{"type":"message_update","assistantMessageEvent":{"type":"thinking_delta","delta":"hmm"}}`)
	if len(evs) != 1 || evs[0].Kind != "progress" || evs[0].Text != "hmm" {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"ok"}}`)
	if len(evs) != 1 || evs[0].Kind != "progress" || evs[0].Text != "ok" {
		t.Fatalf("text delta must not be assistant: %+v", evs)
	}
	for _, s := range []string{
		`{"type":"message_update","assistantMessageEvent":{"type":"thinking_start"}}`,
		`{"type":"message_update","assistantMessageEvent":{"type":"text_end","content":"x"}}`,
		`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":""}}`,
	} {
		if evs := parse(t, s); len(evs) != 0 {
			t.Fatalf("%s -> %+v", s, evs)
		}
	}
	evs = parse(t, `{"type":"message_end","message":{"role":"assistant","content":[{"type":"thinking","thinking":"t"},{"type":"text","text":"Hello "},{"type":"text","text":"world https://github.com/o/r/pull/1"}],"stopReason":"stop"}}`)
	if len(evs) != 1 || evs[0].Kind != "assistant" || evs[0].Text != "Hello world https://github.com/o/r/pull/1" {
		t.Fatalf("%+v", evs)
	}
	for _, s := range []string{
		`{"type":"message_end","message":{"role":"user","content":[{"type":"text","text":"p"}]}}`,
		`{"type":"message_end","message":{"role":"system","content":"s"}}`,
		`{"type":"message_start","message":{"role":"assistant"}}`,
	} {
		if evs := parse(t, s); len(evs) != 0 {
			t.Fatalf("%s -> %+v", s, evs)
		}
	}
}

func TestParseMessageEndErrors(t *testing.T) {
	evs := parse(t, `{"type":"message_end","message":{"role":"assistant","content":[],"stopReason":"error","errorMessage":"429 quota exceeded"}}`)
	if len(evs) != 1 || evs[0].Kind != "quota" || !evs[0].IsQuotaError {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"partial"}],"stopReason":"error","errorMessage":"boom"}}`)
	if len(evs) != 2 || evs[0].Kind != "assistant" || evs[1].Kind != "stderr" || evs[1].Text != "boom" {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"message_end","message":{"role":"assistant","content":[],"stopReason":"error"}}`)
	if len(evs) != 1 || evs[0].Kind != "stderr" {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"message_end","message":{"role":"assistant","content":"plain string","stopReason":"stop"}}`)
	if len(evs) != 1 || evs[0].Kind != "assistant" || evs[0].Text != "plain string" {
		t.Fatalf("string content: %+v", evs)
	}
	evs = parse(t, `{"type":"message_end","message":{"role":"assistant","content":[],"stopReason":"error","errorMessage":{"message":"429 quota exceeded","retryAfter":15}}}`)
	if len(evs) != 1 || evs[0].Kind != "quota" || !evs[0].IsQuotaError || evs[0].QuotaRetryAfterSec != 15 {
		t.Fatalf("map errorMessage: %+v", evs)
	}
}

func TestParseToolsAndLifecycle(t *testing.T) {
	evs := parse(t, `{"type":"tool_execution_start","toolCallId":"c1","toolName":"bash","args":{"command":"ls"}}`)
	if len(evs) != 1 || evs[0].Kind != "tool" || evs[0].Text != "bash start" {
		t.Fatalf("%+v", evs)
	}
	if _, leaked := evs[0].Data["args"]; leaked {
		t.Fatal("tool args must not be recorded")
	}
	evs = parse(t, `{"type":"tool_execution_update","toolName":"bash"}`)
	if len(evs) != 1 || evs[0].Text != "bash update" {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"tool_execution_end","toolName":"bash","isError":true}`)
	if len(evs) != 1 || evs[0].Text != "bash error" {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"tool_execution_end","toolName":"read","isError":false}`)
	if len(evs) != 1 || evs[0].Text != "read end" {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"agent_settled","aborted":false}`)
	if len(evs) != 1 || evs[0].Kind != "state" || !evs[0].TurnComplete {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"agent_settled","aborted":true}`)
	if len(evs) != 1 || evs[0].Kind != "state" || !evs[0].TurnComplete {
		t.Fatalf("aborted settlement must still close stdin: %+v", evs)
	}
	for _, typ := range []string{"agent_start", "turn_start", "turn_end", "agent_end"} {
		evs = parse(t, `{"type":"`+typ+`"}`)
		if len(evs) != 1 || evs[0].TurnComplete || (evs[0].Kind != "state" && evs[0].Kind != "progress") {
			t.Fatalf("%s: %+v", typ, evs)
		}
	}
}

func TestParseNonJSONAndEmpty(t *testing.T) {
	evs := parse(t, "not json at all")
	if len(evs) != 1 || evs[0].Kind != "progress" || evs[0].Text != "not json at all" {
		t.Fatalf("%+v", evs)
	}
	if evs := parse(t, "   "); len(evs) != 0 {
		t.Fatalf("%+v", evs)
	}
	evs = parse(t, `{"type":"mystery"}`)
	if len(evs) != 1 || evs[0].Kind != "progress" {
		t.Fatalf("%+v", evs)
	}
}
