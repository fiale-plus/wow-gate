// Package omp implements the adapter for `omp --mode rpc`.
package omp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"sync/atomic"

	"github.com/fiale-plus/wow-gate/internal/adapter"
)

// Adapter drives omp in RPC mode.
type Adapter struct {
	bin string
	seq atomic.Int64
}

var _ adapter.Adapter = (*Adapter)(nil)

// New returns an adapter using the "omp" binary.
func New() *Adapter { return NewWithBin("omp") }

// NewWithBin returns an adapter using a custom binary name.
func NewWithBin(bin string) *Adapter {
	if bin == "" {
		bin = "omp"
	}
	return &Adapter{bin: bin}
}

func (a *Adapter) Name() string { return "omp" }

func (a *Adapter) CheckBinary(ctx context.Context) (string, error) {
	out, err := exec.CommandContext(ctx, a.bin, "--version").Output()
	if err != nil {
		return "", fmt.Errorf("omp --version: %w", err)
	}
	s := strings.TrimSpace(string(out))
	if i := strings.IndexAny(s, "\r\n"); i >= 0 {
		s = strings.TrimSpace(s[:i])
	}
	return s, nil
}

func (a *Adapter) BuildCommand(spec adapter.JobSpec) (string, []string, []string) {
	args := []string{"--mode", "rpc"}
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	if spec.Effort != "" {
		args = append(args, "--thinking", spec.Effort)
	}
	if spec.SessionID != "" {
		args = append(args, "--resume", spec.SessionID)
	}
	args = append(args, spec.ExtraArgs...)
	env := append([]string(nil), spec.Env...)
	return a.bin, args, env
}

func (a *Adapter) InitMessages(spec adapter.JobSpec) ([][]byte, error) {
	m1, err := json.Marshal(map[string]any{"type": "get_state", "id": "init-state"})
	if err != nil {
		return nil, err
	}
	m2, err := json.Marshal(map[string]any{"type": "prompt", "id": "init-prompt", "message": spec.Prompt})
	if err != nil {
		return nil, err
	}
	return [][]byte{m1, m2}, nil
}

func (a *Adapter) SteerMessage(mode, text string) ([]byte, error) {
	n := a.seq.Add(1)
	switch mode {
	case "", "steer":
		return json.Marshal(map[string]any{"type": "steer", "id": fmt.Sprintf("steer-%d", n), "message": text})
	case "follow_up":
		return json.Marshal(map[string]any{"type": "follow_up", "id": fmt.Sprintf("followup-%d", n), "message": text})
	}
	return nil, fmt.Errorf("omp: unsupported steer mode %q", mode)
}

func (a *Adapter) AbortMessage() ([]byte, error) {
	return json.Marshal(map[string]any{"type": "abort", "id": "abort"})
}

func str(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok && s != "" {
			return s
		}
	}
	return ""
}

func sub(m map[string]any, k string) map[string]any {
	s, _ := m[k].(map[string]any)
	return s
}

func sessionID(m map[string]any) string {
	if s := str(m, "sessionId", "session_id"); s != "" {
		return s
	}
	if d := sub(m, "data"); d != nil {
		return str(d, "sessionId", "session_id")
	}
	return ""
}

func contentText(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var sb strings.Builder
		for _, it := range c {
			if im, ok := it.(map[string]any); ok && (im["type"] == nil || im["type"] == "text") {
				if t, ok := im["text"].(string); ok {
					sb.WriteString(t)
				}
			}
		}
		return sb.String()
	}
	return ""
}

func assistantText(m map[string]any) string {
	if s := str(m, "delta", "text", "final_text"); s != "" {
		return s
	}
	if ev := sub(m, "assistantMessageEvent"); ev != nil {
		if s := str(ev, "delta"); s != "" {
			return s
		}
	}
	if msg := sub(m, "message"); msg != nil {
		return contentText(msg["content"])
	}
	return ""
}

func errText(m map[string]any) string {
	for _, k := range []string{"error", "message", "msg"} {
		switch v := m[k].(type) {
		case string:
			if v != "" {
				return v
			}
		case map[string]any:
			if s := str(v, "message", "error"); s != "" {
				return s
			}
		}
	}
	return ""
}

func retryAfter(m map[string]any) int {
	for _, k := range []string{"retry_after", "retryAfter"} {
		if f, ok := m[k].(float64); ok {
			return int(f)
		}
	}
	return 0
}

func errEvent(m map[string]any, text string, forceQuota bool) adapter.NormalizedEvent {
	if forceQuota || adapter.IsQuotaText(text) {
		return adapter.NormalizedEvent{Kind: "quota", Text: text, IsQuotaError: true, QuotaRetryAfterSec: retryAfter(m)}
	}
	return adapter.NormalizedEvent{Kind: "stderr", Text: text}
}

func (a *Adapter) ParseLine(line []byte) ([]adapter.NormalizedEvent, error) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 {
		return nil, nil
	}
	var m map[string]any
	if err := json.Unmarshal(line, &m); err != nil || m == nil {
		return []adapter.NormalizedEvent{{Kind: "progress", Text: string(line)}}, nil
	}
	typ, _ := m["type"].(string)
	var out []adapter.NormalizedEvent
	switch typ {
	case "response":
		if sid := sessionID(m); sid != "" {
			out = append(out, adapter.NormalizedEvent{Kind: "state", SessionID: sid})
		}
		if ok, has := m["success"].(bool); has && !ok {
			out = append(out, errEvent(m, errText(m), false))
		}
	case "session", "state", "init":
		out = append(out, adapter.NormalizedEvent{Kind: "state", SessionID: sessionID(m)})
	case "message_update", "assistant", "assistant_message", "text_delta":
		if t := assistantText(m); t != "" {
			out = append(out, adapter.NormalizedEvent{Kind: "assistant", Text: t, URLs: adapter.ExtractURLs(t)})
		}
	case "prompt_result":
		if t := assistantText(m); t != "" {
			out = append(out, adapter.NormalizedEvent{Kind: "assistant", Text: t, URLs: adapter.ExtractURLs(t)})
		}
		out = append(out, adapter.NormalizedEvent{Kind: "progress", Text: "prompt_result", TurnComplete: true})
	case "tool_execution_start", "tool_execution_end", "tool_call", "tool_result":
		name := str(m, "toolName", "tool_name", "name", "tool")
		status := str(m, "status")
		if status == "" {
			switch typ {
			case "tool_execution_start", "tool_call":
				status = "start"
			default:
				status = "end"
			}
			if b, ok := m["isError"].(bool); ok && b {
				status = "error"
			}
		}
		data := map[string]any{"type": typ, "tool": name, "status": status}
		for _, k := range []string{"toolCallId", "args", "input", "result", "output"} {
			if v, ok := m[k]; ok {
				data[k] = v
			}
		}
		out = append(out, adapter.NormalizedEvent{Kind: "tool", Text: strings.TrimSpace(name + " " + status), Data: data})
	case "error", "rate_limit", "quota_error":
		out = append(out, errEvent(m, errText(m), typ != "error"))
	case "agent_end", "turn_end", "progress":
		text := str(m, "text", "status")
		if text == "" {
			text = typ
		}
		out = append(out, adapter.NormalizedEvent{Kind: "progress", Text: text})
		out[len(out)-1].TurnComplete = typ == "agent_end"
		if et := errText(m); et != "" && typ != "progress" {
			out = append(out, errEvent(m, et, false))
		}
		if msgs, ok := m["messages"].([]any); ok {
			for _, it := range msgs {
				if mm, ok := it.(map[string]any); ok {
					if e := str(mm, "errorMessage", "error"); e != "" {
						out = append(out, errEvent(mm, e, false))
					}
				}
			}
		}
	default:
		b, _ := json.Marshal(m)
		out = append(out, adapter.NormalizedEvent{Kind: "progress", Text: string(b)})
	}
	return out, nil
}
