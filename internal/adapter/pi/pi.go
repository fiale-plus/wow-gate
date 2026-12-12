// Package pi implements the adapter for `pi --mode rpc`
// (@earendil-works/pi-coding-agent).
package pi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"

	"github.com/fiale-plus/wow-gate/internal/adapter"
)

// Adapter drives pi in RPC mode.
type Adapter struct{ bin string }

var _ adapter.Adapter = (*Adapter)(nil)

// New returns an adapter using the "pi" binary.
func New() *Adapter { return NewWithBin("pi") }

// NewWithBin returns an adapter using a custom binary name.
func NewWithBin(bin string) *Adapter {
	if bin == "" {
		bin = "pi"
	}
	return &Adapter{bin: bin}
}

func (a *Adapter) Name() string { return "pi" }

func (a *Adapter) CheckBinary(ctx context.Context) (string, error) {
	out, err := exec.CommandContext(ctx, a.bin, "--version").Output()
	if err != nil {
		return "", fmt.Errorf("pi --version: %w", err)
	}
	s := strings.TrimSpace(string(out))
	if i := strings.IndexAny(s, "\r\n"); i >= 0 {
		s = strings.TrimSpace(s[:i])
	}
	return s, nil
}

// BuildCommand builds the pi invocation. pi resumes with --session (not
// --resume); --no-session in ExtraArgs is dropped when resuming.
func (a *Adapter) BuildCommand(spec adapter.JobSpec) (string, []string, []string) {
	args := []string{"--mode", "rpc"}
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	if spec.Effort != "" {
		args = append(args, "--thinking", spec.Effort)
	}
	if spec.SessionID != "" {
		args = append(args, "--session", spec.SessionID)
	}
	for _, x := range spec.ExtraArgs {
		if spec.SessionID != "" && x == "--no-session" {
			continue
		}
		args = append(args, x)
	}
	return a.bin, args, append([]string(nil), spec.Env...)
}

func (a *Adapter) InitMessages(spec adapter.JobSpec) ([][]byte, error) {
	m1, err := json.Marshal(map[string]any{"type": "get_state", "id": "init-state"})
	if err != nil {
		return nil, err
	}
	m2, err := json.Marshal(map[string]any{"type": "prompt", "message": spec.Prompt, "id": "init-prompt"})
	if err != nil {
		return nil, err
	}
	return [][]byte{m1, m2}, nil
}

func (a *Adapter) SteerMessage(mode, text string) ([]byte, error) {
	switch mode {
	case "", "steer":
		return json.Marshal(map[string]any{"type": "steer", "message": text})
	case "follow_up":
		return json.Marshal(map[string]any{"type": "follow_up", "message": text})
	default:
		return nil, fmt.Errorf("pi: unsupported steer mode %q", mode)
	}
}

func (a *Adapter) AbortMessage() ([]byte, error) {
	return json.Marshal(map[string]any{"type": "abort"})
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

func errString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case map[string]any:
		return str(t, "message", "error")
	}
	return ""
}

func retryAfter(m map[string]any) int {
	for _, k := range []string{"retry_after", "retryAfter"} {
		if f, ok := m[k].(float64); ok && f > 0 {
			return int(f)
		}
	}
	for _, nested := range []string{"error", "errorMessage"} {
		if sm := sub(m, nested); sm != nil {
			if n := retryAfter(sm); n > 0 {
				return n
			}
		}
	}
	return 0
}

func errEvent(m map[string]any, text string) adapter.NormalizedEvent {
	if adapter.IsQuotaText(text) {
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
		if ok, has := m["success"].(bool); has && !ok {
			text := errString(m["error"])
			if text == "" {
				if cmd := str(m, "command"); cmd != "" {
					text = "pi command failed: " + cmd
				} else {
					text = "pi command failed"
				}
			}
			return append(out, errEvent(m, text)), nil
		}
		ev := adapter.NormalizedEvent{Kind: "state", Text: str(m, "command")}
		if d := sub(m, "data"); d != nil {
			ev.SessionID = str(d, "sessionId", "session_id")
		}
		out = append(out, ev)
	case "message_update":
		ame := sub(m, "assistantMessageEvent")
		if ame == nil {
			break
		}
		switch ame["type"] {
		case "text_delta", "thinking_delta":
			// Progress only: the authoritative Summary comes from message_end.
			if d := str(ame, "delta"); d != "" {
				out = append(out, adapter.NormalizedEvent{Kind: "progress", Text: d})
			}
		}
	case "message_end":
		msg := sub(m, "message")
		if msg == nil || msg["role"] != "assistant" {
			break
		}
		var sb strings.Builder
		if blocks, ok := msg["content"].([]any); ok {
			for _, b := range blocks {
				if bm, ok := b.(map[string]any); ok && bm["type"] == "text" {
					if t, ok := bm["text"].(string); ok {
						sb.WriteString(t)
					}
				}
			}
		} else if s, ok := msg["content"].(string); ok {
			sb.WriteString(s)
		}
		if t := sb.String(); strings.TrimSpace(t) != "" {
			out = append(out, adapter.NormalizedEvent{Kind: "assistant", Text: t, URLs: adapter.ExtractURLs(t)})
		}
		if em := errString(msg["errorMessage"]); em != "" || msg["stopReason"] == "error" {
			if em == "" {
				em = "assistant stopped with error"
			}
			out = append(out, errEvent(msg, em))
		}
	case "tool_execution_start", "tool_execution_update", "tool_execution_end":
		name := str(m, "toolName", "tool_name")
		status := "start"
		switch typ {
		case "tool_execution_update":
			status = "update"
		case "tool_execution_end":
			status = "end"
			if b, ok := m["isError"].(bool); ok && b {
				status = "error"
			}
		}
		data := map[string]any{"type": typ, "tool": name, "status": status}
		if v, ok := m["toolCallId"]; ok {
			data["toolCallId"] = v
		}
		out = append(out, adapter.NormalizedEvent{Kind: "tool", Text: strings.TrimSpace(name + " " + status), Data: data})
	case "agent_settled":
		out = append(out, adapter.NormalizedEvent{Kind: "state", Text: "agent_settled", TurnComplete: true})
	case "agent_start", "agent_end":
		out = append(out, adapter.NormalizedEvent{Kind: "state", Text: typ})
	case "turn_start", "turn_end":
		out = append(out, adapter.NormalizedEvent{Kind: "progress", Text: typ})
	case "message_start":
		// noisy; ignored
	default:
		b, _ := json.Marshal(m)
		out = append(out, adapter.NormalizedEvent{Kind: "progress", Text: string(b)})
	}
	return out, nil
}
