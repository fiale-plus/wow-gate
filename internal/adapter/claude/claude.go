// Package claude implements the adapter for `claude -p` bidirectional stream-json.
package claude

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"

	"github.com/fiale-plus/wow-gate/internal/adapter"
)

// Adapter drives the Claude Code CLI.
type Adapter struct{ bin string }

var _ adapter.Adapter = (*Adapter)(nil)

// New returns an Adapter using "claude" from PATH.
func New() *Adapter { return &Adapter{bin: "claude"} }

// NewWithBin returns an Adapter using the given binary.
func NewWithBin(bin string) *Adapter { return &Adapter{bin: bin} }

func (a *Adapter) Name() string { return "claude" }

func (a *Adapter) CheckBinary(ctx context.Context) (string, error) {
	out, err := exec.CommandContext(ctx, a.bin, "--version").Output()
	if err != nil {
		return "", fmt.Errorf("claude --version: %w", err)
	}
	s := strings.TrimSpace(string(out))
	if i := strings.IndexAny(s, "\r\n"); i >= 0 {
		s = strings.TrimSpace(s[:i])
	}
	return s, nil
}

func (a *Adapter) BuildCommand(spec adapter.JobSpec) (string, []string, []string) {
	args := []string{"-p", "--output-format", "stream-json", "--input-format", "stream-json", "--verbose"}
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	if spec.SessionID != "" {
		args = append(args, "--resume", spec.SessionID)
	}
	if spec.Effort != "" {
		args = append(args, "--effort", spec.Effort)
	}
	args = append(args, spec.ExtraArgs...)
	env := append([]string(nil), spec.Env...)
	return a.bin, args, env
}

func userFrame(text string) ([]byte, error) {
	return json.Marshal(map[string]any{
		"type": "user",
		"message": map[string]any{
			"role":    "user",
			"content": []any{map[string]any{"type": "text", "text": text}},
		},
	})
}

func (a *Adapter) InitMessages(spec adapter.JobSpec) ([][]byte, error) {
	b, err := userFrame(spec.Prompt)
	if err != nil {
		return nil, err
	}
	return [][]byte{b}, nil
}

func (a *Adapter) SteerMessage(mode, text string) ([]byte, error) {
	switch mode {
	case "", "steer", "follow_up":
	default:
		return nil, fmt.Errorf("claude: unsupported steer mode %q", mode)
	}
	return userFrame(text)
}

// AbortMessage returns nil: Claude Code is aborted via SIGINT, then -PGID.
func (a *Adapter) AbortMessage() ([]byte, error) { return nil, nil }

func retryAfter(m map[string]any) int {
	for _, k := range []string{"retry_after", "retry_after_seconds", "retry_after_sec"} {
		if f, ok := m[k].(float64); ok && f > 0 {
			return int(f)
		}
	}
	if info, ok := m["rate_limit_info"].(map[string]any); ok && info != nil {
		return retryAfter(info)
	}
	return 0
}

func str(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case nil:
		return ""
	case []any:
		parts := make([]string, 0, len(t))
		for _, e := range t {
			if s := str(e); s != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, "; ")
	case map[string]any:
		if s, ok := t["text"].(string); ok {
			return s
		}
		if s, ok := t["message"].(string); ok {
			return s
		}
		b, _ := json.Marshal(t)
		return string(b)
	}
	return fmt.Sprint(v)
}

func errEvent(text string, m map[string]any) adapter.NormalizedEvent {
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
	sid, _ := m["session_id"].(string)
	var evs []adapter.NormalizedEvent
	assistantText := func(t string) {
		evs = append(evs, adapter.NormalizedEvent{Kind: "assistant", Text: t, URLs: adapter.ExtractURLs(t)})
	}

	switch typ {
	case "system":
		sub, _ := m["subtype"].(string)
		ev := adapter.NormalizedEvent{Kind: "state", SessionID: sid, Text: sub}
		if sid == "" {
			ev.Kind = "progress"
		}
		evs = append(evs, ev)
	case "assistant":
		if sid != "" {
			evs = append(evs, adapter.NormalizedEvent{Kind: "state", SessionID: sid})
		}
		msg, _ := m["message"].(map[string]any)
		blocks, _ := msg["content"].([]any)
		for _, b := range blocks {
			blk, _ := b.(map[string]any)
			bt, _ := blk["type"].(string)
			switch bt {
			case "text":
				if t, _ := blk["text"].(string); t != "" {
					assistantText(t)
				}
			case "tool_use":
				name, _ := blk["name"].(string)
				id, _ := blk["id"].(string)
				data := map[string]any{"id": id, "name": name}
				if in, ok := blk["input"]; ok {
					data["input"] = in
				}
				evs = append(evs, adapter.NormalizedEvent{Kind: "tool", Text: name, Data: data})
			case "thinking":
				evs = append(evs, adapter.NormalizedEvent{Kind: "progress", Text: "thinking"})
			}
		}
		if e, ok := m["error"]; ok && e != nil {
			txt := str(e)
			if txt != "" {
				if adapter.IsQuotaText(txt) {
					evs = append(evs, errEvent(txt, m))
				} else {
					evs = append(evs, adapter.NormalizedEvent{Kind: "stderr", Text: txt})
				}
			}
		}
	case "user":
		msg, _ := m["message"].(map[string]any)
		blocks, _ := msg["content"].([]any)
		for _, b := range blocks {
			blk, _ := b.(map[string]any)
			if bt, _ := blk["type"].(string); bt == "tool_result" {
				id, _ := blk["tool_use_id"].(string)
				isErr, _ := blk["is_error"].(bool)
				evs = append(evs, adapter.NormalizedEvent{Kind: "tool", Text: str(blk["content"]),
					Data: map[string]any{"tool_use_id": id, "is_error": isErr, "result": true}})
			}
		}
	case "stream_event", "content_block_delta":
		var d map[string]any
		if ev, ok := m["event"].(map[string]any); ok {
			d, _ = ev["delta"].(map[string]any)
		}
		if d == nil {
			d, _ = m["delta"].(map[string]any)
		}
		if t, _ := d["text"].(string); t != "" {
			assistantText(t)
		}
	case "result":
		sub, _ := m["subtype"].(string)
		isErr, _ := m["is_error"].(bool)
		res := str(m["result"])
		if isErr || sub == "error_during_execution" {
			txt := res
			if txt == "" {
				txt = str(m["error"])
			}
			if txt == "" {
				txt = str(m["errors"])
			}
			if txt == "" {
				txt = sub
			}
			ev := errEvent(txt, m)
			ev.SessionID = sid
			evs = append(evs, ev)
		} else if res != "" {
			ev := adapter.NormalizedEvent{Kind: "assistant", Text: res, URLs: adapter.ExtractURLs(res), SessionID: sid}
			evs = append(evs, ev)
		} else {
			evs = append(evs, adapter.NormalizedEvent{Kind: "progress", Text: "result", SessionID: sid})
		}
		evs[len(evs)-1].TurnComplete = true
	case "error", "rate_limit_event":
		txt := str(m["error"])
		if txt == "" {
			txt = str(m["message"])
		}
		if txt == "" {
			txt = typ
		}
		if typ == "rate_limit_event" {
			// only a quota problem if the event reports a non-allowed status
			status := ""
			if info, ok := m["rate_limit_info"].(map[string]any); ok {
				status, _ = info["status"].(string)
			}
			if status == "" || status == "allowed" {
				evs = append(evs, adapter.NormalizedEvent{Kind: "progress", Text: typ, SessionID: sid})
				break
			}
			txt = typ + ": " + status
		}
		ev := adapter.NormalizedEvent{Kind: "stderr", Text: txt}
		if adapter.IsQuotaText(txt) || typ == "rate_limit_event" {
			ev = adapter.NormalizedEvent{Kind: "quota", Text: txt, IsQuotaError: true, QuotaRetryAfterSec: retryAfter(m)}
		}
		ev.SessionID = sid
		evs = append(evs, ev)
	default:
		evs = append(evs, adapter.NormalizedEvent{Kind: "progress", Text: typ, SessionID: sid})
	}
	return evs, nil
}
