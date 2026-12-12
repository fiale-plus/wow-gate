// Package codex implements the codex app-server stdio protocol.
package codex

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"sync"

	"github.com/fiale-plus/wow-gate/internal/adapter"
)

type Adapter struct {
	mu               sync.Mutex
	bin              string
	threadID, turnID string
	pendingSpec      adapter.JobSpec
	turnSent         bool
	nextID           int
	threadRequestID  int
}

var _ adapter.Adapter = (*Adapter)(nil)

func New() *Adapter                  { return NewWithBin("codex") }
func NewWithBin(bin string) *Adapter { return &Adapter{bin: bin} }
func (a *Adapter) Name() string      { return "codex" }
func (a *Adapter) CheckBinary(ctx context.Context) (string, error) {
	b, err := exec.CommandContext(ctx, a.bin, "--version").Output()
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(strings.SplitN(string(b), "\n", 2)[0]), nil
}
func (a *Adapter) BuildCommand(spec adapter.JobSpec) (string, []string, []string) {
	args := append([]string{"app-server"}, spec.ExtraArgs...)
	return a.bin, args, append([]string(nil), spec.Env...)
}
func (a *Adapter) request(method string, params map[string]any) ([]byte, error) {
	a.nextID++
	return json.Marshal(map[string]any{"jsonrpc": "2.0", "id": a.nextID, "method": method, "params": params})
}
func settings(p map[string]any, s adapter.JobSpec) {
	if s.CWD != "" {
		p["cwd"] = s.CWD
	}
	if s.Model != "" {
		p["model"] = s.Model
	}
}
func input(text string) []map[string]string {
	return []map[string]string{{"type": "text", "text": text}}
}
func (a *Adapter) startTurn(text string) ([]byte, error) {
	p := map[string]any{"threadId": a.threadID, "input": input(text)}
	settings(p, a.pendingSpec)
	if a.pendingSpec.Effort != "" {
		p["effort"] = a.pendingSpec.Effort
	}
	return a.request("turn/start", p)
}
func (a *Adapter) InitMessages(spec adapter.JobSpec) ([][]byte, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.pendingSpec = spec
	a.threadID = spec.SessionID
	a.turnID = ""
	a.turnSent = false
	a.nextID = 0
	init, err := a.request("initialize", map[string]any{"clientInfo": map[string]string{"name": "wow-gate", "version": "0.1.0"}})
	if err != nil {
		return nil, err
	}
	notification := []byte(`{"jsonrpc":"2.0","method":"initialized"}`)
	p := map[string]any{}
	settings(p, spec)
	method := "thread/start"
	if spec.SessionID != "" {
		method = "thread/resume"
		p["threadId"] = spec.SessionID
	}
	thread, err := a.request(method, p)
	if err != nil {
		return nil, err
	}
	a.threadRequestID = a.nextID
	frames := [][]byte{init, notification, thread}
	if spec.SessionID != "" {
		turn, err := a.startTurn(spec.Prompt)
		if err != nil {
			return nil, err
		}
		a.turnSent = true
		frames = append(frames, turn)
	}
	return frames, nil
}

type message struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params map[string]any  `json:"params"`
	Result map[string]any  `json:"result"`
	Error  json.RawMessage `json:"error"`
}

func obj(m map[string]any, key string) map[string]any { v, _ := m[key].(map[string]any); return v }
func str(m map[string]any, key string) string         { v, _ := m[key].(string); return v }
func idFrom(m map[string]any, nested, flat string) string {
	if id := str(obj(m, nested), "id"); id != "" {
		return id
	}
	return str(m, flat)
}
func (a *Adapter) observe(m message) {
	if m.Method == "thread/started" {
		if id := idFrom(m.Params, "thread", "threadId"); id != "" {
			a.threadID = id
		}
	}
	var id int
	if len(m.ID) != 0 && json.Unmarshal(m.ID, &id) == nil && id == a.threadRequestID && m.Method == "" {
		if thread := idFrom(m.Result, "thread", "threadId"); thread != "" {
			a.threadID = thread
		}
	}
	if m.Method == "turn/started" {
		if id := idFrom(m.Params, "turn", "turnId"); id != "" {
			a.turnID = id
		}
	}
	if m.Method == "turn/completed" {
		id := idFrom(m.Params, "turn", "turnId")
		if id == "" || id == a.turnID {
			a.turnID = ""
		}
	}
}
func (a *Adapter) RespondToLine(line []byte) ([][]byte, error) {
	var m message
	if err := json.Unmarshal(line, &m); err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.observe(m)
	if !a.turnSent && a.threadID != "" && a.threadRequestID != 0 {
		frame, err := a.startTurn(a.pendingSpec.Prompt)
		if err != nil {
			return nil, err
		}
		a.turnSent = true
		return [][]byte{frame}, nil
	}
	return nil, nil
}
func (a *Adapter) SteerMessage(mode, text string) ([]byte, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch mode {
	case "", "steer":
		return a.request("turn/steer", map[string]any{"threadId": a.threadID, "expectedTurnId": a.turnID, "input": input(text)})
	case "follow_up":
		return a.startTurn(text)
	default:
		return nil, fmt.Errorf("unsupported steer mode %q", mode)
	}
}
func (a *Adapter) AbortMessage() ([]byte, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.request("turn/interrupt", map[string]any{"threadId": a.threadID, "turnId": a.turnID})
}
func errorEvent(v any) adapter.NormalizedEvent {
	b, _ := json.Marshal(v)
	text := string(b)
	if s, ok := v.(string); ok {
		text = s
	}
	quota := adapter.IsQuotaText(text)
	if m, ok := v.(map[string]any); ok {
		if code, ok := m["code"].(float64); ok && (code == 429 || code == -32029) {
			quota = true
		}
		if s := str(m, "message"); s != "" {
			text = s
		}
	}
	kind := "stderr"
	if quota {
		kind = "quota"
	}
	return adapter.NormalizedEvent{Kind: kind, Text: text, IsQuotaError: quota}
}

// exhausted detects explicit exhaustion and fully used percentage windows, not ordinary counters.
func exhausted(v any) bool {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			key := strings.ToLower(k)
			if (key == "exhausted" || key == "exceeded" || key == "is_exhausted" || key == "isexhausted") && val == true {
				return true
			}
			if key == "usedpercent" || key == "used_percent" {
				if n, ok := val.(float64); ok && n >= 100 {
					return true
				}
			}
			if exhausted(val) {
				return true
			}
		}
	case []any:
		for _, val := range x {
			if exhausted(val) {
				return true
			}
		}
	case string:
		return adapter.IsQuotaText(x)
	}
	return false
}
func (a *Adapter) ParseLine(line []byte) ([]adapter.NormalizedEvent, error) {
	var m message
	if err := json.Unmarshal(line, &m); err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.observe(m)
	if len(m.Error) > 0 && string(m.Error) != "null" {
		var e any
		if err := json.Unmarshal(m.Error, &e); err != nil {
			return nil, err
		}
		return []adapter.NormalizedEvent{errorEvent(e)}, nil
	}
	event := adapter.NormalizedEvent{SessionID: a.threadID, Data: m.Params}
	switch m.Method {
	case "error":
		e := any(obj(m.Params, "error"))
		if e == nil || obj(m.Params, "error") == nil {
			e = m.Params
		}
		ev := errorEvent(e)
		ev.SessionID = a.threadID
		ev.Data = m.Params
		return []adapter.NormalizedEvent{ev}, nil
	case "thread/started", "turn/started":
		event.Kind = "progress"
	case "turn/completed":
		turn := obj(m.Params, "turn")
		status := str(turn, "status")
		if e := turn["error"]; e != nil {
			ev := errorEvent(e)
			ev.SessionID = a.threadID
			ev.Data = m.Params
			ev.TurnComplete = true
			return []adapter.NormalizedEvent{ev}, nil
		}
		if status == "failed" {
			event.Kind = "stderr"
			event.Text = status
		} else {
			event.Kind = "progress"
			event.Text = status
		}
		event.TurnComplete = true
	case "item/agentMessage/delta":
		event.Kind = "assistant"
		event.Text = str(m.Params, "delta")
		event.URLs = adapter.ExtractURLs(event.Text)
	case "item/completed":
		item := obj(m.Params, "item")
		typ := strings.ToLower(str(item, "type"))
		if typ == "agentmessage" {
			event.Kind = "assistant"
			event.Text = str(item, "text")
			event.URLs = adapter.ExtractURLs(event.Text)
		} else if typ == "commandexecution" || typ == "filechange" || typ == "mcptoolcall" || strings.Contains(typ, "tool") {
			event.Kind = "tool"
		} else {
			return nil, nil
		}
	case "item/started", "item/commandExecution/outputDelta", "item/fileChange/outputDelta", "item/mcpToolCall/progress":
		event.Kind = "tool"
	case "account/rateLimits/updated":
		event.Kind = "progress"
		if exhausted(m.Params) {
			event.Kind = "quota"
			event.IsQuotaError = true
		}
	default:
		if m.Method == "" && a.threadID != "" && len(m.ID) > 0 {
			var id int
			if json.Unmarshal(m.ID, &id) == nil && id == a.threadRequestID {
				event.Kind = "progress"
				event.Data = m.Result
				break
			}
		}
		return nil, nil
	}
	return []adapter.NormalizedEvent{event}, nil
}
