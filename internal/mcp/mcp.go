// Package mcp implements the local newline-delimited MCP transport.
package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fiale-plus/wow-gate/internal/core"
	"github.com/fiale-plus/wow-gate/internal/store"
)

type Backend interface {
	Submit(context.Context, core.SubmitRequest) (*core.SubmitResult, error)
	Status(context.Context, string) (*core.StatusResult, error)
	List(context.Context, store.ListJobsFilter) (*core.ListResult, error)
	Logs(context.Context, string, int64, int) (*core.LogsResult, error)
	Steer(context.Context, string, string, string) (*core.SteerResult, error)
	Cancel(context.Context, string, string) (*core.CancelResult, error)
	Approve(context.Context, string, string, string) (*core.ApproveResult, error)
	Result(context.Context, string) (*core.JobResult, error)
	Clean(context.Context, string, bool) (*core.CleanResult, error)
	Doctor(context.Context) (any, error)
}

type Server struct {
	backend Backend
	mu      sync.Mutex
}

func NewServer(backend Backend) *Server { return &Server{backend: backend} }

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}
type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}
type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

func (s *Server) write(w io.Writer, r response) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return json.NewEncoder(w).Encode(r)
}

// Serve reads one JSON-RPC message per line until EOF or an I/O error.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 4096), 16*1024*1024)
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		var req request
		resp := response{JSONRPC: "2.0", ID: json.RawMessage("null")}
		if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
			resp.Error = &rpcError{-32700, "Parse error"}
		} else if req.JSONRPC != "2.0" || req.Method == "" {
			resp.Error = &rpcError{-32600, "Invalid Request"}
		} else {
			if len(req.ID) == 0 {
				continue
			}
			resp.ID = req.ID
			switch req.Method {
			case "initialize":
				resp.Result = map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{"tools": map[string]any{}}, "serverInfo": map[string]string{"name": "wow-gate", "version": "0.1.0"}}
			case "ping":
				resp.Result = map[string]any{}
			case "tools/list":
				resp.Result = map[string]any{"tools": tools()}
			case "tools/call":
				var p struct {
					Name      string          `json:"name"`
					Arguments json.RawMessage `json:"arguments"`
				}
				if json.Unmarshal(req.Params, &p) != nil || !known(p.Name) {
					resp.Error = &rpcError{-32602, "Invalid params"}
				} else {
					resp.Result = s.call(ctx, p.Name, p.Arguments)
				}
			default:
				resp.Error = &rpcError{-32601, "Method not found"}
			}
		}
		if err := s.write(w, resp); err != nil {
			return err
		}
	}
	return scanner.Err()
}

type tool struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	InputSchema schema `json:"inputSchema"`
}
type schema struct {
	Type       string         `json:"type"`
	Properties map[string]any `json:"properties"`
	Required   []string       `json:"required,omitempty"`
}
type spec struct {
	name     string
	fields   map[string]string
	required []string
}

var specs = []spec{
	{"submit", map[string]string{"prompt": "string", "client_id": "string", "coordinator": "string", "lane": "string", "harness": "string", "cwd": "string", "worktree": "string", "branch_prefix": "string", "model": "string", "effort": "string", "priority": "integer", "fallback_lane": "string"}, []string{"prompt"}},
	{"status", map[string]string{"job_id": "string"}, []string{"job_id"}},
	{"list", map[string]string{"state": "state", "lane": "string", "since": "since", "limit": "integer"}, nil},
	{"logs", map[string]string{"job_id": "string", "after": "integer", "limit": "integer"}, []string{"job_id"}},
	{"steer", map[string]string{"job_id": "string", "message": "string", "mode": "string"}, []string{"job_id", "message"}},
	{"cancel", map[string]string{"job_id": "string", "reason": "string"}, []string{"job_id"}},
	{"approve", map[string]string{"job_id": "string", "decision": "string", "note": "string"}, []string{"job_id", "decision"}},
	{"result", map[string]string{"job_id": "string"}, []string{"job_id"}},
	{"clean", map[string]string{"job_id": "string", "force": "boolean"}, []string{"job_id"}},
	{"doctor", map[string]string{}, nil},
}

func known(name string) bool {
	for _, s := range specs {
		if name == "wow_gate_"+s.name {
			return true
		}
	}
	return false
}
func tools() []tool {
	out := make([]tool, 0, len(specs))
	for _, s := range specs {
		p := map[string]any{}
		for n, t := range s.fields {
			switch t {
			case "state":
				p[n] = map[string]any{"oneOf": []any{map[string]any{"type": "string"}, map[string]any{"type": "array", "items": map[string]any{"type": "string"}}}}
			case "since":
				p[n] = map[string]any{"oneOf": []any{map[string]any{"type": "string"}, map[string]any{"type": "integer"}}}
			default:
				p[n] = map[string]any{"type": t}
			}
		}
		out = append(out, tool{"wow_gate_" + s.name, "Run wow-gate " + s.name, schema{"object", p, s.required}})
	}
	return out
}

type arguments struct {
	Prompt       string          `json:"prompt"`
	ClientID     string          `json:"client_id"`
	Coordinator  string          `json:"coordinator"`
	Lane         string          `json:"lane"`
	Harness      string          `json:"harness"`
	CWD          string          `json:"cwd"`
	Worktree     string          `json:"worktree"`
	BranchPrefix string          `json:"branch_prefix"`
	Model        string          `json:"model"`
	Effort       string          `json:"effort"`
	Priority     int             `json:"priority"`
	FallbackLane string          `json:"fallback_lane"`
	JobID        string          `json:"job_id"`
	State        json.RawMessage `json:"state"`
	Since        json.RawMessage `json:"since"`
	Limit        int             `json:"limit"`
	After        int64           `json:"after"`
	Message      string          `json:"message"`
	Mode         string          `json:"mode"`
	Reason       string          `json:"reason"`
	Decision     string          `json:"decision"`
	Note         string          `json:"note"`
	Force        bool            `json:"force"`
}

func (s *Server) call(ctx context.Context, name string, raw json.RawMessage) any {
	var a arguments
	var v any
	var err error
	if len(raw) == 0 {
		raw = []byte("{}")
	}
	if string(raw) == "null" || len(raw) == 0 || raw[0] != '{' {
		err = fmt.Errorf("arguments must be an object")
	} else {
		err = json.Unmarshal(raw, &a)
	}
	if err == nil {
		for _, sp := range specs {
			if name == "wow_gate_"+sp.name {
				for _, key := range sp.required {
					var x string
					switch key {
					case "prompt":
						x = a.Prompt
					case "job_id":
						x = a.JobID
					case "message":
						x = a.Message
					case "decision":
						x = a.Decision
					}
					if strings.TrimSpace(x) == "" {
						err = fmt.Errorf("%s is required", key)
						break
					}
				}
				break
			}
		}
	}
	if err == nil {
		switch name {
		case "wow_gate_submit":
			cwd := a.CWD
			if cwd == "" {
				cwd = "."
			}
			cwd, err = filepath.Abs(cwd)
			if err == nil {
				v, err = s.backend.Submit(ctx, core.SubmitRequest{Prompt: a.Prompt, ClientJobID: a.ClientID, Coordinator: a.Coordinator, Lane: a.Lane, Harness: a.Harness, CWD: cwd, WorktreeMode: a.Worktree, BranchPrefix: a.BranchPrefix, Model: a.Model, Effort: a.Effort, Priority: a.Priority, FallbackLane: a.FallbackLane})
			}
		case "wow_gate_status":
			v, err = s.backend.Status(ctx, a.JobID)
		case "wow_gate_list":
			var states []string
			var since int64
			if len(a.State) > 0 {
				var str string
				if json.Unmarshal(a.State, &str) == nil {
					for _, x := range strings.Split(str, ",") {
						if x = strings.TrimSpace(x); x != "" {
							states = append(states, x)
						}
					}
				} else {
					err = json.Unmarshal(a.State, &states)
				}
			}
			if err == nil && len(a.Since) > 0 {
				var str string
				if json.Unmarshal(a.Since, &str) == nil {
					since, err = strconv.ParseInt(str, 10, 64)
					if err != nil {
						var t time.Time
						t, err = time.Parse(time.RFC3339, str)
						if err == nil {
							since = t.UnixMilli()
						}
					}
				} else {
					err = json.Unmarshal(a.Since, &since)
				}
			}
			if err == nil {
				v, err = s.backend.List(ctx, store.ListJobsFilter{States: states, Lane: a.Lane, SinceMS: since, Limit: a.Limit})
			}
		case "wow_gate_logs":
			v, err = s.backend.Logs(ctx, a.JobID, a.After, a.Limit)
		case "wow_gate_steer":
			v, err = s.backend.Steer(ctx, a.JobID, a.Mode, a.Message)
		case "wow_gate_cancel":
			v, err = s.backend.Cancel(ctx, a.JobID, a.Reason)
		case "wow_gate_approve":
			v, err = s.backend.Approve(ctx, a.JobID, a.Decision, a.Note)
		case "wow_gate_result":
			v, err = s.backend.Result(ctx, a.JobID)
		case "wow_gate_clean":
			v, err = s.backend.Clean(ctx, a.JobID, a.Force)
		case "wow_gate_doctor":
			v, err = s.backend.Doctor(ctx)
		}
	}
	var b []byte
	if err == nil {
		b, err = json.Marshal(v)
	}
	if err != nil {
		b, _ = json.Marshal(map[string]string{"error": err.Error()})
	}
	return map[string]any{"content": []any{map[string]string{"type": "text", "text": string(b)}}, "isError": err != nil}
}
