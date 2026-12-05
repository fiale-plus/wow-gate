package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fiale-plus/wow-gate/internal/core"
	"github.com/fiale-plus/wow-gate/internal/store"
)

type mock struct {
	calls  []string
	fail   bool
	filter store.ListJobsFilter
	submit core.SubmitRequest
}

func (m *mock) hit(s string) error {
	m.calls = append(m.calls, s)
	if m.fail {
		return errors.New("backend failed")
	}
	return nil
}
func (m *mock) Submit(_ context.Context, r core.SubmitRequest) (*core.SubmitResult, error) {
	m.submit = r
	return &core.SubmitResult{}, m.hit("submit")
}
func (m *mock) Status(_ context.Context, _ string) (*core.StatusResult, error) {
	return &core.StatusResult{}, m.hit("status")
}
func (m *mock) List(_ context.Context, f store.ListJobsFilter) (*core.ListResult, error) {
	m.filter = f
	return &core.ListResult{}, m.hit("list")
}
func (m *mock) Logs(_ context.Context, _ string, _ int64, _ int) (*core.LogsResult, error) {
	return &core.LogsResult{}, m.hit("logs")
}
func (m *mock) Steer(_ context.Context, _, _, _ string) (*core.SteerResult, error) {
	return &core.SteerResult{}, m.hit("steer")
}
func (m *mock) Cancel(_ context.Context, _, _ string) (*core.CancelResult, error) {
	return &core.CancelResult{}, m.hit("cancel")
}
func (m *mock) Approve(_ context.Context, _, _, _ string) (*core.ApproveResult, error) {
	return &core.ApproveResult{}, m.hit("approve")
}
func (m *mock) Result(_ context.Context, _ string) (*core.JobResult, error) {
	return &core.JobResult{}, m.hit("result")
}
func (m *mock) Clean(_ context.Context, _ string, _ bool) (*core.CleanResult, error) {
	return &core.CleanResult{}, m.hit("clean")
}
func (m *mock) Doctor(_ context.Context) (any, error) {
	return map[string]bool{"ok": true}, m.hit("doctor")
}
func run(t *testing.T, m *mock, input string) []map[string]any {
	t.Helper()
	var out bytes.Buffer
	if err := NewServer(m).Serve(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatal(err)
	}
	var results []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if line == "" {
			continue
		}
		var v map[string]any
		if err := json.Unmarshal([]byte(line), &v); err != nil {
			t.Fatal(err)
		}
		results = append(results, v)
	}
	return results
}
func TestProtocol(t *testing.T) {
	m := &mock{}
	r := run(t, m, "{bad\n{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}\n{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/list\"}\n{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"unknown\"}\n{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/call\",\"params\":{\"name\":\"unknown\"}}\n")
	if len(r) != 6 {
		t.Fatalf("responses: %#v", r)
	}
	if r[0]["error"].(map[string]any)["code"] != float64(-32700) || r[4]["error"].(map[string]any)["code"] != float64(-32601) || r[5]["error"].(map[string]any)["code"] != float64(-32602) {
		t.Fatal(r)
	}
	init := r[1]["result"].(map[string]any)
	if init["protocolVersion"] != "2025-03-26" || init["serverInfo"].(map[string]any)["name"] != "wow-gate" {
		t.Fatal(init)
	}
	if len(r[2]["result"].(map[string]any)) != 0 {
		t.Fatal(r[2])
	}
	list := r[3]["result"].(map[string]any)["tools"].([]any)
	if len(list) != 10 {
		t.Fatal(list)
	}
	seen := map[string]bool{}
	for _, x := range list {
		tool := x.(map[string]any)
		seen[tool["name"].(string)] = true
		schema := tool["inputSchema"].(map[string]any)
		if schema["type"] != "object" || schema["properties"] == nil {
			t.Fatal(tool)
		}
		if tool["name"] == "wow_gate_submit" {
			props := schema["properties"].(map[string]any)
			if props["coordinator"].(map[string]any)["type"] != "string" {
				t.Fatal(props)
			}
		}
	}
	for _, sp := range specs {
		if !seen["wow_gate_"+sp.name] {
			t.Fatal(sp.name)
		}
	}
}
func TestCalls(t *testing.T) {
	m := &mock{}
	for _, sp := range specs {
		t.Run(sp.name, func(t *testing.T) {
			input := fmt.Sprintf("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"wow_gate_%s\",\"arguments\":{\"prompt\":\"hi\",\"job_id\":\"j\",\"message\":\"m\",\"decision\":\"approve\",\"state\":\"queued, running\",\"since\":\"2020-01-01T00:00:00Z\",\"client_id\":\"c\",\"coordinator\":\"meta-bot\"}}}\n", sp.name)
			r := run(t, m, input)
			result := r[0]["result"].(map[string]any)
			if result["isError"] != false || m.calls[len(m.calls)-1] != sp.name {
				t.Fatal(r, m.calls)
			}
			content := result["content"].([]any)[0].(map[string]any)
			if !json.Valid([]byte(content["text"].(string))) {
				t.Fatal(content)
			}
		})
	}
	if m.submit.ClientJobID != "c" || m.submit.Coordinator != "meta-bot" || len(m.filter.States) != 2 || m.filter.SinceMS != 1577836800000 {
		t.Fatal(m.submit, m.filter)
	}
}

func TestSubmitCWDAbsolute(t *testing.T) {
	m := &mock{}
	for _, cwd := range []string{"relative/path", ""} {
		args, _ := json.Marshal(map[string]string{"prompt": "hello", "cwd": cwd})
		input := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"wow_gate_submit","arguments":%s}}`+"\n", args)
		run(t, m, input)
		if !filepath.IsAbs(m.submit.CWD) {
			t.Errorf("cwd %q was not absolute: %q", cwd, m.submit.CWD)
		}
	}
}
func TestToolErrors(t *testing.T) {
	m := &mock{fail: true}
	for _, args := range []string{`{"job_id":"j"}`, `{}`} {
		r := run(t, m, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"wow_gate_status","arguments":%s}}`+"\n", args))
		result := r[0]["result"].(map[string]any)
		if result["isError"] != true {
			t.Fatal(r)
		}
		text := result["content"].([]any)[0].(map[string]any)["text"].(string)
		var e map[string]string
		if json.Unmarshal([]byte(text), &e) != nil || e["error"] == "" {
			t.Fatal(text)
		}
	}
}
func TestStateArrayAndLargeLine(t *testing.T) {
	m := &mock{}
	input := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"wow_gate_list","arguments":{"state":["queued","done"],"since":42,"unused":"%s"}}}`+"\n", strings.Repeat("x", 5*1024*1024))
	r := run(t, m, input)
	if r[0]["result"].(map[string]any)["isError"] != false || len(m.filter.States) != 2 || m.filter.SinceMS != 42 {
		t.Fatal(r, m.filter)
	}
}
