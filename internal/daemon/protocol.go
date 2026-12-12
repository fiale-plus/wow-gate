// Package daemon implements the local Unix-socket (0600) RPC daemon, its
// client with lazy auto-start, and doctor diagnostics. It never listens on TCP.
package daemon

import (
	"context"
	"encoding/json"
	"os/exec"
	"sort"
	"strings"
	"time"

	"github.com/fiale-plus/wow-gate/internal/adapter"
	"github.com/fiale-plus/wow-gate/internal/adapter/claude"
	"github.com/fiale-plus/wow-gate/internal/adapter/codex"
	"github.com/fiale-plus/wow-gate/internal/adapter/omp"
	"github.com/fiale-plus/wow-gate/internal/adapter/pi"
	"github.com/fiale-plus/wow-gate/internal/config"
)

// Request is one NDJSON RPC request line.
type Request struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
}

// Response is one NDJSON RPC response line.
type Response struct {
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// JobParams is the shared params object for per-job RPC methods.
type JobParams struct {
	JobID    string `json:"job_id,omitempty"`
	After    int64  `json:"after,omitempty"`
	Limit    int    `json:"limit,omitempty"`
	Mode     string `json:"mode,omitempty"`
	Message  string `json:"message,omitempty"`
	Reason   string `json:"reason,omitempty"`
	Decision string `json:"decision,omitempty"`
	Note     string `json:"note,omitempty"`
	Force    bool   `json:"force,omitempty"`
}

// PingResult is the reply to "ping".
type PingResult struct {
	OK         bool   `json:"ok"`
	PID        int    `json:"pid"`
	SocketPath string `json:"socket_path"`
}

// ToolCheck reports availability of an external tool.
type ToolCheck struct {
	Available bool   `json:"available"`
	Version   string `json:"version"`
	Error     string `json:"error"`
}

// DoctorResult is the reply to "doctor".
type DoctorResult struct {
	NetworkFree bool                 `json:"network_free"`
	ConfigValid bool                 `json:"config_valid"`
	ConfigError string               `json:"config_error,omitempty"`
	ConfigPath  string               `json:"config_path"`
	SocketPath  string               `json:"socket_path"`
	DBPath      string               `json:"db_path"`
	StateDir    string               `json:"state_dir"`
	Tools       map[string]ToolCheck `json:"tools"`
	Lanes       []string             `json:"lanes"`
	LaneModes   map[string]string    `json:"lane_modes,omitempty"`
}

// DefaultRegistry registers mock, omp, codex and claude adapters.
func DefaultRegistry() *adapter.Registry {
	r := adapter.NewRegistry()
	r.Register(adapter.NewMockAdapter())
	r.Register(omp.New())
	r.Register(codex.New())
	r.Register(claude.New())
	r.Register(pi.New())
	return r
}

// RunDoctor collects diagnostics. It works without a running daemon.
func RunDoctor(ctx context.Context, cfg *config.Config, configPath string, reg *adapter.Registry) *DoctorResult {
	if reg == nil {
		reg = DefaultRegistry()
	}
	res := &DoctorResult{
		NetworkFree: true,
		ConfigPath:  configPath,
		Tools:       map[string]ToolCheck{},
		Lanes:       []string{},
	}
	if cfg != nil {
		res.ConfigValid = cfg.Validate() == nil
		res.SocketPath, res.DBPath, res.StateDir = cfg.SocketPath, cfg.DBPath, cfg.StateDir
		for name := range cfg.Lanes {
			res.Lanes = append(res.Lanes, name)
		}
		sort.Strings(res.Lanes)
		if len(cfg.Lanes) > 0 {
			res.LaneModes = map[string]string{}
			for name, lane := range cfg.Lanes {
				res.LaneModes[name] = lane.EffectiveDelegationMode()
			}
		}
	}
	for _, name := range []string{"omp", "codex", "claude", "pi"} {
		a, ok := reg.Get(name)
		if !ok {
			res.Tools[name] = ToolCheck{Error: "adapter not registered"}
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		v, err := a.CheckBinary(cctx)
		cancel()
		if err != nil {
			res.Tools[name] = ToolCheck{Error: err.Error()}
		} else {
			res.Tools[name] = ToolCheck{Available: true, Version: v}
		}
	}
	res.Tools["git"] = checkGit(ctx)
	return res
}

func checkGit(ctx context.Context) ToolCheck {
	if _, err := exec.LookPath("git"); err != nil {
		return ToolCheck{Error: err.Error()}
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cctx, "git", "--version").Output()
	if err != nil {
		return ToolCheck{Error: err.Error()}
	}
	return ToolCheck{Available: true, Version: strings.TrimSpace(string(out))}
}
