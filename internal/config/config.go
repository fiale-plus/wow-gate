package config

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Duration time.Duration

func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	var s string
	if err := node.Decode(&s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

func (d Duration) MarshalYAML() (interface{}, error) { return time.Duration(d).String(), nil }

type Config struct {
	SocketPath           string                `yaml:"socket_path"`
	DBPath               string                `yaml:"db_path"`
	StateDir             string                `yaml:"state_dir"`
	IdleTimeout          Duration              `yaml:"idle_timeout"`
	WorktreeBranchPrefix string                `yaml:"worktree_branch_prefix"`
	Notifications        NotificationsConfig   `yaml:"notifications"`
	Lanes                map[string]LaneConfig `yaml:"lanes"`
}

type NotificationsConfig struct {
	Desktop       bool     `yaml:"desktop"`
	OnEventCmd    string   `yaml:"on_event_cmd"`
	OnEventEvents []string `yaml:"on_event_events"`
}

type LaneConfig struct {
	Harness         string            `yaml:"harness"`
	Model           string            `yaml:"model"`
	Effort          string            `yaml:"effort"`
	Concurrency     int               `yaml:"concurrency"`
	RequireApproval bool              `yaml:"require_approval"`
	FallbackLane    string            `yaml:"fallback_lane"`
	Env             map[string]string `yaml:"env"`
	EnvPassthrough  []string          `yaml:"env_passthrough"`
	ExtraArgs       []string          `yaml:"extra_args,omitempty"`
	DelegationMode  string            `yaml:"delegation_mode,omitempty"`
}

const (
	DelegationModeStandard = "standard"
	DelegationModeStrict   = "strict"
)

// EffectiveDelegationMode returns the lane's delegation mode, defaulting to standard.
func (l LaneConfig) EffectiveDelegationMode() string {
	if l.DelegationMode == DelegationModeStrict {
		return DelegationModeStrict
	}
	return DelegationModeStandard
}

func validDelegationMode(m string) bool {
	return m == "" || m == DelegationModeStandard || m == DelegationModeStrict
}

func ExpandHome(path string) string {
	if path != "~" && !strings.HasPrefix(path, "~/") {
		return path
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return path
	}
	if path == "~" {
		return home
	}
	return filepath.Join(home, path[2:])
}

func DefaultStateDir() string   { return ExpandHome("~/.local/state/wow-gate") }
func DefaultConfigPath() string { return ExpandHome("~/.config/wow-gate/config.yaml") }

func DefaultConfig(stateDir string) *Config {
	if stateDir == "" {
		stateDir = DefaultStateDir()
	}
	stateDir = ExpandHome(stateDir)
	return &Config{StateDir: stateDir, SocketPath: filepath.Join(stateDir, "wow-gate.sock"), DBPath: filepath.Join(stateDir, "wow-gate.db"), IdleTimeout: Duration(5 * time.Minute), WorktreeBranchPrefix: "wow-gate", Lanes: make(map[string]LaneConfig)}
}

func Load(configPath, stateDirOverride string) (*Config, error) {
	explicit := configPath != ""
	if !explicit {
		configPath = DefaultConfigPath()
	} else {
		configPath = ExpandHome(configPath)
	}
	data, err := os.ReadFile(configPath)
	if err != nil {
		if !explicit && os.IsNotExist(err) {
			return DefaultConfig(stateDirOverride), nil
		}
		return nil, fmt.Errorf("read config %q: %w", configPath, err)
	}
	c := &Config{IdleTimeout: Duration(5 * time.Minute), WorktreeBranchPrefix: "wow-gate"}
	if err := yaml.Unmarshal(data, c); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", configPath, err)
	}
	if c.StateDir == "" {
		if c.SocketPath != "" {
			c.StateDir = filepath.Dir(ExpandHome(c.SocketPath))
		} else {
			c.StateDir = DefaultStateDir()
		}
	}
	c.StateDir = ExpandHome(c.StateDir)
	if c.SocketPath == "" {
		c.SocketPath = filepath.Join(c.StateDir, "wow-gate.sock")
	}
	if c.DBPath == "" {
		c.DBPath = filepath.Join(c.StateDir, "wow-gate.db")
	}
	if c.WorktreeBranchPrefix == "" {
		c.WorktreeBranchPrefix = "wow-gate"
	}
	if stateDirOverride != "" && ExpandHome(stateDirOverride) != c.StateDir {
		c.StateDir = ExpandHome(stateDirOverride)
		c.SocketPath = filepath.Join(c.StateDir, "wow-gate.sock")
		c.DBPath = filepath.Join(c.StateDir, "wow-gate.db")
	}
	c.SocketPath = ExpandHome(c.SocketPath)
	c.DBPath = ExpandHome(c.DBPath)
	if c.Lanes == nil {
		c.Lanes = make(map[string]LaneConfig)
	}
	for name, lane := range c.Lanes {
		if lane.Concurrency == 0 {
			lane.Concurrency = 1
			c.Lanes[name] = lane
		}
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, nil
}

func validHarness(h string) bool { return h == "omp" || h == "codex" || h == "claude" || h == "pi" || h == "mock" }

// ValidateCoordinator checks the optional coordinator identifier.
func ValidateCoordinator(id string) error {
	if len(id) > 80 {
		return fmt.Errorf("coordinator must be at most 80 characters")
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if !('a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '-' || c == '_') {
			return fmt.Errorf("coordinator contains invalid characters")
		}
	}
	return nil
}

// MatchesEvent reports whether an event is selected; an empty list selects all.
func MatchesEvent(events []string, event string) bool {
	if len(events) == 0 {
		return true
	}
	for _, candidate := range events {
		if candidate == event {
			return true
		}
	}
	return false
}

func (c *Config) Validate() error {
	if c.SocketPath == "" || c.DBPath == "" || c.StateDir == "" {
		return fmt.Errorf("socket_path, db_path, and state_dir must be nonempty")
	}
	if c.IdleTimeout <= 0 {
		return fmt.Errorf("idle_timeout must be positive")
	}
	for name, lane := range c.Lanes {
		if !validHarness(lane.Harness) {
			return fmt.Errorf("lane %q: invalid harness %q", name, lane.Harness)
		}
		if lane.Concurrency < 1 {
			return fmt.Errorf("lane %q: concurrency must be at least 1", name)
		}
		if !validDelegationMode(lane.DelegationMode) {
			return fmt.Errorf("lane %q: invalid delegation_mode %q (expected standard or strict)", name, lane.DelegationMode)
		}
		if lane.FallbackLane != "" {
			if _, ok := c.Lanes[lane.FallbackLane]; !ok {
				return fmt.Errorf("lane %q: fallback lane %q not found", name, lane.FallbackLane)
			}
		}
	}
	visited := make(map[string]bool)
	for name := range c.Lanes {
		chain := make(map[string]bool)
		for current := name; current != "" && !visited[current]; current = c.Lanes[current].FallbackLane {
			if chain[current] {
				return fmt.Errorf("fallback cycle involving lane %q", current)
			}
			chain[current] = true
		}
		for current := range chain {
			visited[current] = true
		}
	}
	return nil
}

func (l LaneConfig) BuildEnv(hostEnv []string) []string {
	allowed := map[string]bool{"PATH": true, "HOME": true, "USER": true, "LOGNAME": true, "SHELL": true, "TERM": true, "TMPDIR": true, "LANG": true}
	for _, key := range l.EnvPassthrough {
		allowed[key] = true
	}
	values := make(map[string]string)
	for _, entry := range hostEnv {
		key, value, ok := strings.Cut(entry, "=")
		if ok && key != "" && (allowed[key] || strings.HasPrefix(key, "LC_") || strings.HasPrefix(key, "XDG_")) {
			values[key] = value
		}
	}
	for key, value := range l.Env {
		values[key] = value
	}
	result := make([]string, 0, len(values))
	for key, value := range values {
		result = append(result, key+"="+value)
	}
	sort.Strings(result)
	return result
}

func (c *Config) ResolveLane(laneName, harnessOverride string) (string, LaneConfig, error) {
	if laneName != "" {
		lane, ok := c.Lanes[laneName]
		if !ok {
			return "", LaneConfig{}, fmt.Errorf("lane %q not found", laneName)
		}
		if harnessOverride != "" && harnessOverride != lane.Harness {
			return "", LaneConfig{}, fmt.Errorf("lane %q uses harness %q, not %q", laneName, lane.Harness, harnessOverride)
		}
		return laneName, lane, nil
	}
	if harnessOverride != "" {
		if !validHarness(harnessOverride) {
			return "", LaneConfig{}, fmt.Errorf("invalid harness %q", harnessOverride)
		}
		return "default-" + harnessOverride, LaneConfig{Harness: harnessOverride, Concurrency: 2}, nil
	}
	if len(c.Lanes) == 1 {
		for name, lane := range c.Lanes {
			return name, lane, nil
		}
	}
	return "", LaneConfig{}, fmt.Errorf("specify --lane or --harness")
}

func (c *Config) IdleTimeoutDuration() time.Duration { return time.Duration(c.IdleTimeout) }
