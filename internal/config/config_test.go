package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestExamples(t *testing.T) {
	c, err := Load("../../config.example.yaml", "")
	if err != nil {
		t.Fatal(err)
	}
	demo, ok := c.Lanes["demo"]
	if len(c.Lanes) != 1 || !ok || demo.Harness != "mock" || c.IdleTimeoutDuration() != 5*time.Minute {
		t.Fatalf("public example must only enable a local mock: %+v", c)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.Notifications.OnEventCmd != "" || c.Notifications.Desktop || len(c.Notifications.OnEventEvents) != 0 {
		t.Fatalf("public example must disable notifications: %+v", c.Notifications)
	}
}

func TestDefaultsAndPaths(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	c, err := Load("", "")
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(home, ".local/state/wow-gate")
	if c.StateDir != state || c.SocketPath != filepath.Join(state, "wow-gate.sock") || c.DBPath != filepath.Join(state, "wow-gate.db") || c.Lanes == nil || c.IdleTimeoutDuration() != 5*time.Minute || c.WorktreeBranchPrefix != "wow-gate" {
		t.Fatalf("bad defaults: %+v", c)
	}
	if ExpandHome("~") != home || ExpandHome("~/foo") != filepath.Join(home, "foo") || ExpandHome("~other/foo") != "~other/foo" {
		t.Fatal("bad home expansion")
	}
	if DefaultConfigPath() != filepath.Join(home, ".config/wow-gate/config.yaml") {
		t.Fatal("bad config path")
	}
	path := filepath.Join(home, "config.yaml")
	data := "state_dir: ~/state\nsocket_path: ~/custom.sock\ndb_path: ~/custom.db\nlanes:\n  a:\n    harness: mock\n  b:\n    harness: omp\n    concurrency: 0\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	c, err = Load(path, "")
	if err != nil {
		t.Fatal(err)
	}
	if c.StateDir != filepath.Join(home, "state") || c.SocketPath != filepath.Join(home, "custom.sock") || c.DBPath != filepath.Join(home, "custom.db") || c.Lanes["a"].Concurrency != 1 || c.Lanes["b"].Concurrency != 1 {
		t.Fatalf("bad paths or lane defaults: %+v", c)
	}
	same, err := Load(path, c.StateDir)
	if err != nil || same.SocketPath != c.SocketPath || same.DBPath != c.DBPath {
		t.Fatalf("same state dir clobbered custom paths: %+v %v", same, err)
	}
	c, err = Load(path, "~/override")
	if err != nil {
		t.Fatal(err)
	}
	state = filepath.Join(home, "override")
	if c.StateDir != state || c.SocketPath != filepath.Join(state, "wow-gate.sock") || c.DBPath != filepath.Join(state, "wow-gate.db") {
		t.Fatalf("bad override: %+v", c)
	}
	if _, err = Load(filepath.Join(home, "missing"), ""); err == nil {
		t.Fatal("missing explicit config accepted")
	}
	sockOnlyPath := filepath.Join(home, "sockonly.yaml")
	if err := os.WriteFile(sockOnlyPath, []byte("socket_path: ~/alt/wow-gate.sock\n"), 0600); err != nil {
		t.Fatal(err)
	}
	c, err = Load(sockOnlyPath, "")
	if err != nil || c.StateDir != filepath.Join(home, "alt") || c.DBPath != filepath.Join(home, "alt", "wow-gate.db") {
		t.Fatalf("expected state_dir derived from socket_path, got %+v err=%v", c, err)
	}
}

func TestDuration(t *testing.T) {
	var v struct {
		D Duration `yaml:"d"`
	}
	if err := yaml.Unmarshal([]byte("d: 30s\n"), &v); err != nil || time.Duration(v.D) != 30*time.Second {
		t.Fatalf("duration: %v %v", v.D, err)
	}
	data, err := yaml.Marshal(v)
	if err != nil || !strings.Contains(string(data), "30s") {
		t.Fatalf("marshal: %s %v", data, err)
	}
	if err = yaml.Unmarshal([]byte("d: nope\n"), &v); err == nil {
		t.Fatal("invalid duration accepted")
	}
}

func TestBuildEnv(t *testing.T) {
	lane := LaneConfig{EnvPassthrough: []string{"TOKEN", "MISSING"}, Env: map[string]string{"PATH": "override", "NEW": "v=2"}}
	got := lane.BuildEnv([]string{"PATH=old", "HOME=/home", "LC_ALL=C", "XDG_CACHE_HOME=/cache", "TOKEN=secret", "UNSAFE=no", "bad"})
	want := []string{"HOME=/home", "LC_ALL=C", "NEW=v=2", "PATH=override", "TOKEN=secret", "XDG_CACHE_HOME=/cache"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestResolveLane(t *testing.T) {
	c := DefaultConfig("")
	if _, _, err := c.ResolveLane("", ""); err == nil {
		t.Fatal("empty lanes accepted")
	}
	c.Lanes["one"] = LaneConfig{Harness: "mock", Concurrency: 1}
	name, lane, err := c.ResolveLane("", "")
	if err != nil || name != "one" || lane.Harness != "mock" {
		t.Fatalf("single lane: %s %+v %v", name, lane, err)
	}
	if _, _, err = c.ResolveLane("one", "mock"); err != nil {
		t.Fatal(err)
	}
	if _, _, err = c.ResolveLane("one", "omp"); err == nil {
		t.Fatal("mismatch accepted")
	}
	if _, _, err = c.ResolveLane("missing", "mock"); err == nil {
		t.Fatal("missing lane accepted")
	}
	name, lane, err = c.ResolveLane("", "codex")
	if err != nil || name != "default-codex" || lane.Concurrency != 2 {
		t.Fatalf("override: %s %+v %v", name, lane, err)
	}
	if _, _, err = c.ResolveLane("", "bad"); err == nil {
		t.Fatal("invalid harness accepted")
	}
	c.Lanes["two"] = LaneConfig{Harness: "omp", Concurrency: 1}
	if _, _, err = c.ResolveLane("", ""); err == nil {
		t.Fatal("ambiguous lanes accepted")
	}
}

func TestValidation(t *testing.T) {
	cases := []struct{ name, input string }{
		{"harness", "lanes:\n  a: {harness: bad}\n"},
		{"negative concurrency", "lanes:\n  a: {harness: mock, concurrency: -1}\n"},
		{"missing fallback", "lanes:\n  a: {harness: mock, fallback_lane: b}\n"},
		{"cycle", "lanes:\n  a: {harness: mock, fallback_lane: b}\n  b: {harness: omp, fallback_lane: a}\n"},
		{"self cycle", "lanes:\n  a: {harness: mock, fallback_lane: a}\n"},
		{"invalid idle", "idle_timeout: 0s\n"},
		{"malformed", "lanes: [\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.input), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(path, ""); err == nil {
				t.Fatal("expected error")
			}
		})
	}
	c := DefaultConfig("")
	c.SocketPath = ""
	if err := c.Validate(); err == nil {
		t.Fatal("empty socket accepted")
	}
}

func TestValidateCoordinator(t *testing.T) {
	for _, tc := range []struct {
		id    string
		valid bool
	}{
		{"", true}, {"Az09-_", true}, {strings.Repeat("a", 80), true},
		{strings.Repeat("a", 81), false}, {"a b", false}, {"a/b", false},
		{"é", false}, {"a\n", false},
	} {
		if got := ValidateCoordinator(tc.id) == nil; got != tc.valid {
			t.Errorf("ValidateCoordinator(%q) valid = %v, want %v", tc.id, got, tc.valid)
		}
	}
}

func TestMatchesEvent(t *testing.T) {
	for _, tc := range []struct {
		events []string
		event  string
		want   bool
	}{
		{nil, "done", true}, {[]string{}, "", true},
		{[]string{"done", "failed"}, "failed", true},
		{[]string{"done"}, "failed", false}, {[]string{"done"}, "Done", false},
		{[]string{""}, "", true},
	} {
		if got := MatchesEvent(tc.events, tc.event); got != tc.want {
			t.Errorf("MatchesEvent(%q, %q) = %v, want %v", tc.events, tc.event, got, tc.want)
		}
	}
}
