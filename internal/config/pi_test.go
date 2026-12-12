package config

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPiHarnessAndExtraArgs(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "c.yaml")
	y := "lanes:\n  pi-lane:\n    harness: pi\n    concurrency: 1\n    extra_args: [--no-extensions, --tools, \"read,bash\"]\n"
	if err := os.WriteFile(p, []byte(y), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(p, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	l := c.Lanes["pi-lane"]
	if l.Harness != "pi" || !reflect.DeepEqual(l.ExtraArgs, []string{"--no-extensions", "--tools", "read,bash"}) {
		t.Fatalf("unexpected lane: %+v", l)
	}
	if !validHarness("pi") {
		t.Fatal("pi must be a valid harness")
	}
}

func TestDelegationMode(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "c.yaml")
	y := "lanes:\n  strict-lane:\n    harness: pi\n    concurrency: 1\n    delegation_mode: strict\n  std-lane:\n    harness: pi\n    concurrency: 1\n    delegation_mode: standard\n  default-lane:\n    harness: pi\n    concurrency: 1\n"
	if err := os.WriteFile(p, []byte(y), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(p, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if got := c.Lanes["strict-lane"].EffectiveDelegationMode(); got != DelegationModeStrict {
		t.Fatalf("strict lane: got %q", got)
	}
	if got := c.Lanes["std-lane"].EffectiveDelegationMode(); got != DelegationModeStandard {
		t.Fatalf("standard lane: got %q", got)
	}
	if got := c.Lanes["default-lane"].EffectiveDelegationMode(); got != "standard" {
		t.Fatalf("default lane: got %q", got)
	}
	c.Lanes["bad-lane"] = LaneConfig{Harness: "pi", Concurrency: 1, DelegationMode: "bogus"}
	if err := c.Validate(); err == nil {
		t.Fatal("expected invalid delegation_mode to fail Validate")
	}
}
