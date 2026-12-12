package daemon

import (
	"context"
	"testing"
	"time"

	"github.com/fiale-plus/wow-gate/internal/config"
)

func TestDefaultRegistryAndDoctorIncludePi(t *testing.T) {
	reg := DefaultRegistry()
	if a, ok := reg.Get("pi"); !ok || a.Name() != "pi" {
		t.Fatal("pi adapter not registered")
	}
	res := RunDoctor(context.Background(), nil, "", reg)
	if _, ok := res.Tools["pi"]; !ok {
		t.Fatalf("doctor missing pi tool check: %+v", res.Tools)
	}
}

func TestDoctorLaneModes(t *testing.T) {
	cfg := &config.Config{
		SocketPath: "/tmp/s.sock",
		DBPath:     "/tmp/d.db",
		StateDir:   "/tmp/state",
		IdleTimeout: config.Duration(time.Minute),
		Lanes: map[string]config.LaneConfig{
			"default-lane": {Harness: "pi", Concurrency: 1},
			"strict-lane":  {Harness: "pi", Concurrency: 1, DelegationMode: config.DelegationModeStrict},
		},
	}
	res := RunDoctor(context.Background(), cfg, "", DefaultRegistry())
	if res.LaneModes["default-lane"] != "standard" || res.LaneModes["strict-lane"] != "strict" {
		t.Fatalf("unexpected lane_modes: %+v", res.LaneModes)
	}
}
