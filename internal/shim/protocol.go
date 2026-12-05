// Package shim implements the detached per-job runner ("wow-gate _shim").
package shim

import "path/filepath"

// ControlRequest is one NDJSON line sent to the shim control socket.
type ControlRequest struct {
	Op       string `json:"op"`                  // ping|steer|cancel
	Mode     string `json:"mode,omitempty"`      // steer|follow_up
	Message  string `json:"message,omitempty"`   // steer text
	GraceSec int    `json:"grace_sec,omitempty"` // cancel grace
}

// ControlResponse is the one NDJSON line reply.
type ControlResponse struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
	PID   int    `json:"pid,omitempty"`
	PGID  int    `json:"pgid,omitempty"`
}

// ControlSockPath returns the control socket path for a job.
func ControlSockPath(stateDir, jobID string) string {
	return filepath.Join(stateDir, "shims", jobID+".sock")
}

// LogPath returns the raw NDJSON log path for a job.
func LogPath(stateDir, jobID string) string {
	return filepath.Join(stateDir, "logs", jobID+".ndjson")
}
