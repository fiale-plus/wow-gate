package shim

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"time"
)

func roundTrip(ctx context.Context, sockPath string, req ControlRequest) (*ControlResponse, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", sockPath)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	deadline := time.Now().Add(10 * time.Second)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = conn.SetDeadline(deadline)
	b, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write(append(b, '\n')); err != nil {
		return nil, err
	}
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil && len(line) == 0 {
		return nil, fmt.Errorf("shim: read response: %w", err)
	}
	var resp ControlResponse
	if err := json.Unmarshal(line, &resp); err != nil {
		return nil, fmt.Errorf("shim: bad response: %w", err)
	}
	if !resp.OK {
		msg := resp.Error
		if msg == "" {
			msg = "request failed"
		}
		return &resp, errors.New(msg)
	}
	return &resp, nil
}

// Ping returns the shim pid and child process group id.
func Ping(ctx context.Context, sockPath string) (pid int, pgid int, err error) {
	resp, err := roundTrip(ctx, sockPath, ControlRequest{Op: "ping"})
	if err != nil {
		return 0, 0, err
	}
	return resp.PID, resp.PGID, nil
}

// Steer delivers a live steer/follow_up message to the harness.
func Steer(ctx context.Context, sockPath, mode, message string) error {
	_, err := roundTrip(ctx, sockPath, ControlRequest{Op: "steer", Mode: mode, Message: message})
	return err
}

// Cancel starts a graceful abort with SIGTERM/SIGKILL escalation on -PGID.
func Cancel(ctx context.Context, sockPath string, graceSec int) error {
	_, err := roundTrip(ctx, sockPath, ControlRequest{Op: "cancel", GraceSec: graceSec})
	return err
}
