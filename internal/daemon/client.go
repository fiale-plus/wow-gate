package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/fiale-plus/wow-gate/internal/config"
	"github.com/fiale-plus/wow-gate/internal/core"
	"github.com/fiale-plus/wow-gate/internal/store"
)

// Client talks NDJSON RPC to the daemon over a Unix socket.
type Client struct{ socketPath string }

// NewClient returns a client for socketPath.
func NewClient(socketPath string) *Client { return &Client{socketPath: socketPath} }

func (c *Client) call(ctx context.Context, method string, params, out any) error {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", c.socketPath)
	if err != nil {
		return err
	}
	defer conn.Close()
	deadline := time.Now().Add(60 * time.Second)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = conn.SetDeadline(deadline)
	req := Request{Method: method}
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		req.Params = b
	}
	b, err := json.Marshal(req)
	if err != nil {
		return err
	}
	if _, err := conn.Write(append(b, '\n')); err != nil {
		return err
	}
	line, err := bufio.NewReaderSize(conn, 1<<20).ReadBytes('\n')
	if err != nil && len(line) == 0 {
		return fmt.Errorf("daemon: read response: %w", err)
	}
	var resp Response
	if err := json.Unmarshal(line, &resp); err != nil {
		return fmt.Errorf("daemon: bad response: %w", err)
	}
	if !resp.OK {
		if resp.Error == "" {
			resp.Error = "request failed"
		}
		return errors.New(resp.Error)
	}
	if out != nil && len(resp.Result) > 0 {
		return json.Unmarshal(resp.Result, out)
	}
	return nil
}

func (c *Client) Ping(ctx context.Context) (*PingResult, error) {
	var r PingResult
	if err := c.call(ctx, "ping", nil, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c *Client) Submit(ctx context.Context, req core.SubmitRequest) (*core.SubmitResult, error) {
	var r core.SubmitResult
	if err := c.call(ctx, "submit", req, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c *Client) Status(ctx context.Context, jobID string) (*core.StatusResult, error) {
	var r core.StatusResult
	if err := c.call(ctx, "status", JobParams{JobID: jobID}, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c *Client) List(ctx context.Context, filter store.ListJobsFilter) (*core.ListResult, error) {
	var r core.ListResult
	if err := c.call(ctx, "list", filter, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c *Client) Logs(ctx context.Context, jobID string, after int64, limit int) (*core.LogsResult, error) {
	var r core.LogsResult
	if err := c.call(ctx, "logs", JobParams{JobID: jobID, After: after, Limit: limit}, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c *Client) Steer(ctx context.Context, jobID, mode, message string) (*core.SteerResult, error) {
	var r core.SteerResult
	if err := c.call(ctx, "steer", JobParams{JobID: jobID, Mode: mode, Message: message}, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c *Client) Cancel(ctx context.Context, jobID, reason string) (*core.CancelResult, error) {
	var r core.CancelResult
	if err := c.call(ctx, "cancel", JobParams{JobID: jobID, Reason: reason}, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c *Client) Approve(ctx context.Context, jobID, decision, note string) (*core.ApproveResult, error) {
	var r core.ApproveResult
	if err := c.call(ctx, "approve", JobParams{JobID: jobID, Decision: decision, Note: note}, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c *Client) Result(ctx context.Context, jobID string) (*core.JobResult, error) {
	var r core.JobResult
	if err := c.call(ctx, "result", JobParams{JobID: jobID}, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c *Client) Clean(ctx context.Context, jobID string, force bool) (*core.CleanResult, error) {
	var r core.CleanResult
	if err := c.call(ctx, "clean", JobParams{JobID: jobID, Force: force}, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c *Client) Doctor(ctx context.Context) (*DoctorResult, error) {
	var r DoctorResult
	if err := c.call(ctx, "doctor", nil, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c *Client) Shutdown(ctx context.Context) error { return c.call(ctx, "shutdown", nil, nil) }

// EnsureOptions configures EnsureDaemon.
type EnsureOptions struct {
	SocketPath       string
	StateDir         string
	StateDirOverride string
	ConfigPath       string
	ExePath          string
	Timeout          time.Duration
}

func pingQuick(ctx context.Context, c *Client) bool {
	pctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err := c.Ping(pctx)
	return err == nil
}

// EnsureDaemon returns a client for a live daemon, starting one detached
// (flock-serialized, own session) when none answers.
func EnsureDaemon(ctx context.Context, opts EnsureOptions) (*Client, error) {
	if opts.StateDir == "" {
		opts.StateDir = config.DefaultStateDir()
	}
	if opts.SocketPath == "" {
		opts.SocketPath = filepath.Join(opts.StateDir, "wow-gate.sock")
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 2 * time.Second
	}
	client := NewClient(opts.SocketPath)
	if pingQuick(ctx, client) {
		return client, nil
	}
	if err := os.MkdirAll(opts.StateDir, 0o700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(opts.StateDir, "wow-gate.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return nil, fmt.Errorf("daemon: lock: %w", err)
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN) //nolint:errcheck

	if pingQuick(ctx, client) {
		return client, nil
	}
	exe := opts.ExePath
	if exe == "" {
		if exe, err = os.Executable(); err != nil {
			return nil, err
		}
	}
	args := []string{"daemon", "--foreground"}
	if opts.StateDirOverride != "" {
		args = append(args, "--state-dir", opts.StateDirOverride)
	} else if opts.ConfigPath == "" {
		args = append(args, "--state-dir", opts.StateDir)
	}
	if opts.ConfigPath != "" {
		args = append(args, "--config", opts.ConfigPath)
	}
	cmd := exec.Command(exe, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer devNull.Close()
	cmd.Stdin, cmd.Stdout, cmd.Stderr = devNull, devNull, devNull
	if lf, lerr := os.OpenFile(filepath.Join(opts.StateDir, "daemon.log"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600); lerr == nil {
		defer lf.Close()
		cmd.Stderr = lf
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("daemon: start: %w", err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()

	deadline := time.NewTimer(opts.Timeout)
	defer deadline.Stop()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-exited:
			if pingQuick(ctx, client) {
				return client, nil
			}
			return nil, fmt.Errorf("daemon: exited before socket was ready (see %s)", filepath.Join(opts.StateDir, "daemon.log"))
		case <-deadline.C:
			return nil, fmt.Errorf("daemon: not ready within %s", opts.Timeout)
		case <-tick.C:
			if pingQuick(ctx, client) {
				return client, nil
			}
		}
	}
}
