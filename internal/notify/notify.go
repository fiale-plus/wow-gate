package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Desktop    bool
	OnEventCmd string
}
type Event struct {
	JobID       string `json:"job_id"`
	State       string `json:"state"`
	Lane        string `json:"lane"`
	Summary     string `json:"summary,omitempty"`
	TS          int64  `json:"ts"`
	Coordinator string `json:"coordinator,omitempty"`
}

const MaxAttempts = 10

func BackoffDuration(attempt int) time.Duration {
	if attempt <= 1 {
		return time.Second
	}
	d := time.Second << (attempt - 1)
	if d > 60*time.Second {
		return 60 * time.Second
	}
	return d
}

type ExecFunc func(ctx context.Context, name string, args []string, env []string, stdin []byte) error
type Notifier struct {
	cfg  Config
	exec ExecFunc
	goos string
}

func New(cfg Config) *Notifier { return &Notifier{cfg: cfg, exec: defaultExec, goos: runtime.GOOS} }
func (n *Notifier) WithExec(fn ExecFunc) *Notifier {
	if fn != nil {
		n.exec = fn
	}
	return n
}
func (n *Notifier) WithGOOS(goos string) *Notifier { n.goos = goos; return n }
func defaultExec(ctx context.Context, name string, args []string, env []string, stdin []byte) error {
	cmd := exec.CommandContext(ctx, name, args...)
	if env != nil {
		cmd.Env = env
	}
	cmd.Stdin = strings.NewReader(string(stdin))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil && stderr.Len() > 0 {
		return errors.New(err.Error() + ": " + strings.TrimSpace(stderr.String()))
	}
	return err
}
func (n *Notifier) NotifyDesktop(ctx context.Context, ev Event) error {
	if !n.cfg.Desktop {
		return nil
	}
	msg, title := ev.Summary, "wow-gate: "+ev.State
	switch n.goos {
	case "darwin":
		err := n.exec(ctx, "osascript", []string{"-e", "on run argv", "-e", "display notification (item 1 of argv) with title (item 2 of argv)", "-e", "end run", "--", msg, title}, nil, nil)
		if errors.Is(err, exec.ErrNotFound) {
			return nil
		}
		return err
	case "linux":
		err := n.exec(ctx, "notify-send", []string{title, msg}, nil, nil)
		if errors.Is(err, exec.ErrNotFound) {
			return nil
		}
		return err
	default:
		return nil
	}
}
func (n *Notifier) RunOnEventCmd(ctx context.Context, ev Event) error {
	if strings.TrimSpace(n.cfg.OnEventCmd) == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	metaEv := Event{JobID: ev.JobID, State: ev.State, Lane: ev.Lane, TS: ev.TS, Coordinator: ev.Coordinator}
	payload, err := json.Marshal(metaEv)
	if err != nil {
		return err
	}
	env := append(os.Environ(), "WOW_GATE_JOB_ID="+ev.JobID, "WOW_GATE_STATE="+ev.State, "WOW_GATE_LANE="+ev.Lane, "WOW_GATE_TS="+strconv.FormatInt(ev.TS, 10))
	if ev.Coordinator != "" {
		env = append(env, "WOW_GATE_COORDINATOR="+ev.Coordinator)
	}
	if err := n.exec(ctx, "/bin/sh", []string{"-c", n.cfg.OnEventCmd}, env, payload); err != nil {
		return errors.New("on_event_cmd failed: " + err.Error())
	}
	return nil
}
func (n *Notifier) Dispatch(ctx context.Context, ev Event) error {
	return errors.Join(n.NotifyDesktop(ctx, ev), n.RunOnEventCmd(ctx, ev))
}
