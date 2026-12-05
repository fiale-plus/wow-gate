package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/fiale-plus/wow-gate/internal/config"
	"github.com/fiale-plus/wow-gate/internal/notify"
	"github.com/fiale-plus/wow-gate/internal/store"
	"os"
	"strings"
	"time"
)

type ShimController interface {
	Spawn(context.Context, store.Job) (int, string, error)
	Ping(context.Context, string) (int, int, error)
	Steer(context.Context, string, string, string) error
	Cancel(context.Context, string, int) error
}
type EngineOptions struct {
	Config    *config.Config
	Store     *store.Store
	Shims     ShimController
	Worktrees *WorktreeManager
	// (WakeSender removed: wake pings go through notifications.on_event_cmd)
	Notifier                                         *notify.Notifier
	TickInterval, StallCheckInterval, OutboxInterval time.Duration
	Getenv                                           func(string) string
}
type Engine struct {
	opts   EngineOptions
	outbox *OutboxWorker
}

func NewEngine(o EngineOptions) *Engine {
	if o.Config == nil {
		o.Config = config.DefaultConfig("")
	}
	if o.Worktrees == nil {
		o.Worktrees = NewWorktreeManager()
	}
	if o.Getenv == nil {
		o.Getenv = os.Getenv
	}
	if o.TickInterval <= 0 {
		o.TickInterval = 250 * time.Millisecond
	}
	if o.StallCheckInterval <= 0 {
		o.StallCheckInterval = 10 * time.Second
	}
	if o.OutboxInterval <= 0 {
		o.OutboxInterval = 500 * time.Millisecond
	}
	return &Engine{o, NewOutboxWorker(o.Store, o.Config, o.Notifier)}
}
func (e *Engine) items(j store.Job, state, summary string) []store.OutboxItem {
	return BuildOutboxItems(e.opts.Config, j.ID, state, j.Lane, j.Coordinator, summary, time.Now().UnixMilli())
}
func (e *Engine) ReconcileStartup(ctx context.Context) (reattached, interrupted []string, err error) {
	jobs, err := e.opts.Store.ListActiveJobs(ctx)
	if err != nil {
		return nil, nil, err
	}
	for _, j := range jobs {
		if j.ShimSock != "" && e.opts.Shims != nil {
			if _, _, x := e.opts.Shims.Ping(ctx, j.ShimSock); x == nil {
				reattached = append(reattached, j.ID)
				continue
			}
		}
		reason := "shim unavailable after daemon startup"
		if err = e.opts.Store.MarkInterrupted(ctx, j.ID, reason, e.items(j, store.StateInterrupted, reason)); err != nil {
			return
		}
		interrupted = append(interrupted, j.ID)
	}
	return
}
func (e *Engine) CheckStallsOnce(ctx context.Context) ([]string, error) {
	jobs, err := e.opts.Store.ListActiveJobs(ctx)
	if err != nil {
		return nil, err
	}
	var blocked []string
	now := time.Now().UnixMilli()
	for _, j := range jobs {
		if j.State != store.StateRunning {
			continue
		}
		ref := j.UpdatedAt
		if j.StartedAt != nil {
			ref = *j.StartedAt
		}
		if j.LastEventAt != nil {
			ref = *j.LastEventAt
		}
		if now-ref > e.opts.Config.IdleTimeoutDuration().Milliseconds() {
			ok, err := e.opts.Store.MarkBlocked(ctx, j.ID, "idle_timeout", e.items(j, store.StateBlocked, "idle_timeout"))
			if err != nil {
				return blocked, err
			}
			if ok {
				blocked = append(blocked, j.ID)
			}
		}
	}
	return blocked, nil
}
func (e *Engine) ProcessOutboxOnce(ctx context.Context) int { return e.outbox.ProcessOnce(ctx) }
func (e *Engine) Run(ctx context.Context) {
	a := time.NewTicker(e.opts.TickInterval)
	b := time.NewTicker(e.opts.StallCheckInterval)
	c := time.NewTicker(e.opts.OutboxInterval)
	defer a.Stop()
	defer b.Stop()
	defer c.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.C:
			_, _ = e.DispatchOnce(ctx)
		case <-b.C:
			_, _ = e.CheckStallsOnce(ctx)
		case <-c.C:
			e.ProcessOutboxOnce(ctx)
		}
	}
}
func (e *Engine) DispatchOnce(ctx context.Context) (int, error) {
	jobs, err := e.opts.Store.ListQueuedJobs(ctx)
	if err != nil {
		return 0, err
	}
	started := 0
	for _, j := range jobs {
		lane, err := e.opts.Store.GetLaneState(ctx, j.Lane)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return started, err
		}
		if lane != nil && lane.CooldownUntil > time.Now().UnixMilli() {
			continue
		}
		n, err := e.opts.Store.CountActiveByLane(ctx, j.Lane)
		if err != nil {
			return started, err
		}
		cap := 2
		if l, ok := e.opts.Config.Lanes[j.Lane]; ok {
			cap = l.Concurrency
		}
		if n >= cap {
			continue
		}
		arts := []store.Artifact{}
		var spawnErr error
		if j.WorktreeMode == "auto" && j.WorktreePath == "" {
			var meta struct {
				BranchPrefix string `json:"branch_prefix"`
			}
			_ = json.Unmarshal([]byte(j.MetadataJSON), &meta)
			if meta.BranchPrefix == "" {
				meta.BranchPrefix = e.opts.Config.WorktreeBranchPrefix
			}
			j.WorktreePath, j.BranchName, spawnErr = e.opts.Worktrees.Create(ctx, j.CWD, e.opts.Config.StateDir, j.ID, meta.BranchPrefix)
		}
		if j.WorktreePath != "" && spawnErr == nil {
			existing, err := e.opts.Store.GetArtifacts(ctx, j.ID)
			if err != nil {
				return started, err
			}
			hasWorktree, hasBranch := false, false
			for _, a := range existing {
				hasWorktree = hasWorktree || a.Kind == "worktree"
				hasBranch = hasBranch || a.Kind == "branch"
			}
			if !hasWorktree {
				arts = append(arts, store.Artifact{JobID: j.ID, Kind: "worktree", URI: j.WorktreePath})
			}
			if !hasBranch {
				arts = append(arts, store.Artifact{JobID: j.ID, Kind: "branch", URI: j.BranchName})
			}
		}
		if spawnErr != nil {
			err = e.opts.Store.FinalizeJob(ctx, store.FinalizeParams{JobID: j.ID, State: store.StateFailed, ErrorKind: store.ErrorRuntime, Summary: spawnErr.Error(), Artifacts: arts, OutboxItems: e.items(j, store.StateFailed, spawnErr.Error())})
			if err != nil {
				return started, err
			}
			continue
		}
		if e.opts.Shims == nil {
			err = e.opts.Store.FinalizeJob(ctx, store.FinalizeParams{JobID: j.ID, State: store.StateFailed, ErrorKind: store.ErrorRuntime, Summary: "shim controller unavailable", Artifacts: arts, OutboxItems: e.items(j, store.StateFailed, "shim controller unavailable")})
			if err != nil {
				return started, err
			}
			continue
		}
		if err = e.opts.Store.TransitionToRunning(ctx, j.ID, 0, "", j.WorktreePath, j.BranchName, arts); err != nil {
			if errors.Is(err, store.ErrInvalidTransition) {
				continue
			}
			return started, err
		}
		pid, sock, spawnErr := e.opts.Shims.Spawn(ctx, j)
		if spawnErr != nil {
			cur, gerr := e.opts.Store.GetJob(ctx, j.ID)
			if gerr == nil && (store.IsTerminalState(cur.State) || cur.State == store.StateQueued) {
				started++
				continue
			}
			err = e.opts.Store.FinalizeJob(ctx, store.FinalizeParams{JobID: j.ID, State: store.StateFailed, ErrorKind: store.ErrorRuntime, Summary: spawnErr.Error(), OutboxItems: e.items(j, store.StateFailed, spawnErr.Error())})
			if err != nil {
				return started, err
			}
			continue
		}
		if pid > 0 || sock != "" {
			if cur, gerr := e.opts.Store.GetJob(ctx, j.ID); gerr == nil && (cur.State == store.StateRunning || cur.State == store.StateBlocked) {
				_ = e.opts.Store.UpdateShimInfo(ctx, j.ID, pid, sock)
			}
		}
		started++
	}
	return started, nil
}

type SubmitRequest struct {
	ClientJobID, Lane, Harness, CWD, WorktreeMode, BranchPrefix, Model, Effort, FallbackLane, Prompt string
	Priority                                                                                         int
	Coordinator                                                                                      string `json:"coordinator,omitempty"`
}
type SubmitResult struct {
	JobID         string `json:"job_id"`
	State         string `json:"state"`
	QueuePosition int    `json:"queue_position"`
	WorktreePath  string `json:"worktree_path"`
	BranchName    string `json:"branch_name"`
	Deduplicated  bool   `json:"deduplicated"`
}

func (e *Engine) Submit(ctx context.Context, r SubmitRequest) (*SubmitResult, error) {
	coord := strings.TrimSpace(r.Coordinator)
	if err := config.ValidateCoordinator(coord); err != nil {
		return nil, fmt.Errorf("invalid coordinator: %w", err)
	}
	lane, lc, err := e.opts.Config.ResolveLane(r.Lane, r.Harness)
	if err != nil {
		return nil, err
	}
	if r.WorktreeMode == "" {
		r.WorktreeMode = "none"
	}
	if r.WorktreeMode != "none" && r.WorktreeMode != "auto" {
		return nil, fmt.Errorf("invalid worktree mode")
	}
	if r.CWD == "" {
		r.CWD = "."
	}
	if r.Model != "" {
		lc.Model = r.Model
	}
	if r.Effort != "" {
		lc.Effort = r.Effort
	}
	if r.FallbackLane != "" {
		lc.FallbackLane = r.FallbackLane
	}
	now := time.Now()
	j := store.Job{ID: store.NewULID(now), ClientJobID: r.ClientJobID, State: store.StateQueued, Lane: lane, Harness: lc.Harness, Model: lc.Model, Effort: lc.Effort, CWD: r.CWD, WorktreeMode: r.WorktreeMode, Prompt: r.Prompt, Priority: r.Priority, FallbackLane: lc.FallbackLane, Coordinator: coord}
	if lc.RequireApproval {
		j.State = store.StateAwaitingApproval
	}
	meta, _ := json.Marshal(map[string]string{"branch_prefix": r.BranchPrefix})
	j.MetadataJSON = string(meta)
	if r.WorktreeMode == "auto" {
		prefix := r.BranchPrefix
		if prefix == "" {
			prefix = e.opts.Config.WorktreeBranchPrefix
		}
		j.WorktreePath, j.BranchName, err = e.opts.Worktrees.Create(ctx, j.CWD, e.opts.Config.StateDir, j.ID, prefix)
		if err != nil {
			return nil, err
		}
	}
	saved, dedup, err := e.opts.Store.SubmitJob(ctx, j, e.items(j, j.State, ""))
	if (dedup || err != nil) && j.WorktreePath != "" {
		_ = e.opts.Worktrees.Clean(ctx, j.CWD, j.WorktreePath, j.BranchName, true)
	}
	if err != nil {
		return nil, err
	}
	pos, err := e.opts.Store.QueuePosition(ctx, saved.ID)
	if err != nil {
		return nil, err
	}
	return &SubmitResult{saved.ID, saved.State, pos, saved.WorktreePath, saved.BranchName, dedup}, nil
}

type StatusResult struct {
	JobID         string `json:"job_id"`
	State         string `json:"state"`
	Lane          string `json:"lane"`
	Harness       string `json:"harness"`
	Model         string `json:"model"`
	ElapsedS      int64  `json:"elapsed_s"`
	QueuePosition int    `json:"queue_position"`
	LastEventID   int64  `json:"last_event_id"`
	LastSummary   string `json:"last_summary"`
	BlockedReason string `json:"blocked_reason"`
	SessionID     string `json:"session_id"`
	WorktreePath  string `json:"worktree_path"`
	BranchName    string `json:"branch_name"`
	Coordinator   string `json:"coordinator,omitempty"`
}

func (e *Engine) Status(ctx context.Context, id string) (*StatusResult, error) {
	j, err := e.opts.Store.GetJob(ctx, id)
	if err != nil {
		return nil, err
	}
	p, err := e.opts.Store.QueuePosition(ctx, id)
	if err != nil {
		return nil, err
	}
	last, err := e.opts.Store.LastEventID(ctx, id)
	if err != nil {
		return nil, err
	}
	var elapsed int64
	if j.StartedAt != nil {
		end := time.Now().UnixMilli()
		if j.FinishedAt != nil {
			end = *j.FinishedAt
		}
		elapsed = (end - *j.StartedAt) / 1000
	}
	return &StatusResult{j.ID, j.State, j.Lane, j.Harness, j.Model, elapsed, p, last, j.Summary, j.BlockedReason, j.SessionID, j.WorktreePath, j.BranchName, j.Coordinator}, nil
}

type ListResult struct {
	Jobs       []store.Job `json:"jobs"`
	ServerTime int64       `json:"server_time"`
}

func (e *Engine) List(ctx context.Context, f store.ListJobsFilter) (*ListResult, error) {
	j, err := e.opts.Store.ListJobs(ctx, f)
	if err != nil {
		return nil, err
	}
	return &ListResult{j, time.Now().UnixMilli()}, nil
}

type LogsResult struct {
	JobID       string        `json:"job_id"`
	Events      []store.Event `json:"events"`
	NextEventID int64         `json:"next_event_id"`
	HasMore     bool          `json:"has_more"`
}

func (e *Engine) Logs(ctx context.Context, id string, after int64, limit int) (*LogsResult, error) {
	if _, err := e.opts.Store.GetJob(ctx, id); err != nil {
		return nil, err
	}
	events, next, more, err := e.opts.Store.ListEvents(ctx, id, after, limit)
	if err != nil {
		return nil, err
	}
	return &LogsResult{id, events, next, more}, nil
}

type SteerResult struct {
	JobID       string `json:"job_id"`
	OK          bool   `json:"ok"`
	Mode        string `json:"mode"`
	DeliveredAt int64  `json:"delivered_at"`
}

func (e *Engine) Steer(ctx context.Context, id, mode, message string) (*SteerResult, error) {
	j, err := e.opts.Store.GetJob(ctx, id)
	if err != nil {
		return nil, err
	}
	if (j.State != store.StateRunning && j.State != store.StateBlocked) || j.ShimSock == "" || e.opts.Shims == nil {
		return nil, store.ErrInvalidTransition
	}
	if mode == "" {
		mode = "steer"
	}
	if mode != "steer" && mode != "follow_up" {
		return nil, fmt.Errorf("invalid steer mode")
	}
	if err = e.opts.Shims.Steer(ctx, j.ShimSock, mode, message); err != nil {
		return nil, err
	}
	return &SteerResult{id, true, mode, time.Now().UnixMilli()}, nil
}

type CancelResult struct {
	JobID string `json:"job_id"`
	State string `json:"state"`
}

func (e *Engine) Cancel(ctx context.Context, id, reason string) (*CancelResult, error) {
	j, err := e.opts.Store.GetJob(ctx, id)
	if err != nil {
		return nil, err
	}
	if (j.State == store.StateRunning || j.State == store.StateBlocked) && j.ShimSock != "" && e.opts.Shims != nil {
		_ = e.opts.Shims.Cancel(ctx, j.ShimSock, 5)
	}
	j, err = e.opts.Store.CancelJob(ctx, id, reason, e.items(*j, store.StateCancelled, reason))
	if err != nil {
		return nil, err
	}
	return &CancelResult{id, j.State}, nil
}

type ApproveResult struct {
	JobID string `json:"job_id"`
	State string `json:"state"`
}

func (e *Engine) Approve(ctx context.Context, id, decision, note string) (*ApproveResult, error) {
	j, err := e.opts.Store.GetJob(ctx, id)
	if err != nil {
		return nil, err
	}
	state := store.StateQueued
	if decision == "reject" {
		state = store.StateCancelled
	}
	j, err = e.opts.Store.ApproveJob(ctx, id, decision, note, e.items(*j, state, note))
	if err != nil {
		return nil, err
	}
	return &ApproveResult{id, j.State}, nil
}

type JobResult struct {
	JobID       string           `json:"job_id"`
	State       string           `json:"state"`
	ExitCode    *int             `json:"exit_code"`
	ErrorKind   string           `json:"error_kind"`
	Summary     string           `json:"summary"`
	Artifacts   []store.Artifact `json:"artifacts"`
	LogPath     string           `json:"log_path"`
	SessionID   string           `json:"session_id"`
	Coordinator string           `json:"coordinator,omitempty"`
}

func (e *Engine) Result(ctx context.Context, id string) (*JobResult, error) {
	j, err := e.opts.Store.GetJob(ctx, id)
	if err != nil {
		return nil, err
	}
	a, err := e.opts.Store.GetArtifacts(ctx, id)
	if err != nil {
		return nil, err
	}
	path := ""
	for _, v := range a {
		if v.Kind == "log" {
			path = v.URI
			break
		}
	}
	return &JobResult{id, j.State, j.ExitCode, j.ErrorKind, j.Summary, a, path, j.SessionID, j.Coordinator}, nil
}

type CleanResult struct {
	JobID string `json:"job_id"`
	OK    bool   `json:"ok"`
}

func (e *Engine) Clean(ctx context.Context, id string, force bool) (*CleanResult, error) {
	j, err := e.opts.Store.GetJob(ctx, id)
	if err != nil {
		return nil, err
	}
	if !store.IsTerminalState(j.State) {
		return nil, fmt.Errorf("cannot clean worktree for non-terminal job")
	}
	if err = e.opts.Worktrees.Clean(ctx, j.CWD, j.WorktreePath, j.BranchName, force); err != nil {
		return nil, err
	}
	if err = e.opts.Store.ClearWorktreePath(ctx, id); err != nil {
		return nil, err
	}
	return &CleanResult{id, true}, nil
}
