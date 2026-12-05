package store

import "errors"

// Job states.
const (
	StateQueued           = "queued"
	StateAwaitingApproval = "awaiting_approval"
	StateRunning          = "running"
	StateBlocked          = "blocked"
	StateDone             = "done"
	StateFailed           = "failed"
	StateCancelled        = "cancelled"
	StateInterrupted      = "interrupted"
)

// Error kinds.
const (
	ErrorNone        = "none"
	ErrorRuntime     = "runtime"
	ErrorQuota       = "quota"
	ErrorTimeout     = "timeout"
	ErrorCancelled   = "cancelled"
	ErrorInterrupted = "interrupted"
)

var (
	ErrNotFound          = errors.New("not found")
	ErrInvalidTransition = errors.New("invalid state transition")
)

// IsTerminalState reports whether state is a terminal job state.
func IsTerminalState(state string) bool {
	switch state {
	case StateDone, StateFailed, StateCancelled, StateInterrupted:
		return true
	}
	return false
}

type Job struct {
	ID            string `json:"job_id"`
	ClientJobID   string `json:"client_job_id,omitempty"`
	State         string `json:"state"`
	Lane          string `json:"lane"`
	Harness       string `json:"harness"`
	Model         string `json:"model"`
	Effort        string `json:"effort"`
	CWD           string `json:"cwd"`
	WorktreeMode  string `json:"worktree_mode"`
	WorktreePath  string `json:"worktree_path"`
	BranchName    string `json:"branch_name"`
	Prompt        string `json:"prompt,omitempty"`
	Priority      int    `json:"priority"`
	FallbackLane  string `json:"fallback_lane,omitempty"`
	FallbackUsed  bool   `json:"fallback_used"`
	Coordinator   string `json:"coordinator,omitempty"`
	SessionID     string `json:"session_id"`
	ShimPID       int    `json:"shim_pid,omitempty"`
	ShimSock      string `json:"shim_sock,omitempty"`
	Summary       string `json:"summary"`
	ExitCode      *int   `json:"exit_code"`
	ErrorKind     string `json:"error_kind"`
	BlockedReason string `json:"blocked_reason"`
	MetadataJSON  string `json:"metadata_json,omitempty"`
	CreatedAt     int64  `json:"created_at"`
	StartedAt     *int64 `json:"started_at"`
	LastEventAt   *int64 `json:"last_event_at"`
	UpdatedAt     int64  `json:"updated_at"`
	FinishedAt    *int64 `json:"finished_at"`
}

type Event struct {
	EventID     int64  `json:"event_id"`
	JobID       string `json:"job_id"`
	TS          int64  `json:"ts"`
	Kind        string `json:"kind"`
	PayloadJSON string `json:"payload_json"`
}

type Approval struct {
	ID          string `json:"id"`
	JobID       string `json:"job_id"`
	Kind        string `json:"kind"`
	RequestedBy string `json:"requested_by"`
	Status      string `json:"status"`
	Note        string `json:"note"`
	CreatedAt   int64  `json:"created_at"`
	ResolvedAt  *int64 `json:"resolved_at"`
}

type Artifact struct {
	ID        string `json:"id"`
	JobID     string `json:"job_id"`
	Kind      string `json:"kind"`
	URI       string `json:"uri"`
	Label     string `json:"label"`
	CreatedAt int64  `json:"created_at"`
}

type OutboxItem struct {
	ID            int64  `json:"id"`
	JobID         string `json:"job_id"`
	EventID       *int64 `json:"event_id"`
	Target        string `json:"target"`
	PayloadJSON   string `json:"payload_json"`
	Attempts      int    `json:"attempts"`
	NextAttemptAt int64  `json:"next_attempt_at"`
	DeliveredAt   *int64 `json:"delivered_at"`
	LastError     string `json:"last_error"`
}

type LaneState struct {
	Lane          string `json:"lane"`
	CooldownUntil int64  `json:"cooldown_until"`
	Reason        string `json:"reason"`
	UpdatedAt     int64  `json:"updated_at"`
}

type ListJobsFilter struct {
	States  []string
	Lane    string
	SinceMS int64
	Limit   int
}

type FinalizeParams struct {
	JobID       string
	State       string
	ExitCode    *int
	ErrorKind   string
	Summary     string
	SessionID   string
	Artifacts   []Artifact
	OutboxItems []OutboxItem
}
