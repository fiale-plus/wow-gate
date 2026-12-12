package adapter

import (
	"context"
	"strings"
)

type JobSpec struct {
	JobID     string
	Prompt    string
	Model     string
	Effort    string
	CWD       string
	SessionID string
	Env       []string
	ExtraArgs []string
	Metadata  map[string]any
}
type ExtractedURL struct {
	Kind  string `json:"kind"`
	URI   string `json:"uri"`
	Label string `json:"label,omitempty"`
}
type NormalizedEvent struct {
	Kind               string         `json:"kind"`
	Text               string         `json:"text,omitempty"`
	SessionID          string         `json:"session_id,omitempty"`
	IsQuotaError       bool           `json:"is_quota_error,omitempty"`
	QuotaRetryAfterSec int            `json:"quota_retry_after_sec,omitempty"`
	URLs               []ExtractedURL `json:"urls,omitempty"`
	Data               map[string]any `json:"data,omitempty"`
	TurnComplete       bool           `json:"turn_complete,omitempty"`
}
type Adapter interface {
	Name() string
	CheckBinary(ctx context.Context) (version string, err error)
	BuildCommand(spec JobSpec) (bin string, args []string, extraEnv []string)
	InitMessages(spec JobSpec) ([][]byte, error)
	SteerMessage(mode, text string) ([]byte, error)
	AbortMessage() ([]byte, error)
	ParseLine(line []byte) ([]NormalizedEvent, error)
}

func IsQuotaText(s string) bool {
	s = strings.ToLower(s)
	for _, term := range []string{"rate limit", "rate_limit", "quota", "429", "overloaded", "resource_exhausted", "too many requests"} {
		if strings.Contains(s, term) {
			return true
		}
	}
	return false
}
