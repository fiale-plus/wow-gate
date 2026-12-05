package adapter

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

type MockAdapter struct{}

func NewMockAdapter() *MockAdapter                               { return &MockAdapter{} }
func (*MockAdapter) Name() string                                { return "mock" }
func (*MockAdapter) CheckBinary(context.Context) (string, error) { return "mock/1.0.0", nil }
func (*MockAdapter) InitMessages(s JobSpec) ([][]byte, error) {
	b, e := json.Marshal(map[string]any{"type": "prompt", "message": s.Prompt, "session_id": s.SessionID})
	return [][]byte{append(b, '\n')}, e
}
func (*MockAdapter) SteerMessage(mode, text string) ([]byte, error) {
	if mode == "" {
		mode = "steer"
	}
	if mode != "steer" && mode != "follow_up" {
		return nil, fmt.Errorf("invalid steer mode %q", mode)
	}
	b, e := json.Marshal(map[string]string{"type": mode, "message": text})
	return append(b, '\n'), e
}
func (*MockAdapter) AbortMessage() ([]byte, error) { return []byte(`{"type":"abort"}`), nil }
func (*MockAdapter) BuildCommand(s JobSpec) (string, []string, []string) {
	sess := s.SessionID
	if sess == "" {
		sess = "mock-sess-" + s.JobID
	}
	script := `printf '{"type":"session","session_id":"%s"}\n' "$WOW_MOCK_SESSION"
 IFS= read -r initline || :
 case "$WOW_MOCK_PROMPT" in
 *MOCK_FAIL:*) code=${WOW_MOCK_PROMPT##*MOCK_FAIL:}; printf '{"type":"stderr","text":"mock failure"}\n'; exit "$code";;
 *MOCK_QUOTA*) printf '{"type":"quota","text":"rate limit exceeded: 429","retry_after":60}\n'; exit 1;;
 *MOCK_WAIT_STEER*) printf '{"type":"progress","text":"waiting for steer"}\n'; while IFS= read -r line; do case "$line" in *'"type":"abort"'*) printf '{"type":"progress","text":"aborted"}\n'; exit 130;; *'"type":"steer"'*|*'"type":"follow_up"'*) printf '{"type":"assistant","text":"steered"}\n'; case "$WOW_MOCK_PROMPT" in *MOCK_EXIT_ON_STEER*) exit 0;; esac;; esac; done;;
 *MOCK_IGNORE_ABORT*) printf '{"type":"progress","text":"ignoring abort"}\n'; sleep 30;;
 *MOCK_SLEEP:*) printf '{"type":"progress","text":"sleeping"}\n'; sleep "${WOW_MOCK_PROMPT##*MOCK_SLEEP:}"; printf '{"type":"assistant","text":"done after sleep"}\n';;
 *) printf '{"type":"assistant","text":"mock completed: %s"}\n' "$WOW_MOCK_OUTPUT";; esac`
	return "/bin/sh", []string{"-c", script}, []string{"WOW_MOCK_PROMPT=" + s.Prompt, "WOW_MOCK_OUTPUT=" + s.Prompt, "WOW_MOCK_SESSION=" + sess}
}
func (*MockAdapter) ParseLine(line []byte) ([]NormalizedEvent, error) {
	var v map[string]any
	if err := json.Unmarshal(line, &v); err != nil {
		t := strings.TrimSpace(string(line))
		if t == "" {
			return nil, nil
		}
		return []NormalizedEvent{{Kind: "progress", Text: t}}, nil
	}
	kind, _ := v["type"].(string)
	text, _ := v["text"].(string)
	sid, _ := v["session_id"].(string)
	ev := NormalizedEvent{Kind: kind, Text: text, SessionID: sid, URLs: ExtractURLs(text)}
	if kind == "quota" || IsQuotaText(text) {
		ev.IsQuotaError = true
		if n, ok := v["retry_after"].(float64); ok {
			ev.QuotaRetryAfterSec = int(n)
		}
	}
	if ev.URLs == nil {
		ev.URLs = nil
	}
	if kind == "" {
		return nil, fmt.Errorf("missing event type")
	}
	_ = strconv.Itoa
	return []NormalizedEvent{ev}, nil
}
