package core

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/fiale-plus/wow-gate/internal/config"
	"github.com/fiale-plus/wow-gate/internal/notify"
	"github.com/fiale-plus/wow-gate/internal/store"
	"math"
	"strings"
	"time"
)

func BuildOutboxItems(cfg *config.Config, id, state, lane, coordinator, summary string, ts int64) []store.OutboxItem {
	out := []store.OutboxItem{}
	if cfg.Notifications.Desktop {
		b, _ := json.Marshal(notify.Event{JobID: id, State: state, Lane: lane, Coordinator: coordinator, Summary: summary, TS: ts})
		out = append(out, store.OutboxItem{JobID: id, Target: "desktop", PayloadJSON: string(b), NextAttemptAt: ts})
	}
	if strings.TrimSpace(cfg.Notifications.OnEventCmd) != "" && config.MatchesEvent(cfg.Notifications.OnEventEvents, state) {
		b, _ := json.Marshal(notify.Event{JobID: id, State: state, Lane: lane, Coordinator: coordinator, TS: ts})
		out = append(out, store.OutboxItem{JobID: id, Target: "cmd", PayloadJSON: string(b), NextAttemptAt: ts})
	}
	return out
}

type OutboxWorker struct {
	st       *store.Store
	cfg      *config.Config
	notifier *notify.Notifier
}

func NewOutboxWorker(st *store.Store, cfg *config.Config, n *notify.Notifier) *OutboxWorker {
	if n == nil {
		n = notify.New(notify.Config{Desktop: cfg.Notifications.Desktop, OnEventCmd: cfg.Notifications.OnEventCmd})
	}
	return &OutboxWorker{st, cfg, n}
}
func (w *OutboxWorker) ProcessOnce(ctx context.Context) int {
	now := time.Now().UnixMilli()
	items, err := w.st.ListPendingOutbox(ctx, now, 100)
	if err != nil {
		return 0
	}
	count := 0
	for _, item := range items {
		if item.Attempts >= notify.MaxAttempts {
			continue
		}
		var e error
		switch item.Target {
		case "desktop", "cmd":
			var ev notify.Event
			e = json.Unmarshal([]byte(item.PayloadJSON), &ev)
			if e == nil {
				if item.Target == "desktop" {
					e = w.notifier.NotifyDesktop(ctx, ev)
				} else {
					e = w.notifier.RunOnEventCmd(ctx, ev)
				}
			}
		default:
			e = fmt.Errorf("unknown outbox target %q", item.Target)
		}
		if e == nil {
			if w.st.MarkOutboxDelivered(ctx, item.ID, time.Now().UnixMilli()) == nil {
				count++
			}
		} else {
			attempt := item.Attempts + 1
			next := int64(math.MaxInt64)
			if attempt < notify.MaxAttempts {
				next = time.Now().Add(notify.BackoffDuration(attempt)).UnixMilli()
			}
			_ = w.st.MarkOutboxRetry(ctx, item.ID, attempt, next, e.Error())
		}
	}
	return count
}
