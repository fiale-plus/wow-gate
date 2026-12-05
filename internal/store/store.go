package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// Store is a SQLite (WAL) backed persistence layer.
type Store struct {
	db *sql.DB
}

func nowMS() int64 { return time.Now().UnixMilli() }

// Open opens (creating if needed) the database at dbPath and migrates the schema.
func Open(dbPath string) (*Store, error) {
	const q = "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_txlock=immediate"
	var dsn string
	if dbPath == ":memory:" {
		dsn = "file::memory:?" + q
	} else {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
			return nil, fmt.Errorf("store: mkdir: %w", err)
		}
		dsn = "file:" + dbPath + "?" + q
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open: %w", err)
	}
	db.SetMaxOpenConns(1)
	ctx := context.Background()
	for _, p := range pragmas {
		if _, err := db.ExecContext(ctx, p); err != nil {
			db.Close()
			return nil, fmt.Errorf("store: %s: %w", p, err)
		}
	}
	for _, s := range schemaStmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			db.Close()
			return nil, fmt.Errorf("store: schema: %w", err)
		}
	}
	rows, err := db.QueryContext(ctx, `PRAGMA table_info(jobs)`)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("store: inspect jobs schema: %w", err)
	}
	hasCoordinator := false
	for rows.Next() {
		var cid, notnull, pk int
		var name, typ string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			db.Close()
			return nil, fmt.Errorf("store: inspect jobs schema: %w", err)
		}
		if name == "coordinator" {
			hasCoordinator = true
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		db.Close()
		return nil, fmt.Errorf("store: inspect jobs schema: %w", err)
	}
	rows.Close()
	if !hasCoordinator {
		if _, err := db.ExecContext(ctx, `ALTER TABLE jobs ADD COLUMN coordinator TEXT NOT NULL DEFAULT ''`); err != nil {
			db.Close()
			return nil, fmt.Errorf("store: migrate coordinator: %w", err)
		}
	}
	return &Store{db: db}, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

func (s *Store) withTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// ---- helpers ----

type querier interface {
	QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row
	QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error)
}

type scanner interface{ Scan(dest ...any) error }

const jobCols = `id, client_job_id, state, lane, harness, model, effort, cwd, worktree_mode, worktree_path, branch_name, prompt, priority, fallback_lane, fallback_used, coordinator, session_id, shim_pid, shim_sock, summary, exit_code, error_kind, blocked_reason, metadata_json, created_at, started_at, last_event_at, updated_at, finished_at`

func scanJob(r scanner) (*Job, error) {
	var j Job
	var cid sql.NullString
	var fb int
	var ec, sa, le, fa sql.NullInt64
	err := r.Scan(&j.ID, &cid, &j.State, &j.Lane, &j.Harness, &j.Model, &j.Effort, &j.CWD, &j.WorktreeMode, &j.WorktreePath, &j.BranchName, &j.Prompt, &j.Priority, &j.FallbackLane, &fb, &j.Coordinator, &j.SessionID, &j.ShimPID, &j.ShimSock, &j.Summary, &ec, &j.ErrorKind, &j.BlockedReason, &j.MetadataJSON, &j.CreatedAt, &sa, &le, &j.UpdatedAt, &fa)
	if err != nil {
		return nil, err
	}
	j.ClientJobID = cid.String
	j.FallbackUsed = fb != 0
	if ec.Valid {
		v := int(ec.Int64)
		j.ExitCode = &v
	}
	if sa.Valid {
		v := sa.Int64
		j.StartedAt = &v
	}
	if le.Valid {
		v := le.Int64
		j.LastEventAt = &v
	}
	if fa.Valid {
		v := fa.Int64
		j.FinishedAt = &v
	}
	return &j, nil
}

func getJobQ(ctx context.Context, q querier, id string) (*Job, error) {
	j, err := scanJob(q.QueryRowContext(ctx, `SELECT `+jobCols+` FROM jobs WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return j, err
}

func queryJobs(ctx context.Context, q querier, query string, args ...any) ([]Job, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Job{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *j)
	}
	return out, rows.Err()
}

func statePayload(state, reason string) string {
	m := map[string]string{"state": state}
	if reason != "" {
		m["reason"] = reason
	}
	b, _ := json.Marshal(m)
	return string(b)
}

func insertEvent(ctx context.Context, q querier, jobID, kind, payload string, ts int64) (int64, error) {
	if ts == 0 {
		ts = nowMS()
	}
	if payload == "" {
		payload = "{}"
	}
	res, err := q.ExecContext(ctx, `INSERT INTO events (job_id, ts, kind, payload_json) VALUES (?,?,?,?)`, jobID, ts, kind, payload)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func insertOutbox(ctx context.Context, q querier, jobID string, eventID int64, items []OutboxItem) error {
	for _, it := range items {
		if it.JobID == "" {
			it.JobID = jobID
		}
		if it.EventID == nil && eventID != 0 {
			e := eventID
			it.EventID = &e
		}
		if it.NextAttemptAt == 0 {
			it.NextAttemptAt = nowMS()
		}
		if it.PayloadJSON == "" {
			it.PayloadJSON = "{}"
		}
		if _, err := q.ExecContext(ctx, `INSERT INTO outbox (job_id, event_id, target, payload_json, attempts, next_attempt_at, delivered_at, last_error) VALUES (?,?,?,?,?,?,?,?)`,
			it.JobID, it.EventID, it.Target, it.PayloadJSON, it.Attempts, it.NextAttemptAt, it.DeliveredAt, it.LastError); err != nil {
			return err
		}
	}
	return nil
}

func insertArtifacts(ctx context.Context, q querier, jobID string, arts []Artifact) error {
	for _, a := range arts {
		now := nowMS()
		if a.ID == "" {
			a.ID = NewULID(time.UnixMilli(now))
		}
		if a.JobID == "" {
			a.JobID = jobID
		}
		if a.CreatedAt == 0 {
			a.CreatedAt = now
		}
		if _, err := q.ExecContext(ctx, `INSERT INTO artifacts (id, job_id, kind, uri, label, created_at) VALUES (?,?,?,?,?,?)`,
			a.ID, a.JobID, a.Kind, a.URI, a.Label, a.CreatedAt); err != nil {
			return err
		}
	}
	return nil
}

func nullStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// ---- jobs ----

// SubmitJob inserts a job (idempotent on ClientJobID). Returns (job, deduplicated, err).
func (s *Store) SubmitJob(ctx context.Context, job Job, outboxItems []OutboxItem) (*Job, bool, error) {
	var result *Job
	var dedup bool
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if job.ClientJobID != "" {
			ex, err := scanJob(tx.QueryRowContext(ctx, `SELECT `+jobCols+` FROM jobs WHERE client_job_id = ?`, job.ClientJobID))
			if err == nil {
				result, dedup = ex, true
				return nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		now := time.Now()
		if job.ID == "" {
			job.ID = NewULID(now)
		}
		if job.CreatedAt == 0 {
			job.CreatedAt = now.UnixMilli()
		}
		if job.UpdatedAt == 0 {
			job.UpdatedAt = job.CreatedAt
		}
		if job.WorktreeMode == "" {
			job.WorktreeMode = "none"
		}
		if job.ErrorKind == "" {
			job.ErrorKind = ErrorNone
		}
		if job.MetadataJSON == "" {
			job.MetadataJSON = "{}"
		}
		if job.State == "" {
			job.State = StateQueued
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO jobs (`+jobCols+`) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			job.ID, nullStr(job.ClientJobID), job.State, job.Lane, job.Harness, job.Model, job.Effort, job.CWD, job.WorktreeMode, job.WorktreePath, job.BranchName, job.Prompt, job.Priority, job.FallbackLane, boolInt(job.FallbackUsed), job.Coordinator, job.SessionID, job.ShimPID, job.ShimSock, job.Summary, job.ExitCode, job.ErrorKind, job.BlockedReason, job.MetadataJSON, job.CreatedAt, job.StartedAt, job.LastEventAt, job.UpdatedAt, job.FinishedAt)
		if err != nil {
			return err
		}
		evID, err := insertEvent(ctx, tx, job.ID, "state", statePayload(job.State, ""), job.CreatedAt)
		if err != nil {
			return err
		}
		if job.State == StateAwaitingApproval {
			if _, err := tx.ExecContext(ctx, `INSERT INTO approvals (id, job_id, kind, requested_by, status, note, created_at) VALUES (?,?,?,?,?,?,?)`,
				NewULID(now), job.ID, "launch", "", "pending", "", job.CreatedAt); err != nil {
				return err
			}
		}
		if err := insertOutbox(ctx, tx, job.ID, evID, outboxItems); err != nil {
			return err
		}
		j := job
		result = &j
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return result, dedup, nil
}

func (s *Store) GetJob(ctx context.Context, id string) (*Job, error) {
	return getJobQ(ctx, s.db, id)
}

func (s *Store) ListJobs(ctx context.Context, f ListJobsFilter) ([]Job, error) {
	var where []string
	var args []any
	if len(f.States) > 0 {
		ph := make([]string, len(f.States))
		for i, st := range f.States {
			ph[i] = "?"
			args = append(args, st)
		}
		where = append(where, "state IN ("+strings.Join(ph, ",")+")")
	}
	if f.Lane != "" {
		where = append(where, "lane = ?")
		args = append(args, f.Lane)
	}
	if f.SinceMS > 0 {
		where = append(where, "updated_at >= ?")
		args = append(args, f.SinceMS)
	}
	q := `SELECT ` + jobCols + ` FROM jobs`
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 20
	}
	q += " ORDER BY created_at DESC, id DESC LIMIT ?"
	args = append(args, limit)
	return queryJobs(ctx, s.db, q, args...)
}

func (s *Store) QueuePosition(ctx context.Context, jobID string) (int, error) {
	j, err := s.GetJob(ctx, jobID)
	if err != nil {
		return 0, err
	}
	if j.State != StateQueued {
		return 0, nil
	}
	var n int
	err = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs WHERE state = 'queued' AND lane = ? AND (priority > ? OR (priority = ? AND (created_at < ? OR (created_at = ? AND id < ?))))`,
		j.Lane, j.Priority, j.Priority, j.CreatedAt, j.CreatedAt, j.ID).Scan(&n)
	return n + 1, err
}

func (s *Store) CountActiveByLane(ctx context.Context, lane string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs WHERE lane = ? AND state IN ('running','blocked')`, lane).Scan(&n)
	return n, err
}

func (s *Store) ListQueuedJobs(ctx context.Context) ([]Job, error) {
	return queryJobs(ctx, s.db, `SELECT `+jobCols+` FROM jobs WHERE state = 'queued' ORDER BY priority DESC, created_at ASC, id ASC`)
}

func (s *Store) ListActiveJobs(ctx context.Context) ([]Job, error) {
	return queryJobs(ctx, s.db, `SELECT `+jobCols+` FROM jobs WHERE state IN ('running','blocked') ORDER BY created_at ASC, id ASC`)
}

func (s *Store) TransitionToRunning(ctx context.Context, jobID string, shimPID int, shimSock, worktreePath, branchName string, artifacts []Artifact) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		j, err := getJobQ(ctx, tx, jobID)
		if err != nil {
			return err
		}
		if j.State != StateQueued {
			return ErrInvalidTransition
		}
		now := nowMS()
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET state='running', shim_pid=?, shim_sock=?,
			worktree_path = CASE WHEN ? <> '' THEN ? ELSE worktree_path END,
			branch_name = CASE WHEN ? <> '' THEN ? ELSE branch_name END,
			started_at=?, last_event_at=?, updated_at=? WHERE id=?`,
			shimPID, shimSock, worktreePath, worktreePath, branchName, branchName, now, now, now, jobID); err != nil {
			return err
		}
		if err := insertArtifacts(ctx, tx, jobID, artifacts); err != nil {
			return err
		}
		_, err = insertEvent(ctx, tx, jobID, "state", statePayload(StateRunning, ""), now)
		return err
	})
}

func (s *Store) UpdateShimInfo(ctx context.Context, jobID string, shimPID int, shimSock string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE jobs SET shim_pid=?, shim_sock=?, updated_at=? WHERE id=?`, shimPID, shimSock, nowMS(), jobID)
	return checkAffected(res, err)
}

func checkAffected(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// ---- events ----

func (s *Store) AppendEvent(ctx context.Context, ev Event, sessionID string, resumeIfBlocked bool) (int64, error) {
	var id int64
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		j, err := getJobQ(ctx, tx, ev.JobID)
		if err != nil {
			return err
		}
		now := nowMS()
		if ev.TS == 0 {
			ev.TS = now
		}
		id, err = insertEvent(ctx, tx, ev.JobID, ev.Kind, ev.PayloadJSON, ev.TS)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET last_event_at=?, updated_at=?, session_id = CASE WHEN ? <> '' THEN ? ELSE session_id END WHERE id=?`,
			ev.TS, now, sessionID, sessionID, ev.JobID); err != nil {
			return err
		}
		if resumeIfBlocked && j.State == StateBlocked {
			if _, err := tx.ExecContext(ctx, `UPDATE jobs SET state='running', blocked_reason='' WHERE id=?`, ev.JobID); err != nil {
				return err
			}
			if _, err := insertEvent(ctx, tx, ev.JobID, "state", statePayload(StateRunning, "resumed"), now); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return id, nil
}

func (s *Store) ListEvents(ctx context.Context, jobID string, afterEventID int64, limit int) ([]Event, int64, bool, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT event_id, job_id, ts, kind, payload_json FROM events WHERE job_id=? AND event_id > ? ORDER BY event_id ASC LIMIT ?`, jobID, afterEventID, limit+1)
	if err != nil {
		return nil, afterEventID, false, err
	}
	defer rows.Close()
	evs := []Event{}
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.EventID, &e.JobID, &e.TS, &e.Kind, &e.PayloadJSON); err != nil {
			return nil, afterEventID, false, err
		}
		evs = append(evs, e)
	}
	if err := rows.Err(); err != nil {
		return nil, afterEventID, false, err
	}
	more := false
	if len(evs) > limit {
		more = true
		evs = evs[:limit]
	}
	next := afterEventID
	if len(evs) > 0 {
		next = evs[len(evs)-1].EventID
	}
	return evs, next, more, nil
}

func (s *Store) LastEventID(ctx context.Context, jobID string) (int64, error) {
	var id int64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(event_id),0) FROM events WHERE job_id=?`, jobID).Scan(&id)
	return id, err
}

// ---- transitions ----

func (s *Store) MarkBlocked(ctx context.Context, jobID, reason string, outboxItems []OutboxItem) (bool, error) {
	ok := false
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		j, err := getJobQ(ctx, tx, jobID)
		if err != nil {
			return err
		}
		if j.State != StateRunning {
			return nil
		}
		now := nowMS()
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET state='blocked', blocked_reason=?, updated_at=? WHERE id=?`, reason, now, jobID); err != nil {
			return err
		}
		evID, err := insertEvent(ctx, tx, jobID, "state", statePayload(StateBlocked, reason), now)
		if err != nil {
			return err
		}
		if err := insertOutbox(ctx, tx, jobID, evID, outboxItems); err != nil {
			return err
		}
		ok = true
		return nil
	})
	return ok, err
}

func (s *Store) FinalizeJob(ctx context.Context, p FinalizeParams) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		j, err := getJobQ(ctx, tx, p.JobID)
		if err != nil {
			return err
		}
		now := nowMS()
		if j.State == StateCancelled {
			_, err := tx.ExecContext(ctx, `UPDATE jobs SET
				exit_code=COALESCE(?, exit_code),
				summary=CASE WHEN summary='' AND ?<>'' THEN ? ELSE summary END,
				session_id=CASE WHEN ?<>'' THEN ? ELSE session_id END,
				updated_at=? WHERE id=?`,
				p.ExitCode, p.Summary, p.Summary, p.SessionID, p.SessionID, now, p.JobID)
			if err != nil {
				return err
			}
			return insertArtifacts(ctx, tx, p.JobID, p.Artifacts)
		}
		ek := p.ErrorKind
		if ek == "" {
			ek = ErrorNone
		}
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET state=?, exit_code=?, error_kind=?, summary=?,
			session_id = CASE WHEN ? <> '' THEN ? ELSE session_id END,
			blocked_reason='', finished_at=?, updated_at=? WHERE id=?`,
			p.State, p.ExitCode, ek, p.Summary, p.SessionID, p.SessionID, now, now, p.JobID); err != nil {
			return err
		}
		if err := insertArtifacts(ctx, tx, p.JobID, p.Artifacts); err != nil {
			return err
		}
		evID, err := insertEvent(ctx, tx, p.JobID, "state", statePayload(p.State, ""), now)
		if err != nil {
			return err
		}
		return insertOutbox(ctx, tx, p.JobID, evID, p.OutboxItems)
	})
}

func (s *Store) MarkInterrupted(ctx context.Context, jobID, reason string, outboxItems []OutboxItem) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		j, err := getJobQ(ctx, tx, jobID)
		if err != nil {
			return err
		}
		if j.State != StateRunning && j.State != StateBlocked {
			return ErrInvalidTransition
		}
		now := nowMS()
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET state='interrupted', error_kind='interrupted',
			summary = CASE WHEN summary = '' THEN ? ELSE summary END,
			blocked_reason='', finished_at=?, updated_at=? WHERE id=?`, reason, now, now, jobID); err != nil {
			return err
		}
		evID, err := insertEvent(ctx, tx, jobID, "state", statePayload(StateInterrupted, reason), now)
		if err != nil {
			return err
		}
		return insertOutbox(ctx, tx, jobID, evID, outboxItems)
	})
}

func (s *Store) ApproveJob(ctx context.Context, jobID, decision, note string, outboxItems []OutboxItem) (*Job, error) {
	if decision != "approve" && decision != "reject" {
		return nil, fmt.Errorf("store: invalid decision %q", decision)
	}
	var out *Job
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		j, err := getJobQ(ctx, tx, jobID)
		if err != nil {
			return err
		}
		if j.State != StateAwaitingApproval {
			return ErrInvalidTransition
		}
		now := nowMS()
		status, newState := "approved", StateQueued
		if decision == "reject" {
			status, newState = "rejected", StateCancelled
		}
		if _, err := tx.ExecContext(ctx, `UPDATE approvals SET status=?, note=?, resolved_at=? WHERE job_id=? AND status='pending'`, status, note, now, jobID); err != nil {
			return err
		}
		pl, _ := json.Marshal(map[string]string{"decision": decision, "status": status, "note": note})
		if _, err := insertEvent(ctx, tx, jobID, "approval", string(pl), now); err != nil {
			return err
		}
		if newState == StateCancelled {
			_, err = tx.ExecContext(ctx, `UPDATE jobs SET state='cancelled', error_kind='cancelled', finished_at=?, updated_at=? WHERE id=?`, now, now, jobID)
		} else {
			_, err = tx.ExecContext(ctx, `UPDATE jobs SET state='queued', updated_at=? WHERE id=?`, now, jobID)
		}
		if err != nil {
			return err
		}
		evID, err := insertEvent(ctx, tx, jobID, "state", statePayload(newState, note), now)
		if err != nil {
			return err
		}
		if err := insertOutbox(ctx, tx, jobID, evID, outboxItems); err != nil {
			return err
		}
		out, err = getJobQ(ctx, tx, jobID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) CancelJob(ctx context.Context, jobID, reason string, outboxItems []OutboxItem) (*Job, error) {
	var out *Job
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		j, err := getJobQ(ctx, tx, jobID)
		if err != nil {
			return err
		}
		if IsTerminalState(j.State) {
			return ErrInvalidTransition
		}
		now := nowMS()
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET state='cancelled', error_kind='cancelled', blocked_reason='', finished_at=?, updated_at=? WHERE id=?`, now, now, jobID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE approvals SET status='rejected', resolved_at=? WHERE job_id=? AND status='pending'`, now, jobID); err != nil {
			return err
		}
		evID, err := insertEvent(ctx, tx, jobID, "state", statePayload(StateCancelled, reason), now)
		if err != nil {
			return err
		}
		if err := insertOutbox(ctx, tx, jobID, evID, outboxItems); err != nil {
			return err
		}
		out, err = getJobQ(ctx, tx, jobID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) FallbackJob(ctx context.Context, jobID, newLane, newHarness, newModel, newEffort string, outboxItems []OutboxItem) (bool, error) {
	ok := false
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		j, err := getJobQ(ctx, tx, jobID)
		if err != nil {
			return err
		}
		if j.FallbackUsed {
			return nil
		}
		now := nowMS()
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET lane=?, harness=?, model=?, effort=?, fallback_used=1, state='queued',
			session_id=CASE WHEN harness=? THEN session_id ELSE '' END,
			shim_pid=0, shim_sock='', blocked_reason='', finished_at=NULL, updated_at=? WHERE id=?`,
			newLane, newHarness, newModel, newEffort, newHarness, now, jobID); err != nil {
			return err
		}
		pl, _ := json.Marshal(map[string]string{"state": StateQueued, "reason": "quota_fallback", "from_lane": j.Lane, "lane": newLane})
		evID, err := insertEvent(ctx, tx, jobID, "quota", string(pl), now)
		if err != nil {
			return err
		}
		if err := insertOutbox(ctx, tx, jobID, evID, outboxItems); err != nil {
			return err
		}
		ok = true
		return nil
	})
	return ok, err
}

// ---- artifacts ----

func (s *Store) GetArtifacts(ctx context.Context, jobID string) ([]Artifact, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, job_id, kind, uri, label, created_at FROM artifacts WHERE job_id=? ORDER BY created_at ASC, id ASC`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Artifact{}
	for rows.Next() {
		var a Artifact
		if err := rows.Scan(&a.ID, &a.JobID, &a.Kind, &a.URI, &a.Label, &a.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) AddArtifacts(ctx context.Context, artifacts []Artifact) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		return insertArtifacts(ctx, tx, "", artifacts)
	})
}

func (s *Store) ClearWorktreePath(ctx context.Context, jobID string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE jobs SET worktree_path='', updated_at=? WHERE id=?`, nowMS(), jobID)
	return checkAffected(res, err)
}

// ---- lanes ----

func (s *Store) SetLaneCooldown(ctx context.Context, lane string, untilMS int64, reason string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO lanes_state (lane, cooldown_until, reason, updated_at) VALUES (?,?,?,?)
		ON CONFLICT(lane) DO UPDATE SET cooldown_until=excluded.cooldown_until, reason=excluded.reason, updated_at=excluded.updated_at`,
		lane, untilMS, reason, nowMS())
	return err
}

func (s *Store) GetLaneState(ctx context.Context, lane string) (*LaneState, error) {
	var ls LaneState
	err := s.db.QueryRowContext(ctx, `SELECT lane, cooldown_until, reason, updated_at FROM lanes_state WHERE lane=?`, lane).
		Scan(&ls.Lane, &ls.CooldownUntil, &ls.Reason, &ls.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &ls, nil
}

// ---- outbox ----

func (s *Store) EnqueueOutbox(ctx context.Context, items []OutboxItem) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		return insertOutbox(ctx, tx, "", 0, items)
	})
}

func (s *Store) ListPendingOutbox(ctx context.Context, nowMS int64, limit int) ([]OutboxItem, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id, job_id, event_id, target, payload_json, attempts, next_attempt_at, delivered_at, last_error FROM outbox WHERE delivered_at IS NULL AND next_attempt_at <= ? ORDER BY id ASC LIMIT ?`, nowMS, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []OutboxItem{}
	for rows.Next() {
		var o OutboxItem
		var ev, del sql.NullInt64
		if err := rows.Scan(&o.ID, &o.JobID, &ev, &o.Target, &o.PayloadJSON, &o.Attempts, &o.NextAttemptAt, &del, &o.LastError); err != nil {
			return nil, err
		}
		if ev.Valid {
			v := ev.Int64
			o.EventID = &v
		}
		if del.Valid {
			v := del.Int64
			o.DeliveredAt = &v
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

func (s *Store) MarkOutboxDelivered(ctx context.Context, id int64, deliveredAtMS int64) error {
	res, err := s.db.ExecContext(ctx, `UPDATE outbox SET delivered_at=? WHERE id=?`, deliveredAtMS, id)
	return checkAffected(res, err)
}

func (s *Store) MarkOutboxRetry(ctx context.Context, id int64, attempts int, nextAttemptAtMS int64, lastErr string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE outbox SET attempts=?, next_attempt_at=?, last_error=? WHERE id=?`, attempts, nextAttemptAtMS, lastErr, id)
	return checkAffected(res, err)
}
