package store

var pragmas = []string{
	"PRAGMA journal_mode = WAL",
	"PRAGMA synchronous = NORMAL",
	"PRAGMA busy_timeout = 5000",
	"PRAGMA foreign_keys = ON",
}

var schemaStmts = []string{
	`CREATE TABLE IF NOT EXISTS jobs (
  id              TEXT PRIMARY KEY,
  client_job_id   TEXT UNIQUE,
  state           TEXT NOT NULL,
  lane            TEXT NOT NULL,
  harness         TEXT NOT NULL,
  model           TEXT NOT NULL DEFAULT '',
  effort          TEXT NOT NULL DEFAULT '',
  cwd             TEXT NOT NULL,
  worktree_mode   TEXT NOT NULL DEFAULT 'none',
  worktree_path   TEXT NOT NULL DEFAULT '',
  branch_name     TEXT NOT NULL DEFAULT '',
  prompt          TEXT NOT NULL,
  priority        INTEGER NOT NULL DEFAULT 0,
  fallback_lane   TEXT NOT NULL DEFAULT '',
  fallback_used   INTEGER NOT NULL DEFAULT 0,
  coordinator     TEXT NOT NULL DEFAULT '',
  session_id      TEXT NOT NULL DEFAULT '',
  shim_pid        INTEGER NOT NULL DEFAULT 0,
  shim_sock       TEXT NOT NULL DEFAULT '',
  summary         TEXT NOT NULL DEFAULT '',
  exit_code       INTEGER,
  error_kind      TEXT NOT NULL DEFAULT 'none',
  blocked_reason  TEXT NOT NULL DEFAULT '',
  metadata_json   TEXT NOT NULL DEFAULT '{}',
  created_at      INTEGER NOT NULL,
  started_at      INTEGER,
  last_event_at   INTEGER,
  updated_at      INTEGER NOT NULL,
  finished_at     INTEGER
)`,
	`CREATE INDEX IF NOT EXISTS idx_jobs_queue ON jobs(state, lane, priority DESC, created_at ASC)`,
	`CREATE INDEX IF NOT EXISTS idx_jobs_updated ON jobs(updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS events (
  event_id     INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id       TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  ts           INTEGER NOT NULL,
  kind         TEXT NOT NULL,
  payload_json TEXT NOT NULL
)`,
	`CREATE INDEX IF NOT EXISTS idx_events_job_cursor ON events(job_id, event_id)`,
	`CREATE TABLE IF NOT EXISTS approvals (
  id           TEXT PRIMARY KEY,
  job_id       TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  kind         TEXT NOT NULL,
  requested_by TEXT NOT NULL DEFAULT '',
  status       TEXT NOT NULL,
  note         TEXT NOT NULL DEFAULT '',
  created_at   INTEGER NOT NULL,
  resolved_at  INTEGER
)`,
	`CREATE TABLE IF NOT EXISTS artifacts (
  id         TEXT PRIMARY KEY,
  job_id     TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  kind       TEXT NOT NULL,
  uri        TEXT NOT NULL,
  label      TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL
)`,
	`CREATE INDEX IF NOT EXISTS idx_artifacts_job ON artifacts(job_id)`,
	`CREATE TABLE IF NOT EXISTS outbox (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id          TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  event_id        INTEGER,
  target          TEXT NOT NULL,
  payload_json    TEXT NOT NULL,
  attempts        INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL,
  delivered_at    INTEGER,
  last_error      TEXT NOT NULL DEFAULT ''
)`,
	`CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox(delivered_at, next_attempt_at)`,
	`CREATE TABLE IF NOT EXISTS lanes_state (
  lane           TEXT PRIMARY KEY,
  cooldown_until INTEGER NOT NULL DEFAULT 0,
  reason         TEXT NOT NULL DEFAULT '',
  updated_at     INTEGER NOT NULL
)`,
}
