package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fiale-plus/wow-gate/internal/adapter"
	"github.com/fiale-plus/wow-gate/internal/config"
	"github.com/fiale-plus/wow-gate/internal/core"
	"github.com/fiale-plus/wow-gate/internal/notify"
	"github.com/fiale-plus/wow-gate/internal/shim"
	"github.com/fiale-plus/wow-gate/internal/store"
)

// ServerOptions configures NewServer.
type ServerOptions struct {
	Config                                           *config.Config
	ConfigPath                                       string
	Store                                            *store.Store
	Registry                                         *adapter.Registry
	Shims                                            core.ShimController
	ExePath                                          string
	Notifier                                         *notify.Notifier
	TickInterval, StallCheckInterval, OutboxInterval time.Duration
	Getenv                                           func(string) string
}

// Server is the Unix-socket RPC daemon.
type Server struct {
	opts     ServerOptions
	cfg      *config.Config
	st       *store.Store
	ownStore bool
	reg      *adapter.Registry
	eng      *core.Engine

	ready     chan struct{}
	readyOnce sync.Once
	stop      chan struct{}
	stopOnce  sync.Once
	closeOnce sync.Once

	mu          sync.Mutex
	reattached  []string
	interrupted []string
}

// detachedShims spawns real detached shim processes.
type detachedShims struct{ exe, stateDir, configPath string }

func (d detachedShims) Spawn(ctx context.Context, j store.Job) (int, string, error) {
	exe := d.exe
	if exe == "" {
		var err error
		if exe, err = os.Executable(); err != nil {
			return 0, "", err
		}
	}
	return shim.SpawnDetached(ctx, exe, j.ID, d.stateDir, d.configPath)
}
func (detachedShims) Ping(ctx context.Context, sock string) (int, int, error) {
	return shim.Ping(ctx, sock)
}
func (detachedShims) Steer(ctx context.Context, sock, mode, msg string) error {
	return shim.Steer(ctx, sock, mode, msg)
}
func (detachedShims) Cancel(ctx context.Context, sock string, grace int) error {
	return shim.Cancel(ctx, sock, grace)
}

// NewServer validates configuration and builds the engine.
func NewServer(opts ServerOptions) (*Server, error) {
	cfg := opts.Config
	if cfg == nil {
		return nil, errors.New("daemon: nil config")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("daemon: invalid config: %w", err)
	}
	if opts.Getenv == nil {
		opts.Getenv = os.Getenv
	}
	s := &Server{opts: opts, cfg: cfg, reg: opts.Registry, ready: make(chan struct{}), stop: make(chan struct{})}
	if s.reg == nil {
		s.reg = DefaultRegistry()
	}
	s.st = opts.Store
	if s.st == nil {
		st, err := store.Open(cfg.DBPath)
		if err != nil {
			return nil, err
		}
		s.st, s.ownStore = st, true
	}
	shims := opts.Shims
	if shims == nil {
		shims = detachedShims{exe: opts.ExePath, stateDir: cfg.StateDir, configPath: opts.ConfigPath}
	}
	n := opts.Notifier
	if n == nil {
		n = notify.New(notify.Config{Desktop: cfg.Notifications.Desktop, OnEventCmd: cfg.Notifications.OnEventCmd})
	}
	s.eng = core.NewEngine(core.EngineOptions{
		Config: cfg, Store: s.st, Shims: shims, Notifier: n,
		TickInterval: opts.TickInterval, StallCheckInterval: opts.StallCheckInterval,
		OutboxInterval: opts.OutboxInterval, Getenv: opts.Getenv,
	})
	return s, nil
}

func (s *Server) SocketPath() string     { return s.cfg.SocketPath }
func (s *Server) Engine() *core.Engine   { return s.eng }
func (s *Server) Ready() <-chan struct{} { return s.ready }

// Reconciled returns job ids reattached / marked interrupted at startup.
func (s *Server) Reconciled() (reattached, interrupted []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.reattached...), append([]string(nil), s.interrupted...)
}

// Close releases the store if the server opened it. Idempotent.
func (s *Server) Close() error {
	var err error
	s.closeOnce.Do(func() {
		if s.ownStore {
			err = s.st.Close()
		}
	})
	return err
}

// Serve runs until ctx is done or a shutdown RPC arrives.
func (s *Server) Serve(ctx context.Context) error {
	defer s.Close()
	sock := s.cfg.SocketPath
	if err := os.MkdirAll(filepath.Dir(sock), 0o700); err != nil {
		return err
	}
	if _, err := os.Lstat(sock); err == nil {
		pctx, cancel := context.WithTimeout(ctx, time.Second)
		_, perr := NewClient(sock).Ping(pctx)
		cancel()
		if perr == nil {
			return fmt.Errorf("daemon already running on %s", sock)
		}
		_ = os.Remove(sock)
	}
	re, in, err := s.eng.ReconcileStartup(ctx)
	if err != nil {
		return fmt.Errorf("daemon: reconcile: %w", err)
	}
	s.mu.Lock()
	s.reattached, s.interrupted = re, in
	s.mu.Unlock()
	log.Printf("wow-gate daemon: reconciled reattached=%d interrupted=%d", len(re), len(in))

	ln, err := net.Listen("unix", sock)
	if err != nil {
		return err
	}
	if err := os.Chmod(sock, 0o600); err != nil {
		ln.Close()
		_ = os.Remove(sock)
		return err
	}
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); s.eng.Run(serveCtx) }()

	var connMu sync.Mutex
	conns := map[net.Conn]struct{}{}
	go func() {
		select {
		case <-serveCtx.Done():
		case <-s.stop:
			cancel()
		}
		ln.Close()
	}()
	s.readyOnce.Do(func() { close(s.ready) })

	for {
		conn, err := ln.Accept()
		if err != nil {
			break
		}
		connMu.Lock()
		conns[conn] = struct{}{}
		connMu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				conn.Close()
				connMu.Lock()
				delete(conns, conn)
				connMu.Unlock()
			}()
			s.handleConn(serveCtx, conn)
		}()
	}
	cancel()
	connMu.Lock()
	for c := range conns {
		c.Close()
	}
	connMu.Unlock()
	wg.Wait()
	_ = os.Remove(sock)
	return nil
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 64*1024), 8<<20)
	enc := json.NewEncoder(conn)
	for sc.Scan() {
		var req Request
		var resp Response
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			resp = Response{Error: "bad request: " + err.Error()}
		} else {
			res, err := s.dispatch(ctx, req)
			if err != nil {
				resp = Response{Error: err.Error()}
			} else if b, merr := json.Marshal(res); merr != nil {
				resp = Response{Error: merr.Error()}
			} else {
				resp = Response{OK: true, Result: b}
			}
		}
		if err := enc.Encode(resp); err != nil {
			return
		}
		if req.Method == "shutdown" && resp.OK {
			s.stopOnce.Do(func() { close(s.stop) })
			return
		}
	}
}

func (s *Server) dispatch(ctx context.Context, req Request) (any, error) {
	var p JobParams
	if len(req.Params) > 0 && req.Method != "submit" && req.Method != "list" {
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, fmt.Errorf("bad params: %w", err)
		}
	}
	switch req.Method {
	case "ping":
		return &PingResult{OK: true, PID: os.Getpid(), SocketPath: s.cfg.SocketPath}, nil
	case "submit":
		var r core.SubmitRequest
		if err := json.Unmarshal(req.Params, &r); err != nil {
			return nil, fmt.Errorf("bad params: %w", err)
		}
		return s.eng.Submit(ctx, r)
	case "list":
		var f store.ListJobsFilter
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &f); err != nil {
				return nil, fmt.Errorf("bad params: %w", err)
			}
		}
		return s.eng.List(ctx, f)
	case "status":
		return s.eng.Status(ctx, p.JobID)
	case "logs":
		return s.eng.Logs(ctx, p.JobID, p.After, p.Limit)
	case "steer":
		return s.eng.Steer(ctx, p.JobID, p.Mode, p.Message)
	case "cancel":
		return s.eng.Cancel(ctx, p.JobID, p.Reason)
	case "approve":
		return s.eng.Approve(ctx, p.JobID, p.Decision, p.Note)
	case "result":
		return s.eng.Result(ctx, p.JobID)
	case "clean":
		return s.eng.Clean(ctx, p.JobID, p.Force)
	case "doctor":
		return RunDoctor(ctx, s.cfg, s.opts.ConfigPath, s.reg), nil
	case "shutdown":
		return map[string]bool{"ok": true}, nil
	}
	return nil, fmt.Errorf("unknown method %q", req.Method)
}
