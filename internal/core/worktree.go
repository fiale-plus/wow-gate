package core

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

type WorktreeManager struct{}

func NewWorktreeManager() *WorktreeManager { return &WorktreeManager{} }
func git(ctx context.Context, dir string, args ...string) (string, error) {
	a := append([]string{"-C", dir}, args...)
	b, err := exec.CommandContext(ctx, "git", a...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(b)))
	}
	return strings.TrimSpace(string(b)), nil
}
func (w *WorktreeManager) Create(ctx context.Context, repoDir, stateDir, jobID, branchPrefix string) (string, string, error) {
	root, err := git(ctx, repoDir, "rev-parse", "--show-toplevel")
	if err != nil {
		return "", "", err
	}
	if branchPrefix == "" {
		branchPrefix = "wow-gate"
	}
	branch := branchPrefix + "/" + jobID
	path := filepath.Join(stateDir, "worktrees", jobID)
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return "", "", err
	}
	if _, err = git(ctx, root, "worktree", "add", "-b", branch, path, "HEAD"); err != nil {
		return "", "", err
	}
	return path, branch, nil
}
func (w *WorktreeManager) Clean(ctx context.Context, repoDir, path, branch string, force bool) error {
	if path == "" {
		return fmt.Errorf("job has no worktree")
	}
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	root, err := git(ctx, repoDir, "rev-parse", "--show-toplevel")
	if err != nil {
		return err
	}
	if !force {
		status, e := git(ctx, path, "status", "--porcelain")
		if e != nil {
			return e
		}
		if status != "" {
			return fmt.Errorf("dirty worktree; use --force")
		}
		if branch != "" {
			if _, e = git(ctx, root, "merge-base", "--is-ancestor", branch, "HEAD"); e != nil {
				return fmt.Errorf("unmerged branch; use --force: %w", e)
			}
		}
	}
	args := []string{"worktree", "remove"}
	if force {
		args = append(args, "--force")
	}
	args = append(args, path)
	if _, err = git(ctx, root, args...); err != nil {
		return err
	}
	if branch != "" {
		flag := "-d"
		if force {
			flag = "-D"
		}
		if _, err = git(ctx, root, "branch", flag, branch); err != nil {
			if _, exists := git(ctx, root, "show-ref", "--verify", "--quiet", "refs/heads/"+branch); exists == nil {
				return err
			}
		}
	}
	return nil
}
