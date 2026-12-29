// Package localprogram starts each program that ingestion trusts with its
// caller's own environment: git, sh, and the person's other CLIs. Such a
// program reads its login and its settings from that environment. The person
// may hand one an item's text, as psyche and claude take it, and it guards
// itself against that text. A program that ingestion itself runs over outsider
// bytes starts through isolatedprocess instead.
package localprogram

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
)

// Command is a run of program with args under the caller's environment, which
// ends when ctx does. The caller sets its streams and starts it, or hands it
// to a terminal program that does.
func Command(ctx context.Context, program string, args ...string) *exec.Cmd {
	return exec.CommandContext(ctx, program, args...)
}

// WithoutTerminal is Command in a session of its own, with no controlling
// terminal, for a run that a TUI starts in the background while it holds the
// terminal. A program that would prompt, as ssh, gpg's pinentry and sudo do
// through the terminal device, fails at once rather than read the keys the
// TUI owns. When ctx ends, the whole process group is killed, so a helper the
// program started dies with it.
func WithoutTerminal(ctx context.Context, program string, args ...string) *exec.Cmd {
	cmd := Command(ctx, program, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	return cmd
}

// Detached is a run of program with args under the caller's environment, in
// a session of its own, so it outlives ctx, the caller and the terminal that
// started it: a window's close hangs up no process outside its session. Its
// streams read and write nothing until the caller sets them.
func Detached(ctx context.Context, program string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(context.WithoutCancel(ctx), program, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	return cmd
}

// GitIn answers a builder of git commands that find their repository from dir.
// Each runs without the variables `git rev-parse --local-env-vars` names, such
// as the GIT_DIR a hook exports, so a run inside a hook reads dir's own
// repository.
func GitIn(ctx context.Context, dir string) (func(args ...string) *exec.Cmd, error) {
	local, err := Command(ctx, "git", "rev-parse", "--local-env-vars").Output()
	if err != nil {
		return nil, fmt.Errorf("ask git which variables locate a repository: %w", err)
	}
	drop := map[string]bool{}
	for _, name := range strings.Fields(string(local)) {
		drop[name] = true
	}
	var env []string
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); !drop[name] {
			env = append(env, kv)
		}
	}
	return func(args ...string) *exec.Cmd {
		cmd := Command(ctx, "git", append([]string{"-C", dir}, args...)...)
		cmd.Env = env
		return cmd
	}, nil
}
