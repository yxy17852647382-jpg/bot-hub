package executor

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

// ErrCancelUnsupported indicates a driver does not support in-process soft turn interruption
// and the manager should fall back to closing the session process.
var ErrCancelUnsupported = errors.New("cancel turn unsupported")

// SessionSpec describes the immutable security, model, and workspace boundary of a persistent agent session.
type SessionSpec struct {
	RoleKey       string
	Restricted    bool
	BotID         string
	ScopeKey      string
	Engine        string
	Binary        string
	Model         string
	Effort        string
	Fast          bool
	Access        string // "read" | "write" | "consult"
	IsOwner       bool
	WorkDir       string
	WorkRoot      string
	NativeSession string
	Ephemeral     bool // true for in-memory sessions that should not pollute local CLI/desktop history
	Stateless     bool // true for single-turn zero-history invocations (router, personal draft, one-off cron)
	AutoReplenish bool // when Stateless on single-session CLIs (AGY/Claude), asynchronously warm next standby on claim
	Env           []string
	MaxTurns      int
	IdleTTL       time.Duration
}

// TurnInput carries the per-turn payload sent into an active persistent AgentSession.
// 明确未接收才可排队。未确认的追加不得自动重发。
type SteerStatus int

const (
	SteerRejected SteerStatus = iota
	SteerAccepted
	SteerUnknown
)

type Steer func(context.Context, string, []string) SteerStatus

type TurnInput struct {
	OnText     func(string) // 单条助手文本的增量，空串表示新消息
	OnSteer    func(Steer)
	Prompt     string
	Images     []string
	Model      string
	Effort     string
	Fast       bool
	OnProgress func(string) // 仅接收 "tool_start" / "tool_done" 等安全阶段码，禁止输出任何原文或命令内容
}

// emitTurnProgress 安全触发单轮进度阶段码，异常不影响主流程。
func emitTurnProgress(fn func(string), stage string) {
	if fn == nil || stage == "" {
		return
	}
	defer func() { _ = recover() }()
	fn(stage)
}

// TurnOutput carries the structured result of a single turn on an AgentSession.
type TurnOutput struct {
	Reply           string
	NativeSessionID string
	ErrText         string
	Interrupted     bool
	ProcessDead     bool
	RequestSent     bool // true once the prompt was written to the CLI process (disables blind replay)
}

// AgentDriver launches a persistent bidirectional session process for a specific CLI engine.
type AgentDriver interface {
	Engine() string
	StartSession(ctx context.Context, spec SessionSpec) (AgentSession, error)
}

// AgentSession represents a long-lived interactive CLI agent process managed by SessionManager.
type AgentSession interface {
	SendTurn(ctx context.Context, in TurnInput) (TurnOutput, error)
	CancelTurn(ctx context.Context) error
	// SupportsStatelessReuse reports whether this live process can serve another zero-history
	// stateless turn after ResetStateless (true for Codex app-server, false for AGY/Claude stream-json).
	SupportsStatelessReuse() bool
	// ResetStateless unsubscribes/clears any per-thread state so the live process can serve another
	// zero-history stateless turn. Must NOT be called while holding SessionManager.mu.
	ResetStateless(ctx context.Context) bool
	CurrentSessionID() string
	Alive() bool
	Close() error
}

type cappedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.max <= 0 {
		c.max = 16 * 1024
	}
	if c.buf.Len()+len(p) > c.max {
		keep := c.max / 2
		if c.buf.Len() > keep {
			data := c.buf.Bytes()
			c.buf.Reset()
			c.buf.Write(data[len(data)-keep:])
		}
	}
	return c.buf.Write(p)
}

func (c *cappedBuffer) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

func (c *cappedBuffer) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.buf.Reset()
}

// spawnSandboxedCmd starts a long-lived CLI child process in its own process group,
// uniformly wrapped with macOS Seatbelt sandbox restrictions when required by SessionSpec.
// Fails closed if a sandbox profile is required on macOS but sandbox-exec is unavailable.
func spawnSandboxedCmd(cfg *config.Config, spec SessionSpec, args []string) (*exec.Cmd, io.WriteCloser, *bufio.Reader, *cappedBuffer, error) {
	req := RunRequest{
		Restricted: spec.Restricted,
		BotID:      spec.BotID,
		Engine:     spec.Engine,
		Access:     spec.Access,
		IsOwner:    spec.IsOwner,
		WorkDir:    spec.WorkDir,
		WorkRoot:   spec.WorkRoot,
	}
	var cmd *exec.Cmd
	if runtime.GOOS == "darwin" {
		if profile := BuildRunSandboxProfile(cfg, req, spec.WorkDir); profile != "" {
			seBin, err := exec.LookPath("sandbox-exec")
			if err != nil || seBin == "" {
				return nil, nil, nil, nil, fmt.Errorf("需要 macOS 内核沙箱保护但未找到 sandbox-exec，已拒绝裸跑")
			}
			sbArgs := append([]string{"-p", profile, spec.Binary}, args...)
			cmd = exec.Command(seBin, sbArgs...)
		}
	}
	if cmd == nil {
		cmd = exec.Command(spec.Binary, args...)
	}
	cmd.Dir = spec.WorkDir
	cmd.Env = spec.Env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Bound cmd.Wait() even if a detached grandchild inherited stderr pipes.
	cmd.WaitDelay = 3 * time.Second

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, nil, nil, err
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, nil, nil, nil, err
	}
	stderrBuf := &cappedBuffer{max: 16 * 1024}
	cmd.Stderr = stderrBuf

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		return nil, nil, nil, nil, err
	}
	return cmd, stdin, bufio.NewReaderSize(stdoutPipe, 64*1024), stderrBuf, nil
}

// terminateProcessGroup gracefully closes stdin, then sends SIGTERM to the child's process group,
// escalating to SIGKILL after grace, with a strict upper bound so teardown can never hang indefinitely.
func terminateProcessGroup(cmd *exec.Cmd, stdin io.WriteCloser, grace time.Duration) {
	if stdin != nil {
		_ = stdin.Close()
	}
	if cmd == nil || cmd.Process == nil {
		return
	}
	if grace <= 0 {
		grace = 2 * time.Second
	}
	pid := cmd.Process.Pid
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()

	eofGrace := 400 * time.Millisecond
	if grace < eofGrace {
		eofGrace = grace
	}
	select {
	case <-done:
		return
	case <-time.After(eofGrace):
	}

	_ = syscall.Kill(-pid, syscall.SIGTERM)
	select {
	case <-done:
		return
	case <-time.After(grace):
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	}
}
