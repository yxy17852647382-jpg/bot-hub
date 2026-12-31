package executor

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os/exec"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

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
	Access        string // "read" | "write" | "main"
	IsOwner       bool
	WorkDir       string
	WorkRoot      string
	NativeSession string
	Ephemeral     bool // 引擎支持时使用临时会话，不保存可恢复的绑定
	Stateless     bool // 单轮调用，不继承原生会话
	AutoReplenish bool // when Stateless on single-session CLIs (AGY/Claude), asynchronously warm next standby on claim
	Env           []string
	MaxTurns      int
}

type TurnInput struct {
	Prompt string
	Images []string
}

// TurnOutput carries the structured result of a single turn on an AgentSession.
// Usage 是最后一次推理时的上下文占用，不是累计账单。
type Usage struct{ Tokens, Window int }

func integer(v any) int {
	n, _ := v.(float64)
	if n <= 0 || n > 1<<30 {
		return 0
	}
	return int(n)
}

type TurnOutput struct {
	Usage           Usage
	Reply           string
	NativeSessionID string
	ErrText         string
	Interrupted     bool
	ProcessDead     bool
	ResumeRejected  bool // CLI 在进入任务前明确拒绝恢复历史。
	RequestSent     bool // true once the prompt was written to the CLI process (disables blind replay)
}

// AgentDriver 为当前引擎准备会话。
type AgentDriver interface {
	Engine() string
	StartSession(ctx context.Context, spec SessionSpec) (AgentSession, error)
}

// AgentSession 可以是单轮进程或可复用的交互进程。
type AgentSession interface {
	SendTurn(ctx context.Context, in TurnInput) (TurnOutput, error)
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

// 三个引擎共用同一工作目录、环境及宿主沙箱，所需沙箱不可用时拒绝启动。
func sandboxedCommand(ctx context.Context, cfg *config.Config, spec SessionSpec, args []string) (*exec.Cmd, error) {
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
				return nil, fmt.Errorf("需要 macOS 内核沙箱保护但未找到 sandbox-exec，已拒绝裸跑")
			}
			sbArgs := append([]string{"-p", profile, spec.Binary}, args...)
			cmd = exec.CommandContext(ctx, seBin, sbArgs...)
		}
	}
	if cmd == nil {
		cmd = exec.CommandContext(ctx, spec.Binary, args...)
	}
	cmd.Dir = spec.WorkDir
	// 沿用服务所在账号的 CLI 环境。会话仅通过显式原生 ID 绑定。
	cmd.Env = spec.Env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Bound cmd.Wait() even if a detached grandchild inherited stderr pipes.
	cmd.WaitDelay = 3 * time.Second

	return cmd, nil
}

func spawnSandboxedCmd(cfg *config.Config, spec SessionSpec, args []string) (*exec.Cmd, io.WriteCloser, *bufio.Reader, *cappedBuffer, error) {
	cmd, err := sandboxedCommand(context.Background(), cfg, spec, args)
	if err != nil {
		return nil, nil, nil, nil, err
	}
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
