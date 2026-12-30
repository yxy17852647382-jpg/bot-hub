package executor

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

type claudeDriver struct {
	cfg *config.Config
}

func newClaudeDriver(cfg *config.Config) *claudeDriver {
	return &claudeDriver{cfg: cfg}
}

func (d *claudeDriver) Engine() string { return config.EngineClaude }

func buildClaudeStreamArgs(spec SessionSpec) []string {
	// Aligned with cc-connect (agent/claudecode/session.go):
	// long-lived process with bidirectional stream-json over stdio.
	headlessPerm := "bypassPermissions"
	if os.Geteuid() == 0 {
		headlessPerm = "acceptEdits"
	}
	args := []string{
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose", "--include-partial-messages",
	}
	if spec.Restricted {
		args = append(args, "--permission-mode", "dontAsk", "--strict-mcp-config", "--disable-slash-commands", "--tools", "")
	} else {
		switch spec.Access {
		case "write":
			args = append(args, "--permission-mode", headlessPerm)
		case "consult":
			if spec.IsOwner {
				args = append(args, "--permission-mode", "dontAsk", "--disallowedTools", "Bash,Edit,Write,NotebookEdit,WebFetch,WebSearch")
			} else {
				args = append(args, "--permission-mode", "dontAsk", "--strict-mcp-config", "--disable-slash-commands", "--tools", "WebSearch", "--allowedTools", "WebSearch")
			}
		default: // "read"
			args = append(args, "--permission-mode", headlessPerm, "--disallowedTools", "Edit,Write,NotebookEdit")
		}
	}
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	if spec.Effort != "" {
		args = append(args, "--effort", spec.Effort)
	}
	resumeID := strings.TrimSpace(spec.NativeSession)
	if resumeID != "" && resumeID != "--continue" && !strings.EqualFold(resumeID, "continue") {
		args = append(args, "--resume", resumeID)
	} else if spec.Ephemeral {
		args = append(args, "--no-session-persistence")
	}
	return args
}

func (d *claudeDriver) StartSession(ctx context.Context, spec SessionSpec) (AgentSession, error) {
	cmd, stdin, stdout, stderr, err := spawnSandboxedCmd(d.cfg, spec, buildClaudeStreamArgs(spec))
	if err != nil {
		return nil, err
	}
	resumeID := strings.TrimSpace(spec.NativeSession)
	if resumeID == "--continue" || strings.EqualFold(resumeID, "continue") {
		resumeID = ""
	}
	s := &claudeSession{
		cmd:      cmd,
		stdin:    stdin,
		stdout:   stdout,
		stderr:   stderr,
		expected: resumeID,
	}
	s.alive.Store(true)
	if resumeID != "" {
		s.sessionID.Store(resumeID)
	}
	return s, nil
}

type claudeSession struct {
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	stdout    *bufio.Reader
	stderr    *cappedBuffer
	expected  string
	sessionID atomic.Value // stores string
	alive     atomic.Bool
	closeOnce sync.Once
}

func (s *claudeSession) CurrentSessionID() string {
	if v, ok := s.sessionID.Load().(string); ok {
		return v
	}
	return ""
}

func (s *claudeSession) Alive() bool {
	return s.alive.Load()
}

// readUntilResult 解析 Claude Code stream-json 事件流，校验恢复会话 ID 一致性并按真实工具块触发进度阶段码。
// Adapted from upstream cc-connect (MIT, agent/claudecode/claudecode.go).
func (s *claudeSession) readUntilResult(emit, onText func(string)) TurnOutput {
	var lastAssistantText string
	var observedSID string
	for {
		line, err := s.stdout.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if trimmed != "" && strings.HasPrefix(trimmed, "{") {
			var ev map[string]any
			if json.Unmarshal([]byte(trimmed), &ev) == nil {
				if sid, _ := ev["session_id"].(string); strings.TrimSpace(sid) != "" {
					observedSID = strings.TrimSpace(sid)
					if s.expected != "" && observedSID != s.expected {
						s.alive.Store(false)
						return TurnOutput{
							NativeSessionID: observedSID,
							ErrText:         fmt.Sprintf("claude resumed a different session: requested %q, got %q", s.expected, observedSID),
							ProcessDead:     true,
							RequestSent:     true,
						}
					}
					s.sessionID.Store(observedSID)
				}
				evType, _ := ev["type"].(string)
				switch evType {
				case "stream_event":
					event, _ := ev["event"].(map[string]any)
					if onText != nil {
						if event["type"] == "content_block_start" {
							onText("")
						}
						if delta, _ := event["delta"].(map[string]any); event["type"] == "content_block_delta" && delta["type"] == "text_delta" {
							if v, _ := delta["text"].(string); v != "" {
								onText(v)
							}
						}
					}
				case "assistant":
					if msg, ok := ev["message"].(map[string]any); ok {
						if hasClaudeBlockType(msg["content"], "tool_use", "server_tool_use") {
							emit("tool_start")
						}
						if txt := extractClaudeContentText(msg["content"]); txt != "" {
							lastAssistantText = txt
						}
					}
				case "user":
					if msg, ok := ev["message"].(map[string]any); ok {
						if hasClaudeBlockType(msg["content"], "tool_result") {
							emit("tool_done")
						}
					}
				case "result":
					isErr, _ := ev["is_error"].(bool)
					resStr, _ := ev["result"].(string)
					resStr = strings.TrimSpace(resStr)
					if !isErr && s.expected != "" && observedSID == "" {
						s.alive.Store(false)
						return TurnOutput{
							NativeSessionID: s.CurrentSessionID(),
							ErrText:         "claude resume returned empty session_id",
							ProcessDead:     true,
							RequestSent:     true,
						}
					}
					if isErr {
						errMsg := resStr
						if errMsg == "" {
							errMsg = "claude returned is_error=true"
						}
						return TurnOutput{
							Reply:           lastAssistantText,
							NativeSessionID: s.CurrentSessionID(),
							ErrText:         errMsg,
							RequestSent:     true,
						}
					}
					if resStr == "" {
						resStr = lastAssistantText
					}
					return TurnOutput{
						Reply:           resStr,
						NativeSessionID: s.CurrentSessionID(),
						RequestSent:     true,
					}
				}
			}
		}
		if err != nil {
			s.alive.Store(false)
			errMsg := strings.TrimSpace(s.stderr.String())
			if errMsg == "" && err != io.EOF {
				errMsg = err.Error()
			}
			return TurnOutput{
				Reply:           lastAssistantText,
				NativeSessionID: s.CurrentSessionID(),
				ErrText:         errMsg,
				ProcessDead:     true,
				RequestSent:     true,
			}
		}
	}
}

func extractClaudeContentText(raw any) string {
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []any:
		var parts []string
		for _, item := range v {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if tp, _ := m["type"].(string); tp == "text" {
				if txt, _ := m["text"].(string); strings.TrimSpace(txt) != "" {
					parts = append(parts, strings.TrimSpace(txt))
				}
			}
		}
		return strings.TrimSpace(strings.Join(parts, "\n"))
	default:
		return ""
	}
}

func hasClaudeBlockType(raw any, targets ...string) bool {
	items, ok := raw.([]any)
	if !ok {
		return false
	}
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		tp, _ := m["type"].(string)
		for _, want := range targets {
			if tp == want {
				return true
			}
		}
	}
	return false
}

func (s *claudeSession) SendTurn(ctx context.Context, in TurnInput) (TurnOutput, error) {
	if !s.alive.Load() {
		return TurnOutput{ProcessDead: true, ErrText: "claude 进程未运行"}, io.ErrClosedPipe
	}
	if err := ctx.Err(); err != nil {
		return TurnOutput{
			NativeSessionID: s.CurrentSessionID(),
			Interrupted:     true,
		}, err
	}
	payload, _ := json.Marshal(map[string]any{
		"type": "user",
		"message": map[string]any{
			"role":    "user",
			"content": in.Prompt,
		},
	})
	payload = append(payload, '\n')
	if _, err := s.stdin.Write(payload); err != nil {
		s.alive.Store(false)
		return TurnOutput{
			NativeSessionID: s.CurrentSessionID(),
			ErrText:         fmt.Sprintf("claude 发送消息失败: %v", err),
			ProcessDead:     true,
			RequestSent:     false,
		}, err
	}

	var progClosed atomic.Bool
	emit := func(stage string) {
		if progClosed.Load() {
			return
		}
		emitTurnProgress(in.OnProgress, stage)
	}
	defer progClosed.Store(true)

	ch := make(chan TurnOutput, 1)
	go func() {
		ch <- s.readUntilResult(emit, in.OnText)
	}()

	select {
	case out := <-ch:
		return out, nil
	case <-ctx.Done():
		return TurnOutput{
			NativeSessionID: s.CurrentSessionID(),
			Interrupted:     true,
			RequestSent:     true,
		}, ctx.Err()
	}
}

func (s *claudeSession) CancelTurn(ctx context.Context) error {
	return ErrCancelUnsupported
}

func (s *claudeSession) SupportsStatelessReuse() bool {
	return false
}

func (s *claudeSession) ResetStateless(ctx context.Context) bool {
	return false
}

func (s *claudeSession) Close() error {
	s.closeOnce.Do(func() {
		s.alive.Store(false)
		terminateProcessGroup(s.cmd, s.stdin, 2*time.Second)
	})
	return nil
}
