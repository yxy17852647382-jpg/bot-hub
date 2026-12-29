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
		"--verbose",
	}
	if spec.Restricted {
		args = append(args, "--permission-mode", "dontAsk", "--strict-mcp-config", "--disable-slash-commands", "--tools", "")
	} else {
		switch spec.Access {
		case "write":
			args = append(args, "--permission-mode", headlessPerm)
		case "casual":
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
	if spec.NativeSession != "" {
		args = append(args, "--resume", spec.NativeSession)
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
	s := &claudeSession{
		cmd:    cmd,
		stdin:  stdin,
		stdout: stdout,
		stderr: stderr,
	}
	s.alive.Store(true)
	if spec.NativeSession != "" {
		s.sessionID.Store(spec.NativeSession)
	}
	return s, nil
}

type claudeSession struct {
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	stdout    *bufio.Reader
	stderr    *cappedBuffer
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

func (s *claudeSession) readUntilResult() TurnOutput {
	var lastAssistantText string
	var sources []string
	calls := map[string]string{}
	for {
		line, err := s.stdout.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if trimmed != "" && strings.HasPrefix(trimmed, "{") {
			var ev map[string]any
			if json.Unmarshal([]byte(trimmed), &ev) == nil {
				if sid, _ := ev["session_id"].(string); sid != "" {
					s.sessionID.Store(sid)
				}
				evType, _ := ev["type"].(string)
				if evType == "assistant" || evType == "user" {
					message, _ := ev["message"].(map[string]any)
					content, _ := message["content"].([]any)
					for _, entry := range content {
						part, _ := entry.(map[string]any)
						switch part["type"] {
						case "tool_use":
							input, _ := part["input"].(map[string]any)
							calls[stringField(part, "id")] = stringField(part, "name") + " " + stringField(input, "file_path") + " " + stringField(input, "command")
						case "tool_result":
							if call := calls[stringField(part, "tool_use_id")]; call != "" && part["is_error"] != true && extractClaudeContentText(part["content"]) != "" {
								sources = append(sources, call)
							}
						}
					}
				}
				switch evType {
				case "assistant":
					if msg, ok := ev["message"].(map[string]any); ok {
						if txt := extractClaudeContentText(msg["content"]); txt != "" {
							lastAssistantText = txt
						}
					}
				case "result":
					isErr, _ := ev["is_error"].(bool)
					resStr, _ := ev["result"].(string)
					resStr = strings.TrimSpace(resStr)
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
						Sources:         sources,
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

	ch := make(chan TurnOutput, 1)
	go func() {
		ch <- s.readUntilResult()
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
