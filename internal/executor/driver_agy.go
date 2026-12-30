package executor

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

const (
	agyAuthOKCacheTTL   = 60 * time.Second
	agyAuthFailCacheTTL = 10 * time.Second
)

var agyAuthCache struct {
	mu      sync.Mutex
	bin     string
	checked time.Time
	ok      bool
}

// CheckAgyAuth verifies that the local Antigravity CLI (`agy`) has valid saved credentials
// via `agy login --status` without ever triggering an interactive browser OAuth popup.
func CheckAgyAuth(bin string, env []string) bool {
	return checkAgyAuthCtx(context.Background(), bin, env)
}

func checkAgyAuthCtx(parent context.Context, bin string, env []string) bool {
	bin = strings.TrimSpace(bin)
	if bin == "" {
		return false
	}
	now := time.Now()
	agyAuthCache.mu.Lock()
	if agyAuthCache.bin == bin && !agyAuthCache.checked.IsZero() {
		ttl := agyAuthFailCacheTTL
		if agyAuthCache.ok {
			ttl = agyAuthOKCacheTTL
		}
		if now.Sub(agyAuthCache.checked) < ttl {
			ok := agyAuthCache.ok
			agyAuthCache.mu.Unlock()
			return ok
		}
	}
	agyAuthCache.mu.Unlock()

	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "login", "--status")
	if len(env) > 0 {
		cmd.Env = env
	}
	cmd.Stdin = nil
	ok := cmd.Run() == nil
	if parent.Err() != nil {
		return false
	}

	agyAuthCache.mu.Lock()
	agyAuthCache.bin = bin
	agyAuthCache.checked = time.Now()
	agyAuthCache.ok = ok
	agyAuthCache.mu.Unlock()
	return ok
}

// InvalidateAgyAuthCache forces the next CheckAgyAuth call to re-probe `agy login --status`.
func InvalidateAgyAuthCache() {
	agyAuthCache.mu.Lock()
	agyAuthCache.checked = time.Time{}
	agyAuthCache.ok = false
	agyAuthCache.mu.Unlock()

	engineAuthMu.Lock()
	delete(engineAuthCache, config.EngineAntigravity)
	engineAuthMu.Unlock()
}

func looksLikeAgyAuthError(msg string) bool {
	low := strings.ToLower(msg)
	return strings.Contains(low, "not logged in") ||
		strings.Contains(low, "unauthenticated") ||
		strings.Contains(low, "sign in") ||
		strings.Contains(low, "oauth")
}

type agyDriver struct {
	cfg *config.Config
}

func newAgyDriver(cfg *config.Config) *agyDriver {
	return &agyDriver{cfg: cfg}
}

func (d *agyDriver) Engine() string { return config.EngineAntigravity }

func buildAgyStreamArgs(spec SessionSpec) []string {
	args := []string{
		"--dangerously-skip-permissions",
		"--input-format=stream-json",
		"--output-format=stream-json",
	}
	switch {
	case spec.Restricted:
		args = append(args, "--disable-slash-commands", "--settings", `{"permissions":{"deny":["write_file(*)","command(*)","mcp(*)","edit_file(*)","replace_file_content(*)","multi_replace_file_content(*)","view_file(*)","read_file(*)","list_dir(*)","grep_search(*)","find_by_name(*)","read_url_content(*)","browser_subagent(*)","search_web(*)"]}}`)
	case spec.Access == "write":
		// Full tool execution in workspace root
	case spec.Access == "consult":
		args = append(args, "--disable-slash-commands")
		if spec.IsOwner {
			args = append(args, "--settings", `{"permissions":{"deny":["write_file(*)","command(*)","mcp(*)"]}}`)
		} else {
			args = append(args, "--settings", `{"permissions":{"deny":["write_file(*)","command(*)","mcp(*)","edit_file(*)","replace_file_content(*)","multi_replace_file_content(*)","view_file(*)","read_file(*)","list_dir(*)","grep_search(*)","find_by_name(*)","read_url_content(*)","browser_subagent(*)"]}}`)
		}
	default: // "read"
		args = append(args,
			"--settings", `{"permissions":{"deny":["write_file(*)","edit_file(*)","replace_file_content(*)","multi_replace_file_content(*)"]}}`,
		)
	}
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	if spec.Effort != "" {
		args = append(args, "--effort", spec.Effort)
	}
	resumeID := strings.TrimSpace(spec.NativeSession)
	if resumeID != "" && resumeID != "--continue" && !strings.EqualFold(resumeID, "continue") {
		args = append(args, "--conversation", resumeID)
	}
	return args
}

func (d *agyDriver) StartSession(ctx context.Context, spec SessionSpec) (AgentSession, error) {
	if !checkAgyAuthCtx(ctx, spec.Binary, spec.Env) {
		return nil, fmt.Errorf("Antigravity CLI (agy) 尚未登录，请先在终端运行 `agy login` 完成授权")
	}
	cmd, stdin, stdout, stderr, err := spawnSandboxedCmd(d.cfg, spec, buildAgyStreamArgs(spec))
	if err != nil {
		return nil, err
	}
	resumeID := strings.TrimSpace(spec.NativeSession)
	if resumeID == "--continue" || strings.EqualFold(resumeID, "continue") {
		resumeID = ""
	}
	s := &agySession{
		cmd:      cmd,
		stdin:    stdin,
		stdout:   stdout,
		stderr:   stderr,
		expected: resumeID,
	}
	s.alive.Store(true)
	if resumeID != "" {
		s.conversationID.Store(resumeID)
	}
	return s, nil
}

type agySession struct {
	cmd            *exec.Cmd
	stdin          io.WriteCloser
	stdout         *bufio.Reader
	stderr         *cappedBuffer
	expected       string
	conversationID atomic.Value // stores string
	alive          atomic.Bool
	closeOnce      sync.Once
}

func (s *agySession) CurrentSessionID() string {
	if v, ok := s.conversationID.Load().(string); ok {
		return v
	}
	return ""
}

func (s *agySession) Alive() bool {
	return s.alive.Load()
}

// readUntilResult 解析 Antigravity stream-json 事件流，按现有 --conversation 恢复防错校验 ID 并触发真实工具阶段码。
func (s *agySession) readUntilResult(emit, onText func(string)) TurnOutput {
	var step any
	var observedCID string
	checkCID := func(cid string) (TurnOutput, bool) {
		cid = strings.TrimSpace(cid)
		if cid == "" {
			return TurnOutput{}, true
		}
		observedCID = cid
		if s.expected != "" && cid != s.expected {
			s.alive.Store(false)
			return TurnOutput{
				NativeSessionID: cid,
				ErrText:         fmt.Sprintf("antigravity resumed a different conversation: requested %q, got %q", s.expected, cid),
				ProcessDead:     true,
				RequestSent:     true,
			}, false
		}
		s.conversationID.Store(cid)
		return TurnOutput{}, true
	}

	for {
		line, err := s.stdout.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if trimmed != "" && strings.HasPrefix(trimmed, "{") {
			var ev map[string]any
			if json.Unmarshal([]byte(trimmed), &ev) == nil {
				evType, _ := ev["event"].(string)
				if evType == "" {
					evType, _ = ev["type"].(string)
				}
				if cid, _ := ev["conversation_id"].(string); cid != "" {
					if badOut, ok := checkCID(cid); !ok {
						return badOut
					}
				}
				if stage := classifyAgyToolStage(evType, ev); stage != "" {
					emit(stage)
				}
				switch evType {
				case "step_update":
					u, _ := ev["step_update"].(map[string]any)
					if cid, _ := u["conversation_id"].(string); cid != "" && s.expected != "" && cid != s.expected {
						continue
					}
					if onText != nil && u["step_type"] == "agent_response" {
						if index, ok := u["step_index"].(float64); ok && index != step {
							onText("")
							step = index
						}
						if delta, _ := u["text_delta"].(string); delta != "" {
							onText(delta)
						}
					}
				case "init":
					// Session initialized; continue reading for turn result.
				case "result":
					resObj, _ := ev["result"].(map[string]any)
					if resObj == nil {
						resObj = ev
					}
					if cid, _ := resObj["conversation_id"].(string); cid != "" {
						if badOut, ok := checkCID(cid); !ok {
							return badOut
						}
					}
					status, _ := resObj["status"].(string)
					resp, _ := resObj["response"].(string)
					errMsg, _ := resObj["error"].(string)
					if errMsg == "" && strings.EqualFold(status, "ERROR") {
						errMsg = strings.TrimSpace(resp)
						if errMsg == "" {
							errMsg = "antigravity returned status=ERROR"
						}
					}
					if strings.TrimSpace(errMsg) == "" && s.expected != "" && observedCID == "" {
						s.alive.Store(false)
						return TurnOutput{
							NativeSessionID: s.CurrentSessionID(),
							ErrText:         "antigravity resume returned empty conversation_id",
							ProcessDead:     true,
							RequestSent:     true,
						}
					}
					if looksLikeAgyAuthError(errMsg) {
						InvalidateAgyAuthCache()
					}
					return TurnOutput{
						Reply:           strings.TrimSpace(resp),
						NativeSessionID: s.CurrentSessionID(),
						ErrText:         strings.TrimSpace(errMsg),
						RequestSent:     true,
					}
				case "error":
					errMsg, _ := ev["error"].(string)
					if errMsg == "" {
						if eo, ok := ev["error"].(map[string]any); ok {
							errMsg, _ = eo["message"].(string)
						}
					}
					if errMsg == "" {
						errMsg = strings.TrimSpace(trimmed)
					}
					if looksLikeAgyAuthError(errMsg) {
						InvalidateAgyAuthCache()
					}
					s.alive.Store(false)
					return TurnOutput{
						NativeSessionID: s.CurrentSessionID(),
						ErrText:         strings.TrimSpace(errMsg),
						ProcessDead:     true,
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
			if looksLikeAgyAuthError(errMsg) {
				InvalidateAgyAuthCache()
			}
			return TurnOutput{
				NativeSessionID: s.CurrentSessionID(),
				ErrText:         errMsg,
				ProcessDead:     true,
				RequestSent:     true,
			}
		}
	}
}

func classifyAgyToolStage(evType string, ev map[string]any) string {
	switch strings.ToLower(strings.TrimSpace(evType)) {
	case "step_update":
		u, _ := ev["step_update"].(map[string]any)
		if u["step_type"] == "tool" {
			switch u["state"] {
			case "ACTIVE", "RUNNING":
				return "tool_start"
			case "DONE", "ERROR", "CANCELLED":
				return "tool_done"
			}
		}
	case "tool_call", "tool_use", "tool_start", "tool_started":
		return "tool_start"
	case "tool_result", "tool_response", "tool_output", "tool_end", "tool_completed", "tool_done":
		return "tool_done"
	case "assistant", "message":
		if msg, ok := ev["message"].(map[string]any); ok {
			if hasClaudeBlockType(msg["content"], "tool_use", "tool_call") {
				return "tool_start"
			}
			if hasClaudeBlockType(msg["content"], "tool_result", "tool_response") {
				return "tool_done"
			}
		}
	case "user":
		if msg, ok := ev["message"].(map[string]any); ok {
			if hasClaudeBlockType(msg["content"], "tool_result", "tool_response") {
				return "tool_done"
			}
		}
	}
	return ""
}

func (s *agySession) SendTurn(ctx context.Context, in TurnInput) (TurnOutput, error) {
	if !s.alive.Load() {
		return TurnOutput{ProcessDead: true, ErrText: "antigravity 进程未运行"}, io.ErrClosedPipe
	}
	if err := ctx.Err(); err != nil {
		return TurnOutput{
			NativeSessionID: s.CurrentSessionID(),
			Interrupted:     true,
		}, err
	}
	payload, _ := json.Marshal(map[string]any{
		"event": "user",
		"message": map[string]any{
			"content": in.Prompt,
		},
	})
	payload = append(payload, '\n')
	if _, err := s.stdin.Write(payload); err != nil {
		s.alive.Store(false)
		return TurnOutput{
			NativeSessionID: s.CurrentSessionID(),
			ErrText:         fmt.Sprintf("antigravity 发送消息失败: %v", err),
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

func (s *agySession) CancelTurn(ctx context.Context) error {
	return ErrCancelUnsupported
}

func (s *agySession) SupportsStatelessReuse() bool {
	return false
}

func (s *agySession) ResetStateless(ctx context.Context) bool {
	return false
}

func (s *agySession) Close() error {
	s.closeOnce.Do(func() {
		s.alive.Store(false)
		terminateProcessGroup(s.cmd, s.stdin, 2*time.Second)
	})
	return nil
}
