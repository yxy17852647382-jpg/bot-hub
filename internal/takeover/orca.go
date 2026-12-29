package takeover

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

// OrcaClient is an optional, on-demand desktop takeover adapter.
// bot-hub never requires Orca to run in daily use; it only invokes `orca` when
// the user explicitly clicks "Take over in Orca" or "Hand back to Bot".
type OrcaClient struct {
	cfg *config.Config
}

func NewOrcaClient(cfg *config.Config) *OrcaClient {
	return &OrcaClient{cfg: cfg}
}

func (c *OrcaClient) binPath() string {
	bins := c.cfg.BinariesSnapshot()
	if bins.Orca != "" {
		return bins.Orca
	}
	return config.DetectBinary("orca", "/Applications/Orca.app/Contents/Resources/bin/orca")
}

func (c *OrcaClient) Available() bool {
	return c.binPath() != ""
}

func (c *OrcaClient) EnsureOpen(ctx context.Context) error {
	bin := c.binPath()
	if bin == "" {
		return fmt.Errorf("未检测到 Orca CLI（如需桌面接管，请先安装 Orca）")
	}
	runCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	out, err := exec.CommandContext(runCtx, bin, "open").CombinedOutput()
	if err != nil {
		return fmt.Errorf("启动 Orca 失败: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

type LaunchParams struct {
	WorktreeDir string
	Engine      string
	Model       string
	Effort      string
	Title       string
	Prompt      string
	Focus       bool
}

func (c *OrcaClient) LaunchChat(ctx context.Context, p LaunchParams) (string, error) {
	bin := c.binPath()
	if bin == "" {
		return "", fmt.Errorf("未检测到 Orca CLI")
	}
	args := []string{
		"agent", "launch",
		"--agent", p.Engine,
		"--worktree", "path:" + p.WorktreeDir,
		"--surface", "chat",
		"--json",
	}
	if p.Model != "" {
		args = append(args, "--model", p.Model)
		if p.Effort != "" && p.Engine != config.EngineAntigravity {
			args = append(args, "--effort", p.Effort)
		}
	}
	if p.Prompt != "" {
		args = append(args, "--prompt", p.Prompt)
	}
	if p.Focus {
		args = append(args, "--focus")
	}
	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(runCtx, bin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errOut := strings.TrimSpace(stderr.String())
		if errOut == "" {
			errOut = strings.TrimSpace(stdout.String())
		}
		return "", fmt.Errorf("orca agent launch 失败: %v (%s)", err, errOut)
	}
	rawOut := strings.TrimSpace(stdout.String())
	var parsed map[string]any
	if err := json.Unmarshal([]byte(rawOut), &parsed); err == nil {
		if res, ok := parsed["result"].(map[string]any); ok {
			for _, k := range []string{"orcaSessionId", "sessionId", "id"} {
				if s, ok := res[k].(string); ok && s != "" {
					return s, nil
				}
			}
		}
		for _, k := range []string{"orcaSessionId", "sessionId", "id"} {
			if s, ok := parsed[k].(string); ok && s != "" {
				return s, nil
			}
		}
	}
	return "", fmt.Errorf("orca agent launch 未返回有效会话 ID (%s)", rawOut)
}

func (c *OrcaClient) FocusSession(ctx context.Context, orcaSessionID string) error {
	bin := c.binPath()
	if bin == "" || orcaSessionID == "" {
		return fmt.Errorf("无法聚焦 Orca 会话")
	}
	if err := c.EnsureOpen(ctx); err != nil {
		return err
	}
	runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(runCtx, bin, "agent", "show", orcaSessionID, "--focus").CombinedOutput()
	if err != nil {
		return fmt.Errorf("orca agent show 失败: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (c *OrcaClient) ReadSessionSummary(ctx context.Context, orcaSessionID string, limit int) string {
	bin := c.binPath()
	if bin == "" || orcaSessionID == "" {
		return ""
	}
	if limit <= 0 {
		limit = 12
	}
	runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(runCtx, bin, "agent", "read", orcaSessionID, "--limit", fmt.Sprintf("%d", limit), "--json").Output()
	if err != nil || len(out) == 0 {
		return ""
	}
	var parsed map[string]any
	if json.Unmarshal(out, &parsed) != nil {
		return strings.TrimSpace(string(out))
	}
	res, _ := parsed["result"].(map[string]any)
	if res == nil {
		res = parsed
	}
	var lines []string
	if msgs, ok := res["messages"].([]any); ok {
		for _, item := range msgs {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			role, _ := m["role"].(string)
			text, _ := m["text"].(string)
			if text == "" {
				text, _ = m["content"].(string)
			}
			text = strings.TrimSpace(text)
			if text == "" {
				continue
			}
			if len([]rune(text)) > 400 {
				text = string([]rune(text)[:400]) + "…"
			}
			lines = append(lines, fmt.Sprintf("- [%s] %s", role, text))
		}
	}
	if len(lines) == 0 {
		if s, ok := res["lastAssistantMessage"].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	return strings.Join(lines, "\n")
}
