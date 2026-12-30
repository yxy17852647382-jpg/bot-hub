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

// 只读取已绑定的 Orca 会话，工具只取名称和状态，忽略参数和原始输出。
type Transcript struct {
	Lines                       []string
	Limited, Shortened, Working bool
}

type tool struct{ Name, State string }
type entry struct {
	Kind, Role, Text, Name, State string
	Shortened, Pending            bool
	Tools                         []tool
}

func (c *OrcaClient) ReadSession(ctx context.Context, id string) (Transcript, error) {
	bin := c.binPath()
	id = strings.TrimSpace(id)
	if bin == "" || id == "" || strings.HasPrefix(id, "-") {
		return Transcript{}, fmt.Errorf("缺少可用的 Orca 会话")
	}
	runCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	out, err := exec.CommandContext(runCtx, bin, "agent", "read", id, "--limit", "100", "--json").Output()
	if err != nil {
		return Transcript{}, fmt.Errorf("读取 Orca 会话失败")
	}
	var response struct {
		Result struct {
			OrcaSessionID, State string
			Entries              []entry
			Limited              bool
		}
	}
	if err = json.Unmarshal(out, &response); err != nil {
		return Transcript{}, fmt.Errorf("无法解析 Orca 会话")
	}
	data := response.Result
	if data.OrcaSessionID != "" && strings.TrimPrefix(data.OrcaSessionID, "orca_session_id:") != strings.TrimPrefix(id, "orca_session_id:") {
		return Transcript{}, fmt.Errorf("Orca 返回的会话与接管记录不一致")
	}
	if data.Entries == nil {
		return Transcript{}, fmt.Errorf("Orca 未返回可读的会话记录")
	}
	result := Transcript{Limited: data.Limited, Working: data.State == "working"}
	for i, item := range data.Entries {
		if i == len(data.Entries)-1 && (item.Pending || result.Working && item.Role != "user") {
			result.Working = true
			break
		}
		text := strings.TrimSpace(item.Text)
		var line string
		switch item.Kind {
		case "message":
			if item.Role != "assistant" && item.Role != "user" {
				continue
			}
			if item.Role == "user" && strings.HasPrefix(text, "请接管继续处理事项 `") {
				continue
			}
			if text != "" {
				line = "[" + item.Role + "] " + text
			}
			for _, tool := range item.Tools {
				line += " [工具 " + tool.Name + " " + tool.State + "]"
			}
		case "tool":
			line = "[工具 " + item.Name + " " + item.State + "]"
		case "error":
			line = "[错误] " + text
		default:
			if text != "" {
				line = "[记录] " + text
			}
		}
		if strings.TrimSpace(line) == "" {
			continue
		}
		if item.Shortened {
			line += "（原记录已截断）"
			result.Shortened = true
		}
		result.Lines = append(result.Lines, line)
	}
	return result, nil
}
