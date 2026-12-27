package console

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/dingtalk"
)

type DepStatus struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Category    string `json:"category"` // "engine" | "custody" | "takeover"
	Required    bool   `json:"required"`
	Installed   bool   `json:"installed"`
	Path        string `json:"path"`
	Version     string `json:"version"`
	CanOneClick bool   `json:"can_one_click"`
	InstallHint string `json:"install_hint"`
	DownloadURL string `json:"download_url,omitempty"`
	Detail      string `json:"detail,omitempty"`
	StatusLabel string `json:"status_label,omitempty"`
	StatusTone  string `json:"status_tone,omitempty"` // "green" | "amber" | "gray"
}

func probeBinVersion(bin string, args ...string) string {
	if bin == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, bin, args...).CombinedOutput()
	if err != nil && len(out) == 0 {
		return ""
	}
	first := strings.TrimSpace(strings.Split(strings.TrimSpace(string(out)), "\n")[0])
	if len(first) > 80 {
		first = first[:80]
	}
	return first
}

func (s *Server) collectDepStatuses() []DepStatus {
	hasNpm := config.DetectBinary("npm") != ""

	codexPath := s.cfg.Binaries.Codex
	if codexPath == "" {
		codexPath = config.DetectBinary("codex")
	}
	claudePath := s.cfg.Binaries.Claude
	if claudePath == "" {
		claudePath = config.DetectBinary("claude")
	}
	agyPath := s.cfg.Binaries.Antigravity
	if agyPath == "" {
		agyPath = config.DetectBinary("agy")
	}
	orcaPath := s.cfg.Binaries.Orca
	if orcaPath == "" {
		orcaPath = config.DetectBinary("orca", "/Applications/Orca.app/Contents/Resources/bin/orca")
	}
	dwsPath := dingtalk.DetectDWSBinary(s.cfg)
	hasCurl := config.DetectBinary("curl") != ""

	return []DepStatus{
		{
			ID:          "codex",
			Name:        "Codex CLI",
			Category:    "engine",
			Installed:   codexPath != "",
			Path:        codexPath,
			Version:     probeBinVersion(codexPath, "--version"),
			CanOneClick: hasNpm,
			InstallHint: "npm install -g @openai/codex",
		},
		{
			ID:          "claude",
			Name:        "Claude Code CLI",
			Category:    "engine",
			Installed:   claudePath != "",
			Path:        claudePath,
			Version:     probeBinVersion(claudePath, "--version"),
			CanOneClick: hasNpm,
			InstallHint: "npm install -g @anthropic-ai/claude-code",
		},
		{
			ID:          "antigravity",
			Name:        "Antigravity CLI (agy)",
			Category:    "engine",
			Installed:   agyPath != "",
			Path:        agyPath,
			Version:     probeBinVersion(agyPath, "--version"),
			CanOneClick: false,
			InstallHint: "请安装 Antigravity 桌面客户端并启用 agy CLI",
			DownloadURL: "https://antigravity.google/",
		},
		{
			ID:          "dws",
			Name:        "钉钉 CLI (dws)",
			Category:    "custody",
			Installed:   dwsPath != "",
			Path:        dwsPath,
			Version:     probeBinVersion(dwsPath, "--version"),
			CanOneClick: hasCurl,
			InstallHint: "curl -fsSL https://raw.githubusercontent.com/DingTalk-Real-AI/dingtalk-workspace-cli/main/scripts/install.sh | sh",
			DownloadURL: "https://github.com/DingTalk-Real-AI/dingtalk-workspace-cli",
		},
		{
			ID:          "orca",
			Name:        "Orca 桌面端（可选按需接管）",
			Category:    "takeover",
			Installed:   orcaPath != "",
			Path:        orcaPath,
			Version:     probeBinVersion(orcaPath, "--version"),
			CanOneClick: false,
			InstallHint: "可选：未安装时也可直接「复制上下文」到任意 IDE / 终端继续",
			DownloadURL: "https://orca.stably.ai/",
		},
	}
}

func (s *Server) handleDepsStatus(w http.ResponseWriter, _ *http.Request) {
	items := s.collectDepStatuses()
	hasEngine := false
	for _, it := range items {
		if it.Category == "engine" && it.Installed {
			hasEngine = true
			break
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"has_engine": hasEngine,
		"has_npm":    config.DetectBinary("npm") != "",
		"items":      items,
	})
}

// handleDepsInstall executes ONLY strictly whitelisted official npm install commands.
func (s *Server) handleDepsInstall(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}

	id := strings.TrimSpace(body.ID)
	if id == "dws" {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, "/bin/sh", "-c", "curl -fsSL https://raw.githubusercontent.com/DingTalk-Real-AI/dingtalk-workspace-cli/main/scripts/install.sh | sh")
		out, err := cmd.CombinedOutput()
		outputStr := strings.TrimSpace(string(out))
		if len(outputStr) > 1500 {
			outputStr = outputStr[len(outputStr)-1500:]
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"ok":     false,
				"error":  fmt.Sprintf("安装 dws 失败: %v", err),
				"output": outputStr,
			})
			return
		}
		p := dingtalk.DetectDWSBinary(s.cfg)
		if p == "" {
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"ok":     false,
				"error":  "安装脚本已结束但未检测到 dws 可执行文件，请检查网络或 PATH 配置",
				"output": outputStr,
			})
			return
		}
		s.cfg.Binaries.Dws = p
		_ = s.cfg.Save()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":     true,
			"id":     id,
			"output": outputStr,
			"items":  s.collectDepStatuses(),
		})
		return
	}

	pkgByID := map[string]string{
		"codex":  "@openai/codex",
		"claude": "@anthropic-ai/claude-code",
	}
	pkg, allowed := pkgByID[id]
	if !allowed {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"ok":    false,
			"error": fmt.Sprintf("组件 %q 不支持自动安装，请按官方指引安装", body.ID),
		})
		return
	}
	npmBin := config.DetectBinary("npm")
	if npmBin == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"ok":    false,
			"error": "未检测到 npm，请先安装 Node.js (v18+)",
		})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, npmBin, "install", "-g", pkg).CombinedOutput()
	outputStr := strings.TrimSpace(string(out))
	if len(outputStr) > 1500 {
		outputStr = outputStr[len(outputStr)-1500:]
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"ok":     false,
			"error":  fmt.Sprintf("安装 %s 失败: %v", pkg, err),
			"output": outputStr,
		})
		return
	}

	// Refresh auto-detected binary path and persist
	switch body.ID {
	case "codex":
		if p := config.DetectBinary("codex"); p != "" {
			s.cfg.Binaries.Codex = p
		}
	case "claude":
		if p := config.DetectBinary("claude"); p != "" {
			s.cfg.Binaries.Claude = p
		}
	}
	_ = s.cfg.Save()

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":     true,
		"id":     body.ID,
		"output": outputStr,
		"items":  s.collectDepStatuses(),
	})
}
