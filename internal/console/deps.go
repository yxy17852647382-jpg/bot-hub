package console

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/dingtalk"
	"github.com/agent-bridge/bot-hub/internal/executor"
)

type DepStatus struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Category      string `json:"category"` // "engine" | "custody" | "takeover"
	Required      bool   `json:"required"`
	Installed     bool   `json:"installed"`
	Path          string `json:"path"`
	Version       string `json:"version"`
	CanOneClick   bool   `json:"can_one_click"`
	InstallHint   string `json:"install_hint"`
	DownloadURL   string `json:"download_url,omitempty"`
	Detail        string `json:"detail,omitempty"`
	StatusLabel   string `json:"status_label,omitempty"`
	StatusTone    string `json:"status_tone,omitempty"` // "green" | "amber" | "gray"
	AuthChecked   bool   `json:"auth_checked,omitempty"`
	Authenticated bool   `json:"authenticated,omitempty"`
	AuthSummary   string `json:"auth_summary,omitempty"`
	LoginCommand  string `json:"login_command,omitempty"`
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
	if rs := []rune(first); len(rs) > 80 {
		first = string(rs[:80])
	}
	return first
}

func (s *Server) collectDepStatuses(ctx context.Context, forceRefresh bool) []DepStatus {
	hasNpm := config.DetectBinary("npm") != ""
	bins := s.cfg.BinariesSnapshot()

	codexPath := bins.Codex
	if codexPath == "" {
		codexPath = config.DetectBinary("codex")
	}
	claudePath := bins.Claude
	if claudePath == "" {
		claudePath = config.DetectBinary("claude")
	}
	agyPath := bins.Antigravity
	if agyPath == "" {
		agyPath = config.DetectBinary("agy")
	}
	orcaPath := bins.Orca
	if orcaPath == "" {
		orcaPath = config.DetectBinary("orca", "/Applications/Orca.app/Contents/Resources/bin/orca")
	}
	dwsPath := dingtalk.DetectDWSBinary(s.cfg)
	hasCurl := config.DetectBinary("curl") != ""

	items := []DepStatus{
		{
			ID:          "codex",
			Name:        "Codex CLI",
			Category:    "engine",
			Installed:   codexPath != "",
			Path:        codexPath,
			CanOneClick: hasNpm,
			InstallHint: "npm install -g @openai/codex",
		},
		{
			ID:          "claude",
			Name:        "Claude Code CLI",
			Category:    "engine",
			Installed:   claudePath != "",
			Path:        claudePath,
			CanOneClick: hasNpm,
			InstallHint: "npm install -g @anthropic-ai/claude-code",
		},
		{
			ID:          "antigravity",
			Name:        "Antigravity CLI (agy)",
			Category:    "engine",
			Installed:   agyPath != "",
			Path:        agyPath,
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
			CanOneClick: hasCurl,
			InstallHint: "curl -fsSL https://raw.githubusercontent.com/DingTalk-Real-AI/dingtalk-workspace-cli/main/scripts/install.sh | sh",
			DownloadURL: "https://github.com/DingTalk-Real-AI/dingtalk-workspace-cli",
		},
		{
			ID:          "orca",
			Name:        "Orca 桌面端",
			Category:    "takeover",
			Installed:   orcaPath != "",
			Path:        orcaPath,
			CanOneClick: false,
			InstallHint: "可选：未安装时也可直接「复制上下文」到任意 IDE / 终端继续",
			DownloadURL: "https://orca.stably.ai/",
		},
	}

	// Probe CLI versions & engine login states concurrently so /api/deps/status stays snappy
	var wg sync.WaitGroup
	for i := range items {
		if !items[i].Installed {
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			it := &items[idx]
			it.Version = probeBinVersion(it.Path, "--version")
			if it.Category == "engine" {
				auth := executor.ProbeEngineAuth(ctx, s.cfg, it.ID, it.Path, forceRefresh)
				it.AuthChecked = true
				it.Authenticated = auth.Authenticated
				it.AuthSummary = auth.Summary
				it.LoginCommand = auth.LoginCommand
				if auth.Authenticated {
					it.StatusTone = "green"
				} else {
					it.StatusTone = "amber"
					it.StatusLabel = "未登录"
					it.Detail = auth.LoginHint
				}
			}
		}(i)
	}
	wg.Wait()
	return items
}

func (s *Server) handleDepsStatus(w http.ResponseWriter, r *http.Request) {
	forceRefresh := r.URL.Query().Get("refresh") == "1"
	items := s.collectDepStatuses(r.Context(), forceRefresh)
	hasEngine := false
	hasAuthedEngine := false
	for _, it := range items {
		if it.Category == "engine" && it.Installed {
			hasEngine = true
			if it.Authenticated {
				hasAuthedEngine = true
			}
		}
	}
	if forceRefresh && hasAuthedEngine {
		executor.DiscoverModels(s.cfg, true)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                true,
		"has_engine":        hasEngine,
		"has_authed_engine": hasAuthedEngine,
		"has_npm":           config.DetectBinary("npm") != "",
		"items":             items,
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
	installEnv := s.buildInstallEnv()
	if id == "dws" {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
		defer cancel()
		home, _ := os.UserHomeDir()
		dwsDir := filepath.Join(home, ".local", "bin")
		_ = os.MkdirAll(dwsDir, 0o755)
		dwsEnv := append(append([]string(nil), installEnv...),
			"DWS_INSTALL_DIR="+dwsDir,
			"DWS_NO_SKILLS=1",
		)

		tmpScript, err := os.CreateTemp("", "bot-hub-dws-install-*.sh")
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"ok":    false,
				"error": fmt.Sprintf("创建临时安装脚本失败: %v", err),
			})
			return
		}
		scriptPath := tmpScript.Name()
		_ = tmpScript.Close()
		defer os.Remove(scriptPath)

		urls := []string{
			"https://raw.githubusercontent.com/DingTalk-Real-AI/dingtalk-workspace-cli/main/scripts/install.sh",
			"https://gitee.com/DingTalk-Real-AI/dingtalk-workspace-cli/raw/main/scripts/install.sh",
		}
		var dlOut []byte
		var dlErr error
		for _, u := range urls {
			dlCmd := exec.CommandContext(ctx, "curl", "-fsSL", "--connect-timeout", "15", "--max-time", "45", "-o", scriptPath, u)
			dlCmd.Env = dwsEnv
			dlOut, dlErr = dlCmd.CombinedOutput()
			if dlErr == nil {
				if st, stErr := os.Stat(scriptPath); stErr == nil && st.Size() > 100 {
					break
				}
				dlErr = fmt.Errorf("下载的安装脚本为空")
			}
		}
		if dlErr != nil {
			msg := strings.TrimSpace(string(dlOut))
			if len(msg) > 600 {
				msg = msg[len(msg)-600:]
			}
			if msg == "" {
				msg = dlErr.Error()
			}
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"ok":     false,
				"error":  fmt.Sprintf("下载 dws 安装脚本失败（GitHub 与 Gitee 镜像均不可达）：%s", msg),
				"output": msg,
			})
			return
		}

		cmd := exec.CommandContext(ctx, "/bin/sh", scriptPath)
		cmd.Env = dwsEnv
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
		pErr := s.cfg.Mutate(func(c *config.Config) {
			c.Binaries.Dws = p
		})
		resp := map[string]any{
			"ok":     true,
			"id":     id,
			"output": outputStr,
			"items":  s.collectDepStatuses(r.Context(), true),
		}
		if pErr != nil {
			resp["persist_warning"] = pErr.Error()
		}
		writeJSON(w, http.StatusOK, resp)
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
	npmCmd := exec.CommandContext(ctx, npmBin, "install", "-g", pkg)
	npmCmd.Env = installEnv
	out, err := npmCmd.CombinedOutput()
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

	pErr := s.cfg.Mutate(func(c *config.Config) {
		switch body.ID {
		case "codex":
			if p := config.DetectBinary("codex"); p != "" {
				c.Binaries.Codex = p
			}
		case "claude":
			if p := config.DetectBinary("claude"); p != "" {
				c.Binaries.Claude = p
			}
		}
	})
	resp := map[string]any{
		"ok":     true,
		"id":     body.ID,
		"output": outputStr,
		"items":  s.collectDepStatuses(r.Context(), true),
	}
	if pErr != nil {
		resp["persist_warning"] = pErr.Error()
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) buildInstallEnv() []string {
	env := append([]string(nil), os.Environ()...)
	if s.cfg == nil {
		return env
	}
	px := s.cfg.ProxySnapshot()
	httpPx := strings.TrimSpace(px.HTTPProxy)
	httpsPx := strings.TrimSpace(px.HTTPSProxy)
	if httpsPx == "" {
		httpsPx = httpPx
	}
	if httpPx == "" {
		httpPx = httpsPx
	}
	if httpPx != "" {
		env = append(env, "HTTP_PROXY="+httpPx, "http_proxy="+httpPx)
	}
	if httpsPx != "" {
		env = append(env, "HTTPS_PROXY="+httpsPx, "https_proxy="+httpsPx, "ALL_PROXY="+httpsPx, "all_proxy="+httpsPx)
	}
	if np := strings.TrimSpace(px.NoProxy); np != "" {
		env = append(env, "NO_PROXY="+np, "no_proxy="+np)
	}
	return env
}
