package executor

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/agent-bridge/bot-hub/internal/config"
)

// 每个机器人只隔离原生会话数据。配置与认证文件保留唯一来源，不复制令牌、数据库或用户聊天记录。
// Codex 的 CODEX_HOME 处理参考 CC agent/codex/list.go 和 skills.go。
func agentEnv(cfg *config.Config, spec SessionSpec) ([]string, error) {
	env := spec.Env
	if cfg == nil || cfg.Service.BotHubRoot == "" || spec.BotID == "" {
		return env, nil
	}
	home := envValue(env, "HOME")
	if home == "" {
		home = config.HomeDir()
	}
	id := config.SanitizeBotID(spec.BotID)
	if id == "" || id == "." || !filepath.IsLocal(id) {
		return nil, fmt.Errorf("无效的机器人目录")
	}
	dir := filepath.Join(cfg.RuntimeDir(), "agents", spec.Engine, id)
	if !filepath.IsAbs(dir) {
		return nil, fmt.Errorf("机器人运行目录必须是绝对路径")
	}
	var key, src string
	var files []string
	switch spec.Engine {
	case config.EngineCodex:
		key = "CODEX_HOME"
		src = filepath.Join(home, ".codex")
		files = []string{"config.toml", "auth.json", "AGENTS.md", "rules", "skills", "hooks.json", "plugins", "vendor_imports", "memories", "capabilities", "managed_config.toml"}
	case config.EngineClaude:
		key = "CLAUDE_CONFIG_DIR"
		src = filepath.Join(home, ".claude")
		files = []string{"settings.json", "settings.local.json", ".credentials.json", "CLAUDE.md", "skills", "rules", "commands", "agents", "plugins", "hooks"}
	case config.EngineAntigravity:
		// agy 使用 HOME 下的 .gemini/antigravity-cli 保存会话。只改变子进程环境。
		key = "HOME"
		src = home
		files = []string{".gemini/GEMINI.md", ".gemini/config", ".gemini/skills", ".gemini/antigravity/skills", ".agents/skills", ".gitconfig"}
		for _, part := range []string{"settings.json", "antigravity-oauth-token", "installation_id", "mcp", "skills", "plugin_bin", "plugin_data"} {
			files = append(files, filepath.Join(".gemini/antigravity-cli", part))
		}
	default:
		return nil, fmt.Errorf("不支持的执行引擎")
	}
	if from := envValue(env, key); from != "" {
		src = from
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	if err := os.Chmod(dir, 0700); err != nil {
		return nil, err
	}
	for _, name := range files {
		source := filepath.Join(src, name)
		if _, err := os.Stat(source); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return nil, err
		}
		if err := linkAgentSetting(source, filepath.Join(dir, name)); err != nil {
			return nil, err
		}
	}
	if spec.Engine == config.EngineClaude && src == filepath.Join(home, ".claude") {
		f := filepath.Join(home, ".claude.json")
		if _, err := os.Stat(f); err == nil {
			if err := linkAgentSetting(f, filepath.Join(dir, ".claude.json")); err != nil {
				return nil, err
			}
		}
	}
	out := make([]string, 0, len(env)+1)
	for _, e := range env {
		if !strings.HasPrefix(e, key+"=") && !strings.HasPrefix(e, "CODEX_SQLITE_HOME=") {
			out = append(out, e)
		}
	}
	return append(out, key+"="+dir), nil
}

func linkAgentSetting(src, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return err
	}
	if err := os.Symlink(src, dest); err == nil {
		return nil
	} else if !os.IsExist(err) {
		return err
	}
	if target, err := os.Readlink(dest); err == nil && target == src {
		return nil
	}
	return fmt.Errorf("运行配置 %s 已存在但指向其他来源，未覆盖", filepath.Base(dest))
}
