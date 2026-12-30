package executor

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/agent-bridge/bot-hub/internal/config"
)

const (
	engineAuthOKTTL   = 45 * time.Second
	engineAuthFailTTL = 8 * time.Second
)

// EngineAuthStatus describes the non-interactive authentication state of a local Agent CLI.
type EngineAuthStatus struct {
	Installed     bool   `json:"installed"`
	Authenticated bool   `json:"authenticated"`
	Summary       string `json:"summary,omitempty"`
	LoginCommand  string `json:"login_command,omitempty"`
	LoginHint     string `json:"login_hint,omitempty"`
}

type cachedEngineAuth struct {
	bin     string
	checked time.Time
	status  EngineAuthStatus
}

var (
	engineAuthMu    sync.Mutex
	engineAuthCache = map[string]cachedEngineAuth{}
)

// InvalidateEngineAuthCache clears cached CLI auth statuses so the next probe runs fresh.
func InvalidateEngineAuthCache() {
	engineAuthMu.Lock()
	engineAuthCache = map[string]cachedEngineAuth{}
	engineAuthMu.Unlock()
	InvalidateAgyAuthCache()
}

// ProbeEngineAuth checks whether an installed CLI engine (codex / claude / antigravity)
// currently has valid login credentials or configured API tokens, without ever opening
// a browser popup or starting an interactive TUI session.
func ProbeEngineAuth(parent context.Context, cfg *config.Config, engine, binPath string, forceRefresh bool) EngineAuthStatus {
	eng := config.NormalizeEngine(engine, config.EngineCodex)
	loginCmd := defaultLoginCommand(eng)
	bin := strings.TrimSpace(binPath)
	if bin == "" {
		return EngineAuthStatus{
			Installed:    false,
			LoginCommand: loginCmd,
		}
	}

	if !forceRefresh {
		engineAuthMu.Lock()
		if c, ok := engineAuthCache[eng]; ok && c.bin == bin && !c.checked.IsZero() {
			ttl := engineAuthFailTTL
			if c.status.Authenticated {
				ttl = engineAuthOKTTL
			}
			if time.Since(c.checked) < ttl {
				st := c.status
				engineAuthMu.Unlock()
				return st
			}
		}
		engineAuthMu.Unlock()
	} else if eng == config.EngineAntigravity {
		InvalidateAgyAuthCache()
	}

	var env []string
	if cfg != nil {
		env = buildProxyEnv(cfg)
	} else {
		env = os.Environ()
	}

	var st EngineAuthStatus
	switch eng {
	case config.EngineAntigravity:
		st = probeAgyAuth(parent, bin, env)
	case config.EngineClaude:
		st = probeClaudeAuth(parent, bin, env)
	default:
		st = probeCodexAuth(parent, bin, env)
	}

	if parent.Err() == nil {
		engineAuthMu.Lock()
		engineAuthCache[eng] = cachedEngineAuth{
			bin:     bin,
			checked: time.Now(),
			status:  st,
		}
		engineAuthMu.Unlock()
	}
	return st
}

func defaultLoginCommand(engine string) string {
	switch engine {
	case config.EngineAntigravity:
		return "agy login"
	case config.EngineClaude:
		return "claude auth login"
	default:
		return "codex login"
	}
}

func probeAgyAuth(parent context.Context, bin string, env []string) EngineAuthStatus {
	const loginCmd = "agy login"
	ctx, cancel := context.WithTimeout(parent, 4*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, bin, "login", "--status")
	if len(env) > 0 {
		cmd.Env = env
	}
	cmd.Stdin = nil
	out, err := cmd.CombinedOutput()
	first := firstCleanLine(string(out))
	ok := err == nil && !looksLikeLoggedOutText(first)

	if parent.Err() == nil {
		agyAuthCache.mu.Lock()
		agyAuthCache.bin = bin
		agyAuthCache.checked = time.Now()
		agyAuthCache.ok = ok
		agyAuthCache.mu.Unlock()
	}

	if ok {
		if first == "" {
			first = "Google OAuth 已登录"
		}
		return EngineAuthStatus{
			Installed:     true,
			Authenticated: true,
			Summary:       first,
			LoginCommand:  loginCmd,
		}
	}
	return EngineAuthStatus{
		Installed:     true,
		Authenticated: false,
		LoginCommand:  loginCmd,
		LoginHint:     "尚未登录：请在终端运行 `agy login` 完成 Google 账号授权，随后点击右上角「重新检测」",
	}
}

func probeCodexAuth(parent context.Context, bin string, env []string) EngineAuthStatus {
	const loginCmd = "codex login"
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, bin, "login", "status")
	if len(env) > 0 {
		cmd.Env = env
	}
	cmd.Stdin = nil
	out, err := cmd.CombinedOutput()
	first := firstCleanLine(string(out))
	if err == nil && !looksLikeLoggedOutText(first) {
		if first == "" {
			first = "Codex 已登录"
		}
		return EngineAuthStatus{
			Installed:     true,
			Authenticated: true,
			Summary:       first,
			LoginCommand:  loginCmd,
		}
	}

	// Fallback: check environment variables and ~/.codex/{auth.json,config.toml} for API key / custom provider setups.
	// Only allow fallback to stored OAuth tokens when `codex login status` did not explicitly report logged-out
	// (prevents expired OAuth tokens still sitting on disk in auth.json from overriding an authoritative logout state).
	if hasNonEmptyEnv(env, "OPENAI_API_KEY", "CODEX_ACCESS_TOKEN") {
		return EngineAuthStatus{
			Installed:     true,
			Authenticated: true,
			Summary:       "已通过环境变量配置 API 凭据",
			LoginCommand:  loginCmd,
		}
	}
	allowOAuthTokenFallback := first == "" || (!looksLikeLoggedOutText(first) && !looksLikeLoggedOutText(string(out)))
	if sum, ok := checkCodexLocalFiles(env, allowOAuthTokenFallback); ok {
		return EngineAuthStatus{
			Installed:     true,
			Authenticated: true,
			Summary:       sum,
			LoginCommand:  loginCmd,
		}
	}

	return EngineAuthStatus{
		Installed:     true,
		Authenticated: false,
		LoginCommand:  loginCmd,
		LoginHint:     "尚未登录：请在终端运行 `codex login` 完成登录授权，随后点击右上角「重新检测」",
	}
}

func checkCodexLocalFiles(env []string, allowOAuthTokens bool) (string, bool) {
	codexHome := envValue(env, "CODEX_HOME")
	if codexHome == "" {
		codexHome = filepath.Join(config.HomeDir(), ".codex")
	}
	if raw, err := os.ReadFile(filepath.Join(codexHome, "auth.json")); err == nil {
		var obj map[string]any
		if json.Unmarshal(raw, &obj) == nil && obj != nil {
			if k, _ := obj["OPENAI_API_KEY"].(string); strings.TrimSpace(k) != "" {
				return "已配置 OPENAI_API_KEY (auth.json)", true
			}
			if allowOAuthTokens {
				if tm, ok := obj["tokens"].(map[string]any); ok {
					at, _ := tm["access_token"].(string)
					it, _ := tm["id_token"].(string)
					if strings.TrimSpace(at) != "" || strings.TrimSpace(it) != "" {
						return "已配置本地 OAuth 令牌", true
					}
				}
			}
		}
	}
	if raw, err := os.ReadFile(filepath.Join(codexHome, "config.toml")); err == nil {
		var cfgMap map[string]any
		if toml.Unmarshal(raw, &cfgMap) == nil && cfgMap != nil {
			providerName, _ := cfgMap["model_provider"].(string)
			providerName = strings.TrimSpace(providerName)
			if providerName != "" {
				if providers, ok := cfgMap["model_providers"].(map[string]any); ok {
					if pm, ok2 := providers[providerName].(map[string]any); ok2 {
						envKey, _ := pm["env_key"].(string)
						envKey = strings.TrimSpace(envKey)
						if envKey == "" || hasNonEmptyEnv(env, envKey) {
							return "已配置自定义 Provider (" + providerName + ")", true
						}
					}
				}
			}
		}
	}
	return "", false
}

func probeClaudeAuth(parent context.Context, bin string, env []string) EngineAuthStatus {
	const loginCmd = "claude auth login"

	// 1. Check environment variables & ~/.claude/settings.json first (covers custom API gateways cleanly in <1ms)
	if hasNonEmptyEnv(env, "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN") {
		return EngineAuthStatus{
			Installed:     true,
			Authenticated: true,
			Summary:       "已通过环境变量配置 API 凭据",
			LoginCommand:  loginCmd,
		}
	}
	if sum, ok := checkClaudeSettingsFile(); ok {
		return EngineAuthStatus{
			Installed:     true,
			Authenticated: true,
			Summary:       sum,
			LoginCommand:  loginCmd,
		}
	}

	// 2. Safely probe whether this `claude` version supports `claude auth status`
	// (avoids treating positional "auth status" as a prompt on very old CLI versions).
	hCtx, hCancel := context.WithTimeout(parent, 2*time.Second)
	hCmd := exec.CommandContext(hCtx, bin, "auth", "--help")
	if len(env) > 0 {
		hCmd.Env = env
	}
	hCmd.Stdin = nil
	hOut, hErr := hCmd.CombinedOutput()
	hCancel()

	if hErr == nil && strings.Contains(strings.ToLower(string(hOut)), "status") {
		sCtx, sCancel := context.WithTimeout(parent, 3*time.Second)
		defer sCancel()
		sCmd := exec.CommandContext(sCtx, bin, "auth", "status")
		if len(env) > 0 {
			sCmd.Env = env
		}
		sCmd.Stdin = nil
		sOut, sErr := sCmd.CombinedOutput()
		rawStr := strings.TrimSpace(string(sOut))
		if obj := ExtractLastJSONObject(rawStr); obj != nil {
			if logged, ok := obj["loggedIn"].(bool); ok {
				if logged {
					method, _ := obj["authMethod"].(string)
					email, _ := obj["email"].(string)
					sum := "Claude Code 已登录"
					if strings.TrimSpace(email) != "" && strings.TrimSpace(method) != "" {
						sum = strings.TrimSpace(email) + " (" + strings.TrimSpace(method) + ")"
					} else if strings.TrimSpace(email) != "" {
						sum = strings.TrimSpace(email)
					} else if strings.TrimSpace(method) != "" {
						sum = "已登录 (" + strings.TrimSpace(method) + ")"
					}
					return EngineAuthStatus{
						Installed:     true,
						Authenticated: true,
						Summary:       sum,
						LoginCommand:  loginCmd,
					}
				}
				return EngineAuthStatus{
					Installed:     true,
					Authenticated: false,
					LoginCommand:  loginCmd,
					LoginHint:     "尚未登录：请在终端运行 `claude auth login`（或运行 `claude`）完成登录授权，随后点击右上角「重新检测」",
				}
			}
		}
		first := firstCleanLine(rawStr)
		if sErr == nil && !looksLikeLoggedOutText(first) && first != "" {
			return EngineAuthStatus{
				Installed:     true,
				Authenticated: true,
				Summary:       first,
				LoginCommand:  loginCmd,
			}
		}
	} else {
		// Legacy Claude CLI without `auth` subcommand: inspect ~/.claude.json non-intrusively
		if sum, ok := checkLegacyClaudeJSON(); ok {
			return EngineAuthStatus{
				Installed:     true,
				Authenticated: true,
				Summary:       sum,
				LoginCommand:  loginCmd,
			}
		}
	}

	return EngineAuthStatus{
		Installed:     true,
		Authenticated: false,
		LoginCommand:  loginCmd,
		LoginHint:     "尚未登录：请在终端运行 `claude auth login`（或运行 `claude`）完成登录授权，随后点击右上角「重新检测」",
	}
}

func checkClaudeSettingsFile() (string, bool) {
	p := filepath.Join(config.HomeDir(), ".claude", "settings.json")
	raw, err := os.ReadFile(p)
	if err != nil {
		return "", false
	}
	var obj map[string]any
	if json.Unmarshal(raw, &obj) != nil || obj == nil {
		return "", false
	}
	if helper, _ := obj["apiKeyHelper"].(string); strings.TrimSpace(helper) != "" {
		return "已配置 apiKeyHelper (settings.json)", true
	}
	if envMap, ok := obj["env"].(map[string]any); ok {
		for _, k := range []string{"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"} {
			if v, _ := envMap[k].(string); strings.TrimSpace(v) != "" {
				return "已配置 " + k + " (settings.json)", true
			}
		}
	}
	return "", false
}

func checkLegacyClaudeJSON() (string, bool) {
	p := filepath.Join(config.HomeDir(), ".claude.json")
	raw, err := os.ReadFile(p)
	if err != nil {
		return "", false
	}
	var obj map[string]any
	if json.Unmarshal(raw, &obj) != nil || obj == nil {
		return "", false
	}
	if k, _ := obj["primaryApiKey"].(string); strings.TrimSpace(k) != "" {
		return "已配置 API Key (~/.claude.json)", true
	}
	if acc, ok := obj["oauthAccount"].(map[string]any); ok && len(acc) > 0 {
		if email, _ := acc["emailAddress"].(string); strings.TrimSpace(email) != "" {
			return strings.TrimSpace(email) + " (Claude OAuth)", true
		}
		return "Claude OAuth 已登录", true
	}
	return "", false
}

func firstCleanLine(raw string) string {
	cleaned := ansiEscapeRe.ReplaceAllString(raw, "")
	for _, ln := range strings.Split(cleaned, "\n") {
		s := strings.TrimSpace(ln)
		if s != "" {
			if rs := []rune(s); len(rs) > 120 {
				return string(rs[:120])
			}
			return s
		}
	}
	return ""
}

func looksLikeLoggedOutText(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	if low == "" {
		return false
	}
	for _, needle := range []string{
		"not logged in",
		"not signed in",
		"logged out",
		"signed out",
		"unauthenticated",
		"login required",
		"please log in",
		"please sign in",
		`"loggedin":false`,
		`"loggedin": false`,
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

func envValue(env []string, key string) string {
	prefix := key + "="
	for i := len(env) - 1; i >= 0; i-- {
		if strings.HasPrefix(env[i], prefix) {
			return strings.TrimSpace(strings.TrimPrefix(env[i], prefix))
		}
	}
	return strings.TrimSpace(os.Getenv(key))
}

func hasNonEmptyEnv(env []string, keys ...string) bool {
	for _, k := range keys {
		if envValue(env, k) != "" {
			return true
		}
	}
	return false
}
