package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

type RunRequest struct {
	BotID         string
	ChatID        string // optional originating chat_id injected as BOT_HUB_CHAT_ID
	ChatType      string // optional originating chat_type ("p2p" | "group") injected as BOT_HUB_CHAT_TYPE
	Engine        string // "codex" | "antigravity" | "claude"
	Model         string
	Effort        string
	Fast          bool
	Access        string // "read" | "write" | "casual"
	IsOwner       bool
	WorkDir       string
	WorkRoot      string
	Prompt        string
	Images        []string // local image paths passed to multimodal CLIs
	NativeSession string   // optional native CLI session/thread ID for resume
	SessionKey    string   // isolation scope key for persistent session pooling (e.g. chat:<id>:casual)
	MaxPoolTurns  int      // optional max turns before rotating a persistent session (0 = unlimited)
	Stateless     bool     // true for zero-history single-turn calls (intent router, personal draft, one-off cron)
	AutoReplenish bool     // when Stateless on single-session CLIs (AGY/Claude), warm next standby immediately on claim
	Timeout       time.Duration
}

type RunResult struct {
	OK            bool   `json:"ok"`
	Engine        string `json:"engine"`
	Model         string `json:"model"`
	SessionID     string `json:"session_id"`
	NativeSession string `json:"native_session"`
	ReplyText     string `json:"reply_text"`
	ErrorText     string `json:"error_text"`
	DurationMs    int64  `json:"duration_ms"`
}

// DirectExecutor is the unified facade over the persistent SessionManager substrate.
// All engines (Codex, Antigravity, Claude Code) run as long-lived bidirectional sessions
// wrapped uniformly with macOS Seatbelt sandboxing and cc-connect-aligned lifecycle guards.
type DirectExecutor struct {
	cfg      *config.Config
	sessions *SessionManager
}

func NewDirectExecutor(cfg *config.Config) *DirectExecutor {
	sm := NewSessionManager(
		cfg,
		newCodexDriver(cfg),
		newAgyDriver(cfg),
		newClaudeDriver(cfg),
	)
	return &DirectExecutor{
		cfg:      cfg,
		sessions: sm,
	}
}

// Close terminates all persistent CLI session processes across every engine.
func (e *DirectExecutor) Close() {
	if e != nil && e.sessions != nil {
		e.sessions.CloseAll()
	}
}

// CloseBot terminates all active and standby persistent sessions belonging to a specific bot.
func (e *DirectExecutor) CloseBot(botID string) {
	if e != nil && e.sessions != nil {
		e.sessions.CloseBot(botID)
	}
}

// CloseScopePrefix terminates all active persistent sessions matching a bot + scope prefix (e.g. on /new).
func (e *DirectExecutor) CloseScopePrefix(botID, prefix string) {
	if e != nil && e.sessions != nil {
		e.sessions.CloseScopePrefix(botID, prefix)
	}
}

// ResetSessions tears down all active and standby processes and bumps the global config epoch
// (called when privacy deny paths, proxy, or CLI binary overrides are updated online).
func (e *DirectExecutor) ResetSessions() {
	InvalidateEngineAuthCache()
	if e != nil && e.sessions != nil {
		e.sessions.ResetAll()
	}
}

// PrewarmBot asynchronously starts zero-token standby processes for an enabled bot's hot channels
// (intent router + casual chat) so the very first incoming message avoids CLI process cold start.
func (e *DirectExecutor) PrewarmBot(ctx context.Context, bot config.BotConfig) {
	if e == nil || e.sessions == nil || !bot.IsEnabled() {
		return
	}
	env := buildProxyEnv(e.cfg)

	warmLane := func(engine, model, effort string, fast bool, maxTurns int) {
		eng := config.NormalizeEngine(engine, config.EngineCodex)
		bin := e.resolveBinary(eng)
		if bin == "" {
			return
		}
		req := RunRequest{
			BotID:    bot.BotID,
			Engine:   eng,
			Model:    model,
			Effort:   effort,
			Fast:     fast,
			Access:   "casual",
			IsOwner:  false,
			WorkRoot: bot.WorkspaceRoot,
		}
		workDir := e.resolveRunDir(req)
		_ = os.MkdirAll(workDir, 0o700)
		e.sessions.Prewarm(ctx, SessionSpec{
			BotID:     bot.BotID,
			Engine:    eng,
			Binary:    bin,
			Model:     model,
			Effort:    effort,
			Fast:      fast,
			Access:    "casual",
			IsOwner:   false,
			WorkDir:   workDir,
			WorkRoot:  bot.WorkspaceRoot,
			Ephemeral: true,
			Env:       env,
			MaxTurns:  maxTurns,
			IdleTTL:   defaultCasualIdleTTL,
		})
	}

	warmLane(bot.RouterAgent, bot.RouterModel, bot.RouterEffort, bot.RouterFast, 12)
	if bot.EnableCasual {
		warmLane(bot.CasualAgent, bot.CasualModel, bot.CasualEffort, bot.CasualFast, 20)
	}
}

func (e *DirectExecutor) Run(ctx context.Context, req RunRequest) RunResult {
	t0 := time.Now()
	eng := config.NormalizeEngine(req.Engine, config.EngineCodex)
	res := RunResult{
		Engine: eng,
		Model:  req.Model,
	}
	if req.Timeout <= 0 {
		req.Timeout = time.Duration(e.cfg.Policy.WorkTimeoutSeconds) * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, req.Timeout)
	defer cancel()

	realBin := e.resolveBinary(eng)
	if realBin == "" {
		res.ErrorText = fmt.Sprintf("未找到 %s CLI 可执行文件，请先安装或配置路径", eng)
		res.DurationMs = time.Since(t0).Milliseconds()
		return res
	}

	workDir := e.resolveRunDir(req)
	_ = os.MkdirAll(workDir, 0o700)
	workRoot := strings.TrimSpace(req.WorkRoot)
	if workRoot == "" {
		if bot, ok := e.cfg.BotByID(req.BotID); ok {
			workRoot = strings.TrimSpace(bot.WorkspaceRoot)
		}
	}
	proxyEnv := appendHostEnv(buildProxyEnv(e.cfg), e.cfg, req)

	if eng == config.EngineAntigravity && !checkAgyAuthCtx(runCtx, realBin, proxyEnv) {
		res.ErrorText = "Antigravity CLI (agy) 尚未登录，请先在终端运行 `agy login` 完成授权"
		res.DurationMs = time.Since(t0).Milliseconds()
		return res
	}

	// 统一默认使用内存临时会话（不落盘到本机 Codex/Claude 等客户端历史），
	// 同一工作事项在常驻进程存活期内仍复用内存会话保持原生多轮上下文；
	// 仅当调用方显式指定 NativeSession 时才走磁盘 resume。
	ephemeral := strings.TrimSpace(req.NativeSession) == ""
	idleTTL := defaultWorkIdleTTL
	if req.Access == "casual" || req.Stateless {
		idleTTL = defaultCasualIdleTTL
	}
	spec := SessionSpec{
		BotID:         req.BotID,
		ScopeKey:      strings.TrimSpace(req.SessionKey),
		Engine:        eng,
		Binary:        realBin,
		Model:         req.Model,
		Effort:        req.Effort,
		Fast:          req.Fast,
		Access:        req.Access,
		IsOwner:       req.IsOwner,
		WorkDir:       workDir,
		WorkRoot:      workRoot,
		NativeSession: strings.TrimSpace(req.NativeSession),
		Ephemeral:     ephemeral,
		Stateless:     req.Stateless,
		AutoReplenish: req.AutoReplenish,
		Env:           proxyEnv,
		MaxTurns:      req.MaxPoolTurns,
		IdleTTL:       idleTTL,
	}
	in := TurnInput{
		Prompt: req.Prompt,
		Images: req.Images,
		Model:  req.Model,
		Effort: req.Effort,
		Fast:   req.Fast,
	}
	return e.sessions.Run(ctx, runCtx, spec, in)
}

// HasLiveWorkSession reports whether an active, reusable in-memory session is currently alive
// for the exact RunRequest boundary (engine/bot/scope/access/owner/dir/model/effort/fast).
func (e *DirectExecutor) HasLiveWorkSession(req RunRequest) bool {
	if e == nil || e.sessions == nil || strings.TrimSpace(req.SessionKey) == "" {
		return false
	}
	eng := strings.ToLower(strings.TrimSpace(req.Engine))
	if eng == "" {
		eng = config.EngineCodex
	}
	workDir := e.resolveRunDir(req)
	workRoot := strings.TrimSpace(req.WorkRoot)
	if workRoot == "" {
		if bot, ok := e.cfg.BotByID(req.BotID); ok {
			workRoot = strings.TrimSpace(bot.WorkspaceRoot)
		}
	}
	return e.sessions.HasLiveSession(SessionSpec{
		BotID:    req.BotID,
		ScopeKey: strings.TrimSpace(req.SessionKey),
		Engine:   eng,
		Model:    req.Model,
		Effort:   req.Effort,
		Fast:     req.Fast,
		Access:   req.Access,
		IsOwner:  req.IsOwner,
		WorkDir:  workDir,
		WorkRoot: workRoot,
	})
}

// IsStaleSessionError reports whether an execution error indicates a missing/expired native CLI session
// that should be retried once with a fresh session.
func IsStaleSessionError(errText string) bool {
	low := strings.ToLower(strings.TrimSpace(errText))
	if low == "" {
		return false
	}
	for _, needle := range []string{
		"thread not found",
		"no rollout found",
		"conversation not found",
		"no conversation found",
		"session not found",
		"unknown conversation",
		"invalid session",
		"cannot resume",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

func (e *DirectExecutor) resolveRunDir(req RunRequest) string {
	bot, ok := e.cfg.BotByID(req.BotID)
	if req.Access == "read" || req.Access == "write" {
		if req.WorkRoot != "" {
			return req.WorkRoot
		}
		if ok && bot.WorkspaceRoot != "" {
			return bot.WorkspaceRoot
		}
	}
	if req.WorkDir != "" {
		return req.WorkDir
	}
	if ok && bot.ConsultProject != "" {
		return bot.ConsultProject
	}
	return e.cfg.Service.DefaultWorkspace
}

func (e *DirectExecutor) resolveBinary(eng string) string {
	switch eng {
	case config.EngineAntigravity:
		if e.cfg.Binaries.Antigravity != "" {
			return e.cfg.Binaries.Antigravity
		}
		return config.DetectBinary("agy")
	case config.EngineClaude:
		if e.cfg.Binaries.Claude != "" {
			return e.cfg.Binaries.Claude
		}
		return config.DetectBinary("claude")
	default:
		if e.cfg.Binaries.Codex != "" {
			return e.cfg.Binaries.Codex
		}
		return config.DetectBinary("codex")
	}
}

func detectLocalProxy() string {
	for _, k := range []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"} {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	for _, port := range []int{7901, 7890, 7897, 1087} {
		addr := fmt.Sprintf("127.0.0.1:%d", port)
		conn, err := net.DialTimeout("tcp", addr, 150*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return "http://" + addr
		}
	}
	return ""
}

func buildProxyEnv(cfg *config.Config) []string {
	env := os.Environ()
	setKV := func(k, v string) {
		if v == "" {
			return
		}
		p := k + "="
		for i, kv := range env {
			if strings.HasPrefix(kv, p) {
				env[i] = p + v
				return
			}
		}
		env = append(env, p+v)
	}
	httpPx := strings.TrimSpace(cfg.Proxy.HTTPProxy)
	httpsPx := strings.TrimSpace(cfg.Proxy.HTTPSProxy)
	if httpPx == "" && httpsPx == "" {
		if auto := detectLocalProxy(); auto != "" {
			httpPx = auto
			httpsPx = auto
		}
	}
	if httpPx != "" {
		setKV("HTTP_PROXY", httpPx)
		setKV("http_proxy", httpPx)
	}
	if httpsPx != "" {
		setKV("HTTPS_PROXY", httpsPx)
		setKV("https_proxy", httpsPx)
		setKV("AGY_LLM_GATEWAY_PROXY_URL", httpsPx)
	}
	if cfg.Proxy.NoProxy != "" {
		setKV("NO_PROXY", cfg.Proxy.NoProxy)
		setKV("no_proxy", cfg.Proxy.NoProxy)
	}
	return env
}

// appendHostEnv injects non-sensitive bot-hub host context variables so agent subprocesses
// can invoke native CLI capabilities like `bot-hub cron add` without guessing bot/chat IDs.
func appendHostEnv(env []string, cfg *config.Config, req RunRequest) []string {
	out := make([]string, len(env))
	copy(out, env)
	setKV := func(k, v string) {
		if strings.TrimSpace(v) == "" {
			return
		}
		p := k + "="
		for i, kv := range out {
			if strings.HasPrefix(kv, p) {
				out[i] = p + v
				return
			}
		}
		out = append(out, p+v)
	}
	if bid := strings.TrimSpace(req.BotID); bid != "" {
		setKV("BOT_HUB_BOT_ID", config.SanitizeBotID(bid))
	}
	if cid := strings.TrimSpace(req.ChatID); cid != "" {
		setKV("BOT_HUB_CHAT_ID", cid)
	}
	if ct := strings.TrimSpace(req.ChatType); ct != "" {
		setKV("BOT_HUB_CHAT_TYPE", ct)
	}
	if cfg != nil {
		host := strings.TrimSpace(cfg.Console.Host)
		if host == "" || host == "0.0.0.0" {
			host = "127.0.0.1"
		}
		port := cfg.Console.Port
		if port <= 0 {
			port = 8766
		}
		setKV("BOT_HUB_URL", fmt.Sprintf("http://%s:%d", host, port))
	}
	if exe, err := os.Executable(); err == nil && exe != "" {
		if resolved, rErr := filepath.EvalSymlinks(exe); rErr == nil && resolved != "" {
			exe = resolved
		}
		setKV("BOT_HUB_BIN", exe)
	}
	return out
}

func extractLastJSONObject(raw string) map[string]any {
	lines := strings.Split(raw, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		ln := strings.TrimSpace(lines[i])
		if strings.HasPrefix(ln, "{") && strings.HasSuffix(ln, "}") {
			var obj map[string]any
			if json.Unmarshal([]byte(ln), &obj) == nil {
				return obj
			}
		}
	}
	start := strings.Index(raw, "{")
	end := strings.LastIndex(raw, "}")
	if start >= 0 && end > start {
		var obj map[string]any
		if json.Unmarshal([]byte(raw[start:end+1]), &obj) == nil {
			return obj
		}
	}
	return nil
}

type ModelMeta struct {
	ID             string   `json:"id"`
	Label          string   `json:"label"`
	Group          string   `json:"group"`
	Efforts        []string `json:"efforts"`
	DefaultEffort  string   `json:"default_effort"`
	EffortEmbedded bool     `json:"effort_embedded"`
}

var (
	modelCacheMu   sync.RWMutex
	modelCacheData map[string][]ModelMeta
	ansiEscapeRe   = regexp.MustCompile(`\x1b\[[0-9;]*[A-Za-z]`)
	modelSlugRe    = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{2,}$`)
)

// DiscoverModels probes locally installed CLIs (Codex models_cache.json + Antigravity `agy models`)
// with in-memory caching, falling back seamlessly to curated defaults.
func DiscoverModels(cfg *config.Config, forceRefresh bool) map[string][]ModelMeta {
	if !forceRefresh {
		modelCacheMu.RLock()
		if modelCacheData != nil {
			out := modelCacheData
			modelCacheMu.RUnlock()
			return out
		}
		modelCacheMu.RUnlock()
	}

	base := AvailableModels()
	if codex := discoverCodexModels(); len(codex) > 0 {
		base[config.EngineCodex] = codex
	}
	if cfg != nil {
		if agy := discoverAgyModels(cfg); len(agy) > 0 {
			base[config.EngineAntigravity] = agy
		}
	}

	modelCacheMu.Lock()
	modelCacheData = base
	modelCacheMu.Unlock()
	return base
}

func discoverCodexModels() []ModelMeta {
	cachePath := filepath.Join(config.HomeDir(), ".codex", "models_cache.json")
	raw, err := os.ReadFile(cachePath)
	if err != nil {
		return nil
	}
	var payload struct {
		Models []struct {
			Slug                    string `json:"slug"`
			ID                      string `json:"id"`
			DisplayName             string `json:"display_name"`
			Title                   string `json:"title"`
			Visibility              string `json:"visibility"`
			DefaultReasoningLevel   string `json:"default_reasoning_level"`
			SupportedReasoningLevel []any  `json:"supported_reasoning_levels"`
		} `json:"models"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil || len(payload.Models) == 0 {
		return nil
	}
	seen := map[string]struct{}{}
	out := make([]ModelMeta, 0, len(payload.Models))
	for _, m := range payload.Models {
		if strings.EqualFold(strings.TrimSpace(m.Visibility), "hide") {
			continue
		}
		slug := strings.TrimSpace(m.Slug)
		if slug == "" {
			slug = strings.TrimSpace(m.ID)
		}
		if slug == "" || slug == "codex-auto-review" {
			continue
		}
		if _, dup := seen[slug]; dup {
			continue
		}
		seen[slug] = struct{}{}
		label := strings.TrimSpace(m.DisplayName)
		if label == "" {
			label = strings.TrimSpace(m.Title)
		}
		if label == "" {
			label = slug
		}
		efforts := make([]string, 0, 4)
		for _, lv := range m.SupportedReasoningLevel {
			var eff string
			switch v := lv.(type) {
			case string:
				eff = strings.ToLower(strings.TrimSpace(v))
			case map[string]any:
				if s, ok := v["effort"].(string); ok {
					eff = strings.ToLower(strings.TrimSpace(s))
				}
			}
			if eff != "" {
				efforts = append(efforts, eff)
			}
		}
		if len(efforts) == 0 {
			efforts = []string{"low", "medium", "high"}
		}
		defEff := strings.ToLower(strings.TrimSpace(m.DefaultReasoningLevel))
		if defEff == "" {
			defEff = "medium"
		}
		out = append(out, ModelMeta{
			ID:            slug,
			Label:         label,
			Group:         "Codex",
			Efforts:       efforts,
			DefaultEffort: defEff,
		})
	}
	return out
}

func discoverAgyModels(cfg *config.Config) []ModelMeta {
	bin := cfg.Binaries.Antigravity
	if bin == "" {
		bin = config.DetectBinary("agy")
	}
	if bin == "" {
		return nil
	}
	env := buildProxyEnv(cfg)
	// Never invoke `agy models` when unsigned; otherwise headless agy may pop up a Google OAuth browser page.
	if !CheckAgyAuth(bin, env) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "models")
	cmd.Env = env
	cmd.Stdin = nil
	outBytes, err := cmd.Output()
	if err != nil {
		return nil
	}
	cleaned := ansiEscapeRe.ReplaceAllString(string(outBytes), "\n")
	seen := map[string]struct{}{}
	out := make([]ModelMeta, 0, 12)
	for _, line := range strings.Split(cleaned, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.Contains(line, "Fetching available models") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		slug := strings.TrimSpace(fields[0])
		if !strings.Contains(slug, "-") || !modelSlugRe.MatchString(slug) {
			continue
		}
		if _, dup := seen[slug]; dup {
			continue
		}
		seen[slug] = struct{}{}
		label := slug
		if len(fields) > 1 {
			label = strings.TrimSpace(strings.TrimPrefix(line, slug))
		}
		group := "Antigravity"
		low := strings.ToLower(slug)
		if strings.Contains(low, "claude") {
			group = "Claude (Antigravity)"
		} else if strings.Contains(low, "gemini") {
			group = "Gemini (Antigravity)"
		} else if strings.Contains(low, "gpt") {
			group = "GPT (Antigravity)"
		}
		out = append(out, ModelMeta{
			ID:             slug,
			Label:          label,
			Group:          group,
			Efforts:        []string{},
			EffortEmbedded: true,
		})
	}
	return out
}

// AvailableModels returns the curated fallback structured model catalog for Codex, Claude Code, and Antigravity.
func AvailableModels() map[string][]ModelMeta {
	codexEfforts := []string{"low", "medium", "high", "xhigh", "max"}
	claudeReasoningEfforts := []string{"low", "medium", "high", "max"}
	claudeFastEfforts := []string{"low", "medium", "high"}
	return map[string][]ModelMeta{
		config.EngineCodex: {
			{ID: "gpt-5.4", Label: "GPT-5.4", Group: "Codex", Efforts: codexEfforts, DefaultEffort: "medium"},
			{ID: "gpt-5.3-codex", Label: "GPT-5.3 Codex", Group: "Codex", Efforts: codexEfforts, DefaultEffort: "high"},
			{ID: "o3", Label: "o3", Group: "Codex", Efforts: codexEfforts, DefaultEffort: "medium"},
		},
		config.EngineClaude: {
			{ID: "claude-sonnet-4-6", Label: "Claude Sonnet 4.6", Group: "Claude Code", Efforts: claudeReasoningEfforts, DefaultEffort: "medium"},
			{ID: "claude-opus-4-6", Label: "Claude Opus 4.6", Group: "Claude Code", Efforts: claudeReasoningEfforts, DefaultEffort: "high"},
			{ID: "claude-haiku-4-5", Label: "Claude Haiku 4.5", Group: "Claude Code", Efforts: claudeFastEfforts, DefaultEffort: "low"},
		},
		config.EngineAntigravity: {
			{ID: "gemini-4-neon-high", Label: "Gemini 4 Neon (High)", Group: "Antigravity", Efforts: []string{}, EffortEmbedded: true},
			{ID: "gemini-4-neon-medium", Label: "Gemini 4 Neon (Medium)", Group: "Antigravity", Efforts: []string{}, EffortEmbedded: true},
			{ID: "gemini-4-neon-low", Label: "Gemini 4 Neon (Low)", Group: "Antigravity", Efforts: []string{}, EffortEmbedded: true},
			{ID: "gemini-helium-medium", Label: "Gemini Helium (Medium)", Group: "Antigravity", Efforts: []string{}, EffortEmbedded: true},
			{ID: "gemini-helium-low", Label: "Gemini Helium (Low)", Group: "Antigravity", Efforts: []string{}, EffortEmbedded: true},
		},
	}
}
