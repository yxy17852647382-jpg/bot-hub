package executor

import (
	"context"
	"encoding/json"
	"fmt"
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
	OnAnswer       func(string)
	MainSession    bool // 仅持有明确绑定的主会话可以恢复受限咨询进程
	OnSteer        func(Steer)
	RoleKey        string
	Restricted     bool // 主模型与外部会话禁用工具
	BotID          string
	ChatID         string // optional originating chat_id injected as BOT_HUB_CHAT_ID
	ChatType       string // optional originating chat_type ("p2p" | "group") injected as BOT_HUB_CHAT_TYPE
	Engine         string // "codex" | "antigravity" | "claude"
	Model          string
	Effort         string
	Fast           bool
	Access         string // "read" | "write" | "consult"
	IsOwner        bool
	WorkDir        string
	WorkRoot       string
	Prompt         string
	Images         []string     // local image paths passed to multimodal CLIs
	NativeSession  string       // optional native CLI session/thread ID for resume
	SessionKey     string       // isolation scope key for persistent session pooling (e.g. chat:<id>:casual)
	MaxPoolTurns   int          // optional max turns before rotating a persistent session (0 = unlimited)
	Stateless      bool         // true for zero-history single-turn calls (intent router, personal draft, one-off cron)
	PersistSession bool         // 同一身份、事项与权限边界下的原生会话落盘和恢复
	AutoReplenish  bool         // when Stateless on single-session CLIs (AGY/Claude), warm next standby immediately on claim
	OnProgress     func(string) // 真实工具阶段回调（仅传 "tool_start" / "tool_done" 等简短安全码）
	Timeout        time.Duration
}

type RunResult struct {
	ResumeRejected bool   `json:"-"`
	OK             bool   `json:"ok"`
	Engine         string `json:"engine"`
	Model          string `json:"model"`
	SessionID      string `json:"session_id"`
	NativeSession  string `json:"native_session"`
	ReplyText      string `json:"reply_text"`
	ErrorText      string `json:"error_text"`
	DurationMs     int64  `json:"duration_ms"`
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
		e.sessions.closeScope(botID, prefix, false)
	}
}

// 只关闭完全匹配的会话，避免把编号前缀相同的其他话题一起关闭。
func (e *DirectExecutor) CloseScope(botID, scope string) {
	if e != nil && e.sessions != nil {
		e.sessions.closeScope(botID, scope, true)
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

// 为主模型和普通答复预热空闲进程，不注入任何会话内容。
func (e *DirectExecutor) PrewarmBot(ctx context.Context, bot config.BotConfig) {
	if e == nil || e.sessions == nil || !bot.IsEnabled() {
		return
	}
	env := conversationEnv(buildProxyEnv(e.cfg))

	warmLane := func(engine, model, effort string, fast bool, maxTurns int, restricted bool) {
		roleKey := ""
		if !restricted {
			roleKey = bot.RoleKey()
		}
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
			Access:   "consult",
			IsOwner:  false,
			WorkRoot: bot.WorkspaceRoot,
		}
		workDir := e.resolveRunDir(req)
		_ = os.MkdirAll(workDir, 0o700)
		e.sessions.Prewarm(ctx, SessionSpec{
			RoleKey:    roleKey,
			Restricted: restricted,
			BotID:      bot.BotID,
			Engine:     eng,
			Binary:     bin,
			Model:      model,
			Effort:     effort,
			Fast:       fast,
			Access:     "consult",
			IsOwner:    false,
			WorkDir:    workDir,
			WorkRoot:   bot.WorkspaceRoot,
			Ephemeral:  !restricted,
			Env:        env,
			MaxTurns:   maxTurns,
			IdleTTL:    defaultConsultIdleTTL,
		})
	}

	warmLane(bot.RouterAgent, bot.RouterModel, bot.RouterEffort, bot.RouterFast, 12, true)
	warmLane(bot.ReadAgent, bot.ReadModel, bot.ReadEffort, bot.ReadFast, 20, false)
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
	proxyEnv := buildProxyEnv(e.cfg)
	if (req.Access == "consult" && !req.IsOwner) || req.Restricted {
		proxyEnv = conversationEnv(proxyEnv)
		if workRoot != "" {
			if rel, err := filepath.Rel(workRoot, workDir); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				res.ErrorText = "请将日常咨询目录与工作目录分开"
				return res
			}
		}
	} else {
		proxyEnv = appendHostEnv(proxyEnv, e.cfg, req)
	}

	if eng == config.EngineAntigravity && !checkAgyAuthCtx(runCtx, realBin, proxyEnv) {
		res.ErrorText = "Antigravity CLI (agy) 尚未登录，请先在终端运行 `agy login` 完成授权"
		res.DurationMs = time.Since(t0).Milliseconds()
		return res
	}

	// 只接收来自已核对作用域的明确会话 ID，禁止使用 CLI 最近会话。
	allowPersist := canPersistNativeSession(req)
	nativeSID := ""
	if allowPersist {
		nativeSID = strings.TrimSpace(req.NativeSession)
		if !ValidSessionID(nativeSID) {
			nativeSID = ""
		}
	}
	ephemeral := !allowPersist
	idleTTL := defaultWorkIdleTTL
	if req.Access == "consult" || req.Stateless {
		idleTTL = defaultConsultIdleTTL
	}
	spec := SessionSpec{
		RoleKey:       req.RoleKey,
		Restricted:    req.Restricted,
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
		NativeSession: nativeSID,
		Ephemeral:     ephemeral,
		Stateless:     req.Stateless,
		AutoReplenish: req.AutoReplenish,
		Env:           proxyEnv,
		MaxTurns:      req.MaxPoolTurns,
		IdleTTL:       idleTTL,
	}
	in := TurnInput{
		OnSteer:    req.OnSteer,
		Prompt:     req.Prompt,
		Images:     req.Images,
		Model:      req.Model,
		Effort:     req.Effort,
		Fast:       req.Fast,
		OnProgress: req.OnProgress,
	}
	if req.OnAnswer != nil && !req.MainSession {
		in.Prompt += "\n如果输出最终正文，请仅在最终正文最前面写一次 " + answerMarker + "，紧接可交付内容。进度、推理、工具结果和内部草稿不得带此标记。"
		in.OnText = e.preview(runCtx, req.OnAnswer)
	}
	res = e.sessions.Run(ctx, runCtx, spec, in)
	if req.OnAnswer != nil {
		res.ReplyText = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(res.ReplyText), answerMarker))
	}
	if res.ErrorText != "" {
		res.ErrorText = RedactSecrets(res.ErrorText, e.cfg)
	}
	return res
}

// ValidSessionID 只接受明确的原生会话编号。
func ValidSessionID(id string) bool {
	if id == "" || len(id) > 256 || strings.HasPrefix(id, "-") || strings.EqualFold(id, "continue") {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("_-.:", c)) {
			return false
		}
	}
	return true
}

// canPersistNativeSession 严格限定允许原生会话持久化与原生 ID 恢复的唯一条件。
func canPersistNativeSession(req RunRequest) bool {
	if !req.PersistSession || req.Stateless || strings.TrimSpace(req.SessionKey) == "" {
		return false
	}
	if req.Restricted {
		return req.MainSession && req.Access == "consult" && !req.IsOwner
	}
	return req.Access == "read" || req.Access == "write" && req.IsOwner
}

// HasLiveWorkSession reports whether an active, reusable in-memory session is currently alive
// for the exact RunRequest boundary (engine/bot/scope/access/owner/dir/model/effort/fast/ephemeral).
func (e *DirectExecutor) HasLiveWorkSession(req RunRequest) bool {
	if e == nil || e.sessions == nil || req.Stateless || strings.TrimSpace(req.SessionKey) == "" {
		return false
	}
	eng := config.NormalizeEngine(req.Engine, config.EngineCodex)
	workDir := e.resolveRunDir(req)
	workRoot := strings.TrimSpace(req.WorkRoot)
	if workRoot == "" {
		if bot, ok := e.cfg.BotByID(req.BotID); ok {
			workRoot = strings.TrimSpace(bot.WorkspaceRoot)
		}
	}
	allowPersist := canPersistNativeSession(req)
	nativeSID := ""
	if allowPersist {
		nativeSID = strings.TrimSpace(req.NativeSession)
		if !ValidSessionID(nativeSID) {
			nativeSID = ""
		}
	}
	return e.sessions.HasLiveSession(SessionSpec{
		RoleKey:       req.RoleKey,
		Restricted:    req.Restricted,
		BotID:         req.BotID,
		ScopeKey:      strings.TrimSpace(req.SessionKey),
		Engine:        eng,
		Model:         req.Model,
		Effort:        req.Effort,
		Fast:          req.Fast,
		Access:        req.Access,
		IsOwner:       req.IsOwner,
		WorkDir:       workDir,
		WorkRoot:      workRoot,
		NativeSession: nativeSID,
		Ephemeral:     !allowPersist,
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
		"resumed a different",
		"returned empty thread id",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

func (e *DirectExecutor) resolveRunDir(req RunRequest) string {
	bot, ok := e.cfg.BotByID(req.BotID)
	if !req.Restricted && (req.Access == "read" || req.Access == "write") {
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
	return e.cfg.ServiceSnapshot().DefaultWorkspace
}

func (e *DirectExecutor) resolveBinary(eng string) string {
	bins := e.cfg.BinariesSnapshot()
	switch eng {
	case config.EngineAntigravity:
		if bins.Antigravity != "" {
			return bins.Antigravity
		}
		return config.DetectBinary("agy")
	case config.EngineClaude:
		if bins.Claude != "" {
			return bins.Claude
		}
		return config.DetectBinary("claude")
	default:
		if bins.Codex != "" {
			return bins.Codex
		}
		return config.DetectBinary("codex")
	}
}

// 普通对话不注入工作区和宿主控制变量，保留 CLI 登录及网络环境。
func conversationEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, v := range env {
		key, _, _ := strings.Cut(v, "=")
		if strings.HasPrefix(key, "BOT_HUB_") || strings.HasPrefix(key, "GIT_") || key == "PWD" || key == "OLDPWD" {
			continue
		}
		out = append(out, v)
	}
	return out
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
	var px config.ProxyConfig
	if cfg != nil {
		px = cfg.ProxySnapshot()
	}
	httpPx := strings.TrimSpace(px.HTTPProxy)
	httpsPx := strings.TrimSpace(px.HTTPSProxy)
	effPx, _, effNoPx := config.ResolveEffectiveProxy(cfg)
	if httpPx == "" && httpsPx == "" && effPx != "" {
		httpPx = effPx
		httpsPx = effPx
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
	if effNoPx != "" {
		setKV("NO_PROXY", effNoPx)
		setKV("no_proxy", effNoPx)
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
		setKV("BOT_HUB_URL", cfg.LocalBaseURL())
	}
	if exe, err := os.Executable(); err == nil && exe != "" {
		if resolved, rErr := filepath.EvalSymlinks(exe); rErr == nil && resolved != "" {
			exe = resolved
		}
		setKV("BOT_HUB_BIN", exe)
	}
	return out
}

// ExtractLastJSONObject 从原生 CLI 的输出中提取最后一个 JSON 对象。
func ExtractLastJSONObject(raw string) map[string]any {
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
	bin := cfg.BinariesSnapshot().Antigravity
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

const answerMarker = "[[FINAL_ANSWER]]"

// 参考 CC core/streaming.go 的累计正文。只放行终稿事件，保留尾部，避免跨分片的密钥提前传出。
func (e *DirectExecutor) preview(ctx context.Context, send func(string)) func(string) {
	var text strings.Builder
	last := 0
	return func(part string) {
		if part == "" {
			text.Reset()
			last = 0
			return
		}
		if ctx.Err() != nil || text.Len() > 16000 {
			return
		}
		text.WriteString(part)
		if text.Len()-last < 48 {
			return
		}
		last = text.Len()
		body, ok := strings.CutPrefix(strings.TrimSpace(text.String()), answerMarker)
		if !ok {
			return
		}
		body = strings.TrimSpace(body)
		if strings.HasPrefix(body, "{") || strings.Contains(body, "<at ") || strings.Contains(body, "-----BEGIN ") {
			return
		}
		safe := RedactSecrets(body, e.cfg)
		if safe != body {
			return
		}
		rs := []rune(safe)
		if len(rs) < 128 {
			return
		}
		end := min(len(rs)-96, 2000)
		for end > 24 && !strings.ContainsRune("。？！\n.?! ", rs[end-1]) {
			end--
		}
		if end <= 24 {
			return
		}
		send(string(rs[:end]) + "…")
	}
}
