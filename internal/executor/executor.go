package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/sandbox"
)

type RunRequest struct {
	BotID         string
	Engine        string // "codex" | "antigravity" | "claude"
	Model         string
	Effort        string
	Fast          bool
	Access        string // "read" | "write" | "casual"
	IsOwner       bool
	WorkDir       string
	WorkRoot      string
	WorktreeKey   string
	Prompt        string
	Images        []string // local image paths passed to multimodal CLIs (e.g. codex --image)
	NativeSession string   // optional native CLI session/thread ID for resume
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

// DirectExecutor invokes native user-installed Agent CLIs (Codex / Claude Code / Antigravity)
// with each CLI's built-in permission/sandbox mode (`read-only`/`plan` vs `workspace-write`/`acceptEdits`),
// inheriting the user's native local environment, skills, MCPs, and memory with zero custom wrapper friction.
type DirectExecutor struct {
	cfg *config.Config
}

func NewDirectExecutor(cfg *config.Config) *DirectExecutor {
	return &DirectExecutor{cfg: cfg}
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

	cliArgs := buildCLIArgs(eng, req)
	var cmd *exec.Cmd
	if !req.IsOwner && runtime.GOOS == "darwin" && len(e.cfg.Policy.PrivacyDenyPaths) > 0 {
		if seBin, err := exec.LookPath("sandbox-exec"); err == nil && seBin != "" {
			profile := BuildPrivacyDenyProfile(e.cfg.Policy.PrivacyDenyPaths)
			sbArgs := append([]string{"-p", profile, realBin}, cliArgs...)
			cmd = exec.CommandContext(runCtx, seBin, sbArgs...)
		}
	}
	if cmd == nil {
		cmd = exec.CommandContext(runCtx, realBin, cliArgs...)
	}
	cmd.Dir = workDir
	cmd.Env = buildProxyEnv(e.cfg)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	res.DurationMs = time.Since(t0).Milliseconds()

	rawOut := strings.TrimSpace(stdout.String())
	rawErr := strings.TrimSpace(stderr.String())
	reply, nativeSID := parseEngineOutput(eng, rawOut)
	if nativeSID == "" {
		nativeSID = req.NativeSession
	}
	res.NativeSession = nativeSID
	if nativeSID != "" {
		res.SessionID = fmt.Sprintf("direct:%s:%s", eng, nativeSID)
	}

	if err != nil {
		if runCtx.Err() == context.DeadlineExceeded {
			res.ErrorText = fmt.Sprintf("执行超时（超过 %ds）", int(req.Timeout.Seconds()))
		} else if reply != "" {
			res.ReplyText = reply
			res.OK = true
		} else {
			errMsg := rawErr
			if errMsg == "" {
				errMsg = rawOut
			}
			if len(errMsg) > 500 {
				errMsg = errMsg[:500]
			}
			res.ErrorText = fmt.Sprintf("%s 执行失败: %v (%s)", eng, err, errMsg)
		}
		return res
	}

	res.OK = true
	res.ReplyText = RedactSecrets(strings.TrimSpace(reply), e.cfg)
	if res.ReplyText == "" {
		res.ReplyText = RedactSecrets(strings.TrimSpace(rawOut), e.cfg)
	}
	return res
}

func (e *DirectExecutor) resolveRunDir(req RunRequest) string {
	bot, _ := e.cfg.BotByID(req.BotID)
	if req.Access == "write" && req.WorktreeKey != "" {
		return filepath.Join(e.cfg.BotWorktreesDir(bot.BotID), sandbox.SanitizeKey(req.WorktreeKey))
	}
	if req.Access == "read" {
		if req.WorkRoot != "" {
			return req.WorkRoot
		}
		if bot.WorkspaceRoot != "" {
			return bot.WorkspaceRoot
		}
	}
	if req.WorkDir != "" {
		return req.WorkDir
	}
	return bot.ConsultProject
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

func buildCLIArgs(eng string, req RunRequest) []string {
	switch eng {
	case config.EngineAntigravity:
		mode := "plan"
		if req.Access == "write" {
			mode = "agent"
		}
		args := []string{
			"--no-server",
			"--mode", mode,
			"--settings", `{"toolPermission":"always-proceed"}`,
			"--output-format", "json",
		}
		if req.Model != "" {
			args = append(args, "--model", req.Model)
		}
		if req.NativeSession != "" {
			args = append(args, "--resume", req.NativeSession)
		}
		args = append(args, "--print", req.Prompt)
		return args

	case config.EngineClaude:
		perm := "plan"
		if req.Access == "write" {
			perm = "acceptEdits"
		}
		args := []string{
			"-p", req.Prompt,
			"--output-format", "json",
			"--permission-mode", perm,
		}
		if req.Model != "" {
			args = append(args, "--model", req.Model)
		}
		if req.NativeSession != "" {
			args = append(args, "--resume", req.NativeSession)
		}
		return args

	default: // codex native sandbox mode (read-only vs workspace-write)
		sbMode := "read-only"
		if req.Access == "write" {
			sbMode = "workspace-write"
		}
		var args []string
		if req.NativeSession != "" {
			args = append(args, "exec", "resume", req.NativeSession, "--json")
		} else {
			args = append(args, "exec", "--json", "--sandbox", sbMode, "--skip-git-repo-check")
		}
		if req.Model != "" {
			args = append(args, "--model", req.Model)
		}
		if req.Effort != "" {
			args = append(args, "-c", fmt.Sprintf("model_reasoning_effort=%q", req.Effort))
		}
		if req.Fast {
			args = append(args, "-c", `service_tier="fast"`)
		}
		for _, img := range req.Images {
			if strings.TrimSpace(img) != "" {
				args = append(args, "--image", img)
			}
		}
		args = append(args, req.Prompt)
		return args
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

// parseEngineOutput parses JSON / JSONL outputs from Codex, Antigravity, and Claude Code CLIs.
func parseEngineOutput(eng, raw string) (reply string, sessionID string) {
	if raw == "" {
		return "", ""
	}
	switch eng {
	case config.EngineAntigravity:
		if obj := extractLastJSONObject(raw); obj != nil {
			if s, ok := obj["session_id"].(string); ok {
				sessionID = s
			}
			if r, ok := obj["response"].(string); ok && strings.TrimSpace(r) != "" {
				return strings.TrimSpace(r), sessionID
			}
			if r, ok := obj["result"].(string); ok && strings.TrimSpace(r) != "" {
				return strings.TrimSpace(r), sessionID
			}
		}
		return raw, ""

	case config.EngineClaude:
		if obj := extractLastJSONObject(raw); obj != nil {
			if s, ok := obj["session_id"].(string); ok {
				sessionID = s
			}
			if r, ok := obj["result"].(string); ok && strings.TrimSpace(r) != "" {
				return strings.TrimSpace(r), sessionID
			}
		}
		return raw, ""

	default: // codex JSONL events
		var lastMsg string
		for _, line := range strings.Split(raw, "\n") {
			line = strings.TrimSpace(line)
			if !strings.HasPrefix(line, "{") {
				continue
			}
			var ev map[string]any
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				continue
			}
			if tid, ok := ev["thread_id"].(string); ok && tid != "" {
				sessionID = tid
			}
			if item, ok := ev["item"].(map[string]any); ok {
				if t, _ := item["type"].(string); t == "agent_message" || t == "message" {
					if txt, ok := item["text"].(string); ok && strings.TrimSpace(txt) != "" {
						lastMsg = strings.TrimSpace(txt)
					}
				}
			}
			if msg, ok := ev["message"].(string); ok && strings.TrimSpace(msg) != "" {
				lastMsg = strings.TrimSpace(msg)
			}
		}
		if lastMsg != "" {
			return lastMsg, sessionID
		}
		return raw, sessionID
	}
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
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "models")
	cmd.Env = buildProxyEnv(cfg)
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
	codexEfforts := []string{"low", "medium", "high", "xhigh"}
	claudeEfforts := []string{"low", "medium", "high"}
	return map[string][]ModelMeta{
		config.EngineCodex: {
			{ID: "gpt-5.4", Label: "GPT-5.4", Group: "Codex", Efforts: codexEfforts, DefaultEffort: "medium"},
			{ID: "gpt-5.3-codex", Label: "GPT-5.3 Codex", Group: "Codex", Efforts: codexEfforts, DefaultEffort: "high"},
			{ID: "o3", Label: "o3", Group: "Codex", Efforts: codexEfforts, DefaultEffort: "medium"},
		},
		config.EngineClaude: {
			{ID: "claude-sonnet-4-6", Label: "Claude Sonnet 4.6", Group: "Claude Code", Efforts: claudeEfforts, DefaultEffort: "medium"},
			{ID: "claude-opus-4-6", Label: "Claude Opus 4.6", Group: "Claude Code", Efforts: claudeEfforts, DefaultEffort: "high"},
			{ID: "claude-haiku-4-5", Label: "Claude Haiku 4.5", Group: "Claude Code", Efforts: claudeEfforts, DefaultEffort: "low"},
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
