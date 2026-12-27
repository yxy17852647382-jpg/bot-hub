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
	"syscall"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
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
	Prompt        string
	Images        []string // local image paths passed to multimodal CLIs (e.g. codex --image)
	NativeSession string   // optional native CLI session/thread ID for resume
	SessionKey    string   // optional isolation scope key for persistent CLI worker pooling (e.g. chat:<id>:casual)
	MaxPoolTurns  int      // optional max turns before rotating a pooled worker (0 = unlimited)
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
	cfg     *config.Config
	agyPool *agyPool
}

func NewDirectExecutor(cfg *config.Config) *DirectExecutor {
	return &DirectExecutor{
		cfg:     cfg,
		agyPool: newAgyPool(cfg),
	}
}

// Close terminates all persistent CLI worker processes owned by this executor.
func (e *DirectExecutor) Close() {
	if e != nil && e.agyPool != nil {
		e.agyPool.CloseAll()
	}
}

// CloseBot terminates all persistent CLI workers belonging to a specific bot.
func (e *DirectExecutor) CloseBot(botID string) {
	if e != nil && e.agyPool != nil {
		e.agyPool.CloseBot(botID)
	}
}

// CloseScopePrefix terminates all persistent CLI workers matching a bot + scope prefix (e.g. on /new).
func (e *DirectExecutor) CloseScopePrefix(botID, prefix string) {
	if e != nil && e.agyPool != nil {
		e.agyPool.CloseScopePrefix(botID, prefix)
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
	proxyEnv := buildProxyEnv(e.cfg)

	if eng == config.EngineAntigravity {
		if !CheckAgyAuth(realBin, proxyEnv) {
			res.ErrorText = "Antigravity CLI (agy) 尚未登录，请先在终端运行 `agy login` 完成授权"
			res.DurationMs = time.Since(t0).Milliseconds()
			return res
		}
		if e.agyPool != nil && (strings.TrimSpace(req.SessionKey) != "" || strings.TrimSpace(req.NativeSession) != "") {
			return e.agyPool.Run(ctx, runCtx, realBin, workDir, req, proxyEnv)
		}
	}

	cliArgs, useStdinPrompt := buildCLIArgs(eng, req, workDir)
	var cmd *exec.Cmd
	if runtime.GOOS == "darwin" {
		var denyRW, denyWrite []string
		blockSecrets := false
		if !req.IsOwner && len(e.cfg.Policy.PrivacyDenyPaths) > 0 {
			denyRW = e.cfg.Policy.PrivacyDenyPaths
			blockSecrets = true
		}
		// Enforce kernel-level workspace read-only protection for non-Codex CLIs (Codex uses native --sandbox read-only).
		if req.Access == "read" && eng != config.EngineCodex {
			if workDir != "" {
				denyWrite = append(denyWrite, workDir)
			}
			if req.WorkRoot != "" && req.WorkRoot != workDir {
				denyWrite = append(denyWrite, req.WorkRoot)
			}
		}
		if len(denyRW) > 0 || len(denyWrite) > 0 || blockSecrets {
			if seBin, err := exec.LookPath("sandbox-exec"); err == nil && seBin != "" {
				profile := BuildSandboxProfile(denyRW, denyWrite, blockSecrets)
				sbArgs := append([]string{"-p", profile, realBin}, cliArgs...)
				cmd = exec.CommandContext(runCtx, seBin, sbArgs...)
			}
		}
	}
	if cmd == nil {
		cmd = exec.CommandContext(runCtx, realBin, cliArgs...)
	}
	cmd.Dir = workDir
	cmd.Env = proxyEnv
	if useStdinPrompt {
		cmd.Stdin = strings.NewReader(req.Prompt)
	} else {
		// Keep stdin disconnected so headless CLIs like `agy --print` never block waiting for stdin EOF.
		cmd.Stdin = nil
	}
	// Run in its own process group so timeout/cancel cleanly terminates child processes without orphans.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		}
		return nil
	}
	cmd.WaitDelay = 3 * time.Second

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil && cmd.Process != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	res.DurationMs = time.Since(t0).Milliseconds()

	rawOut := strings.TrimSpace(stdout.String())
	rawErr := strings.TrimSpace(stderr.String())
	reply, nativeSID, parsedErr := parseEngineOutput(eng, rawOut)
	if nativeSID == "" {
		nativeSID = req.NativeSession
	}
	res.NativeSession = nativeSID
	if nativeSID != "" {
		res.SessionID = fmt.Sprintf("direct:%s:%s", eng, nativeSID)
	}

	if err != nil {
		if ctx.Err() == context.Canceled {
			res.ErrorText = "任务已手动取消"
		} else if runCtx.Err() == context.DeadlineExceeded {
			res.ErrorText = fmt.Sprintf("执行超时（超过 %ds）", int(req.Timeout.Seconds()))
			if partial := RedactSecrets(strings.TrimSpace(reply), e.cfg); partial != "" {
				res.ReplyText = partial + fmt.Sprintf("\n\n[执行超时（超过 %ds），以上为已输出内容]", int(req.Timeout.Seconds()))
			}
		} else {
			errMsg := parsedErr
			if errMsg == "" {
				errMsg = rawErr
			}
			if errMsg == "" {
				errMsg = rawOut
			}
			if len(errMsg) > 600 {
				errMsg = errMsg[:600]
			}
			res.ErrorText = fmt.Sprintf("%s 执行失败: %v (%s)", eng, err, errMsg)
		}
		return res
	}

	if parsedErr != "" && strings.TrimSpace(reply) == "" {
		if len(parsedErr) > 600 {
			parsedErr = parsedErr[:600]
		}
		res.ErrorText = fmt.Sprintf("%s 返回错误: %s", eng, parsedErr)
		return res
	}

	res.OK = true
	res.ReplyText = RedactSecrets(strings.TrimSpace(reply), e.cfg)
	if res.ReplyText == "" {
		res.ReplyText = RedactSecrets(strings.TrimSpace(rawOut), e.cfg)
	}
	return res
}

// IsStaleSessionError reports whether an execution error indicates a missing/expired native CLI session
// that should be retried once with a fresh session.
func IsStaleSessionError(errText string) bool {
	low := strings.ToLower(strings.TrimSpace(errText))
	if low == "" {
		return false
	}
	for _, needle := range []string{
		"thread/resume failed",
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

func buildCLIArgs(eng string, req RunRequest, workDir string) (args []string, useStdinPrompt bool) {
	switch eng {
	case config.EngineAntigravity:
		// Aligned with cc-connect (agent/antigravity/session.go):
		// - Reuse shared CLI server (no --no-server)
		// - Use official --dangerously-skip-permissions (never --mode plan which forces /plan approval)
		// - Scope read/casual tool permissions via --settings; resume via --conversation; pass -p <prompt> last
		args = []string{
			"--dangerously-skip-permissions",
			"--output-format=json",
		}
		switch req.Access {
		case "write":
			// Full tool execution in workspace root
		case "casual":
			args = append(args,
				"--disable-slash-commands",
				"--settings", `{"permissions":{"deny":["write_file(*)","command(*)","mcp(*)"]}}`,
			)
		default: // "read"
			args = append(args,
				"--settings", `{"permissions":{"deny":["write_file(*)","edit_file(*)","replace_file_content(*)","multi_replace_file_content(*)"]}}`,
			)
		}
		if req.Model != "" {
			args = append(args, "--model", req.Model)
		}
		if req.Effort != "" {
			args = append(args, "--effort", req.Effort)
		}
		if req.NativeSession != "" {
			args = append(args, "--conversation", req.NativeSession)
		}
		args = append(args, "-p", req.Prompt)
		return args, false

	case config.EngineClaude:
		// Aligned with cc-connect: never pass --permission-mode plan for headless execution.
		// Use bypassPermissions (falling back to acceptEdits when running as root) plus --disallowedTools for read/casual.
		headlessPerm := "bypassPermissions"
		if os.Geteuid() == 0 {
			headlessPerm = "acceptEdits"
		}
		args = []string{"--output-format", "json"}
		switch req.Access {
		case "write":
			args = append(args, "--permission-mode", headlessPerm)
		case "casual":
			args = append(args, "--permission-mode", "dontAsk", "--disallowedTools", "Bash,Edit,Write,NotebookEdit,WebFetch,WebSearch")
		default: // "read"
			args = append(args, "--permission-mode", headlessPerm, "--disallowedTools", "Edit,Write,NotebookEdit")
		}
		if req.Model != "" {
			args = append(args, "--model", req.Model)
		}
		if req.Effort != "" {
			args = append(args, "--effort", req.Effort)
		}
		if req.NativeSession != "" {
			args = append(args, "--resume", req.NativeSession)
		}
		args = append(args, "-p", req.Prompt)
		return args, false

	default: // codex (aligned with cc-connect buildExecArgs)
		sbMode := "read-only"
		if req.Access == "write" {
			sbMode = "workspace-write"
		}
		isResume := req.NativeSession != ""
		if isResume {
			// codex exec resume rejects --sandbox; pass sandbox_mode via -c instead.
			args = []string{
				"exec", "resume", "--skip-git-repo-check",
				"-c", fmt.Sprintf("sandbox_mode=%q", sbMode),
				"-c", `approval_policy="never"`,
			}
		} else {
			args = []string{
				"exec", "--skip-git-repo-check",
				"--sandbox", sbMode,
				"-c", `approval_policy="never"`,
			}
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
		if isResume {
			args = append(args, req.NativeSession)
			for _, img := range req.Images {
				if strings.TrimSpace(img) != "" {
					args = append(args, "--image", img)
				}
			}
			args = append(args, "--json", "-")
		} else {
			for _, img := range req.Images {
				if strings.TrimSpace(img) != "" {
					args = append(args, "--image", img)
				}
			}
			args = append(args, "--json")
			if workDir != "" {
				args = append(args, "--cd", workDir)
			}
			args = append(args, "-")
		}
		return args, true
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
// It returns structured assistant reply (never raw error JSON), native session ID, and structured error text if any.
func parseEngineOutput(eng, raw string) (reply string, sessionID string, parsedErr string) {
	if raw == "" {
		return "", "", ""
	}
	extractErrField := func(obj map[string]any) string {
		if e, ok := obj["error"].(string); ok && strings.TrimSpace(e) != "" {
			return strings.TrimSpace(e)
		}
		if em, ok := obj["error"].(map[string]any); ok {
			if msg, ok2 := em["message"].(string); ok2 && strings.TrimSpace(msg) != "" {
				return strings.TrimSpace(msg)
			}
		}
		if isErr, ok := obj["is_error"].(bool); ok && isErr {
			if r, ok2 := obj["result"].(string); ok2 && strings.TrimSpace(r) != "" {
				return strings.TrimSpace(r)
			}
			if m, ok2 := obj["message"].(string); ok2 && strings.TrimSpace(m) != "" {
				return strings.TrimSpace(m)
			}
		}
		return ""
	}

	switch eng {
	case config.EngineAntigravity:
		if obj := extractLastJSONObject(raw); obj != nil {
			if s, ok := obj["conversation_id"].(string); ok && s != "" {
				sessionID = s
			} else if s, ok := obj["session_id"].(string); ok {
				sessionID = s
			}
			if e := extractErrField(obj); e != "" {
				return "", sessionID, e
			}
			if r, ok := obj["response"].(string); ok && strings.TrimSpace(r) != "" {
				return strings.TrimSpace(r), sessionID, ""
			}
			if r, ok := obj["result"].(string); ok && strings.TrimSpace(r) != "" {
				return strings.TrimSpace(r), sessionID, ""
			}
		}
		return "", sessionID, ""

	case config.EngineClaude:
		if obj := extractLastJSONObject(raw); obj != nil {
			if s, ok := obj["session_id"].(string); ok {
				sessionID = s
			}
			if e := extractErrField(obj); e != "" {
				return "", sessionID, e
			}
			if r, ok := obj["result"].(string); ok && strings.TrimSpace(r) != "" {
				return strings.TrimSpace(r), sessionID, ""
			}
		}
		return "", sessionID, ""

	default: // codex JSONL events
		var lastMsg string
		var lastErr string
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
			evType, _ := ev["type"].(string)
			if evType == "error" || evType == "turn.failed" {
				if e := extractErrField(ev); e != "" {
					lastErr = e
				} else if m, ok := ev["message"].(string); ok && strings.TrimSpace(m) != "" {
					lastErr = strings.TrimSpace(m)
				}
				continue
			}
			if item, ok := ev["item"].(map[string]any); ok {
				if t, _ := item["type"].(string); t == "agent_message" || t == "message" {
					if txt, ok := item["text"].(string); ok && strings.TrimSpace(txt) != "" {
						lastMsg = strings.TrimSpace(txt)
					}
				}
			}
		}
		return lastMsg, sessionID, lastErr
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
