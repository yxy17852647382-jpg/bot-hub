package executor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

const (
	agyPoolMaxWorkers    = 12
	agyWorkIdleTTL       = 15 * time.Minute
	agyCasualIdleTTL     = 8 * time.Minute
	agyAuthOKCacheTTL    = 60 * time.Second
	agyAuthFailCacheTTL  = 10 * time.Second
	agyReapInterval      = 60 * time.Second
)

var agyAuthCache struct {
	mu      sync.Mutex
	bin     string
	checked time.Time
	ok      bool
}

// CheckAgyAuth verifies that the local Antigravity CLI (`agy`) has valid saved credentials
// via `agy login --status` without ever triggering an interactive browser OAuth popup.
func CheckAgyAuth(bin string, env []string) bool {
	bin = strings.TrimSpace(bin)
	if bin == "" {
		return false
	}
	now := time.Now()
	agyAuthCache.mu.Lock()
	if agyAuthCache.bin == bin && !agyAuthCache.checked.IsZero() {
		ttl := agyAuthFailCacheTTL
		if agyAuthCache.ok {
			ttl = agyAuthOKCacheTTL
		}
		if now.Sub(agyAuthCache.checked) < ttl {
			ok := agyAuthCache.ok
			agyAuthCache.mu.Unlock()
			return ok
		}
	}
	agyAuthCache.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "login", "--status")
	if len(env) > 0 {
		cmd.Env = env
	}
	cmd.Stdin = nil
	ok := cmd.Run() == nil

	agyAuthCache.mu.Lock()
	agyAuthCache.bin = bin
	agyAuthCache.checked = time.Now()
	agyAuthCache.ok = ok
	agyAuthCache.mu.Unlock()
	return ok
}

// InvalidateAgyAuthCache forces the next CheckAgyAuth call to re-probe `agy login --status`.
func InvalidateAgyAuthCache() {
	agyAuthCache.mu.Lock()
	agyAuthCache.checked = time.Time{}
	agyAuthCache.ok = false
	agyAuthCache.mu.Unlock()
}

type cappedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.max <= 0 {
		c.max = 16 * 1024
	}
	if c.buf.Len()+len(p) > c.max {
		keep := c.max / 2
		if c.buf.Len() > keep {
			data := c.buf.Bytes()
			c.buf.Reset()
			c.buf.Write(data[len(data)-keep:])
		}
	}
	return c.buf.Write(p)
}

func (c *cappedBuffer) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

type agyTurnResp struct {
	reply          string
	conversationID string
	errText        string
	eof            bool
}

type agyWorker struct {
	key            string
	botID          string
	scopeKey       string
	cmd            *exec.Cmd
	stdin          io.WriteCloser
	stdout         *bufio.Reader
	stderr         *cappedBuffer
	conversationID string
	turns          int
	maxTurns       int
	idleTTL        time.Duration
	lastUsed       time.Time
	mu             sync.Mutex
	closed         bool
}

func (w *agyWorker) closeProcess() {
	if w.closed {
		return
	}
	w.closed = true
	if w.stdin != nil {
		_ = w.stdin.Close()
	}
	if w.cmd != nil && w.cmd.Process != nil {
		pid := w.cmd.Process.Pid
		_ = syscall.Kill(-pid, syscall.SIGTERM)
		done := make(chan struct{})
		go func() {
			_ = w.cmd.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			_ = syscall.Kill(-pid, syscall.SIGKILL)
			<-done
		}
	}
}

func (w *agyWorker) readUntilResult() agyTurnResp {
	for {
		line, err := w.stdout.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if trimmed != "" && strings.HasPrefix(trimmed, "{") {
			var ev map[string]any
			if json.Unmarshal([]byte(trimmed), &ev) == nil {
				evType, _ := ev["event"].(string)
				if cid, _ := ev["conversation_id"].(string); cid != "" {
					w.conversationID = cid
				}
				switch evType {
				case "init":
					// Session initialized; keep reading for turn result.
				case "result":
					resObj, _ := ev["result"].(map[string]any)
					if resObj == nil {
						resObj = ev
					}
					if cid, _ := resObj["conversation_id"].(string); cid != "" {
						w.conversationID = cid
					}
					status, _ := resObj["status"].(string)
					resp, _ := resObj["response"].(string)
					errMsg, _ := resObj["error"].(string)
					if errMsg == "" && strings.EqualFold(status, "ERROR") {
						errMsg = strings.TrimSpace(resp)
						if errMsg == "" {
							errMsg = "antigravity returned status=ERROR"
						}
					}
					return agyTurnResp{
						reply:          strings.TrimSpace(resp),
						conversationID: w.conversationID,
						errText:        strings.TrimSpace(errMsg),
					}
				case "error":
					errMsg, _ := ev["error"].(string)
					if errMsg == "" {
						if eo, ok := ev["error"].(map[string]any); ok {
							errMsg, _ = eo["message"].(string)
						}
					}
					if errMsg == "" {
						errMsg = strings.TrimSpace(trimmed)
					}
					return agyTurnResp{
						conversationID: w.conversationID,
						errText:        strings.TrimSpace(errMsg),
						eof:            true,
					}
				}
			}
		}
		if err != nil {
			errMsg := strings.TrimSpace(w.stderr.String())
			if errMsg == "" && err != io.EOF {
				errMsg = err.Error()
			}
			return agyTurnResp{
				conversationID: w.conversationID,
				errText:        errMsg,
				eof:            true,
			}
		}
	}
}

type agyPool struct {
	cfg     *config.Config
	mu      sync.Mutex
	workers map[string]*agyWorker
	stopCh  chan struct{}
	stopped bool
}

func newAgyPool(cfg *config.Config) *agyPool {
	p := &agyPool{
		cfg:     cfg,
		workers: make(map[string]*agyWorker),
		stopCh:  make(chan struct{}),
	}
	go p.reapLoop()
	return p
}

func (p *agyPool) reapLoop() {
	ticker := time.NewTicker(agyReapInterval)
	defer ticker.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			p.reapIdle()
		}
	}
}

func (p *agyPool) reapIdle() {
	now := time.Now()
	var stale []*agyWorker
	p.mu.Lock()
	for k, w := range p.workers {
		if w.mu.TryLock() {
			idle := now.Sub(w.lastUsed)
			if w.closed || idle > w.idleTTL {
				delete(p.workers, k)
				stale = append(stale, w)
			} else {
				w.mu.Unlock()
			}
		}
	}
	p.mu.Unlock()
	for _, w := range stale {
		w.closeProcess()
		w.mu.Unlock()
	}
}

func (p *agyPool) CloseAll() {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	p.stopped = true
	close(p.stopCh)
	all := make([]*agyWorker, 0, len(p.workers))
	for k, w := range p.workers {
		all = append(all, w)
		delete(p.workers, k)
	}
	p.mu.Unlock()
	for _, w := range all {
		w.mu.Lock()
		w.closeProcess()
		w.mu.Unlock()
	}
}

func (p *agyPool) CloseBot(botID string) {
	id := config.SanitizeBotID(botID)
	var victims []*agyWorker
	p.mu.Lock()
	for k, w := range p.workers {
		if w.botID == id {
			victims = append(victims, w)
			delete(p.workers, k)
		}
	}
	p.mu.Unlock()
	for _, w := range victims {
		w.mu.Lock()
		w.closeProcess()
		w.mu.Unlock()
	}
}

func (p *agyPool) CloseScopePrefix(botID, prefix string) {
	id := config.SanitizeBotID(botID)
	var victims []*agyWorker
	p.mu.Lock()
	for k, w := range p.workers {
		if w.botID == id && strings.HasPrefix(w.scopeKey, prefix) {
			victims = append(victims, w)
			delete(p.workers, k)
		}
	}
	p.mu.Unlock()
	for _, w := range victims {
		w.mu.Lock()
		w.closeProcess()
		w.mu.Unlock()
	}
}

func buildAgyPoolKey(botID, scopeKey, workDir string, req RunRequest) string {
	return strings.Join([]string{
		config.SanitizeBotID(botID),
		scopeKey,
		req.Access,
		fmt.Sprintf("owner=%t", req.IsOwner),
		workDir,
		req.WorkRoot,
		req.Model,
		req.Effort,
	}, "|")
}

func buildAgyStreamArgs(req RunRequest, nativeSID string) []string {
	args := []string{
		"--dangerously-skip-permissions",
		"--input-format=stream-json",
		"--output-format=stream-json",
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
	if nativeSID != "" {
		args = append(args, "--conversation", nativeSID)
	}
	return args
}

func (p *agyPool) spawnWorker(key, scopeKey, realBin, workDir string, req RunRequest, env []string, nativeSID string) (*agyWorker, error) {
	cliArgs := buildAgyStreamArgs(req, nativeSID)
	var cmd *exec.Cmd
	if runtime.GOOS == "darwin" {
		var denyRW, denyWrite []string
		blockSecrets := false
		if !req.IsOwner && len(p.cfg.Policy.PrivacyDenyPaths) > 0 {
			denyRW = p.cfg.Policy.PrivacyDenyPaths
			blockSecrets = true
		}
		if req.Access == "read" {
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
				cmd = exec.Command(seBin, sbArgs...)
			}
		}
	}
	if cmd == nil {
		cmd = exec.Command(realBin, cliArgs...)
	}
	cmd.Dir = workDir
	cmd.Env = env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}
	stderrBuf := &cappedBuffer{max: 16 * 1024}
	cmd.Stderr = stderrBuf

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		return nil, err
	}

	ttl := agyWorkIdleTTL
	if req.Access == "casual" {
		ttl = agyCasualIdleTTL
	}
	return &agyWorker{
		key:            key,
		botID:          config.SanitizeBotID(req.BotID),
		scopeKey:       scopeKey,
		cmd:            cmd,
		stdin:          stdin,
		stdout:         bufio.NewReaderSize(stdoutPipe, 64*1024),
		stderr:         stderrBuf,
		conversationID: nativeSID,
		maxTurns:       req.MaxPoolTurns,
		idleTTL:        ttl,
		lastUsed:       time.Now(),
	}, nil
}

func (p *agyPool) acquire(key, scopeKey, realBin, workDir string, req RunRequest, env []string) (*agyWorker, bool, error) {
	p.mu.Lock()
	if w, ok := p.workers[key]; ok {
		p.mu.Unlock()
		w.mu.Lock()
		needReplace := w.closed ||
			(w.maxTurns > 0 && w.turns >= w.maxTurns) ||
			(req.NativeSession != "" && w.conversationID != "" && w.conversationID != req.NativeSession)
		if !needReplace {
			w.lastUsed = time.Now()
			return w, true, nil
		}
		w.closeProcess()
		w.mu.Unlock()
		p.evict(key, w)
	} else {
		p.mu.Unlock()
	}

	// Evict oldest idle worker if pool reached capacity.
	p.evictLRUIfFull()

	w, err := p.spawnWorker(key, scopeKey, realBin, workDir, req, env, req.NativeSession)
	if err != nil {
		return nil, false, err
	}
	w.mu.Lock()
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		w.closeProcess()
		w.mu.Unlock()
		return nil, false, fmt.Errorf("executor pool closed")
	}
	if prev, exists := p.workers[key]; exists {
		delete(p.workers, key)
		go func(old *agyWorker) {
			old.mu.Lock()
			old.closeProcess()
			old.mu.Unlock()
		}(prev)
	}
	p.workers[key] = w
	p.mu.Unlock()
	return w, false, nil
}

func (p *agyPool) evict(key string, target *agyWorker) {
	p.mu.Lock()
	if cur, ok := p.workers[key]; ok && cur == target {
		delete(p.workers, key)
	}
	p.mu.Unlock()
}

func (p *agyPool) evictLRUIfFull() {
	p.mu.Lock()
	if len(p.workers) < agyPoolMaxWorkers {
		p.mu.Unlock()
		return
	}
	var oldestKey string
	var oldest *agyWorker
	for k, w := range p.workers {
		if w.mu.TryLock() {
			if oldest == nil || w.lastUsed.Before(oldest.lastUsed) {
				if oldest != nil {
					oldest.mu.Unlock()
				}
				oldest = w
				oldestKey = k
			} else {
				w.mu.Unlock()
			}
		}
	}
	if oldest != nil {
		delete(p.workers, oldestKey)
	}
	p.mu.Unlock()
	if oldest != nil {
		oldest.closeProcess()
		oldest.mu.Unlock()
	}
}

func (p *agyPool) Run(ctx context.Context, runCtx context.Context, realBin, workDir string, req RunRequest, env []string) RunResult {
	t0 := time.Now()
	res := RunResult{
		Engine: config.EngineAntigravity,
		Model:  req.Model,
	}
	scopeKey := strings.TrimSpace(req.SessionKey)
	if scopeKey == "" && req.NativeSession != "" {
		scopeKey = "sid:" + req.NativeSession
	}
	key := buildAgyPoolKey(req.BotID, scopeKey, workDir, req)

	// Allow at most 1 transparent respawn if a previously warmed worker died between turns.
	for attempt := 0; attempt < 2; attempt++ {
		w, reused, err := p.acquire(key, scopeKey, realBin, workDir, req, env)
		if err != nil {
			res.ErrorText = fmt.Sprintf("antigravity 启动失败: %v", err)
			res.DurationMs = time.Since(t0).Milliseconds()
			return res
		}

		payload, _ := json.Marshal(map[string]any{
			"event": "user",
			"message": map[string]any{
				"content": req.Prompt,
			},
		})
		payload = append(payload, '\n')

		_, writeErr := w.stdin.Write(payload)
		if writeErr != nil {
			w.closeProcess()
			w.mu.Unlock()
			p.evict(key, w)
			if reused && attempt == 0 && runCtx.Err() == nil {
				continue
			}
			res.ErrorText = fmt.Sprintf("antigravity 发送消息失败: %v", writeErr)
			res.DurationMs = time.Since(t0).Milliseconds()
			return res
		}

		ch := make(chan agyTurnResp, 1)
		go func() {
			ch <- w.readUntilResult()
		}()

		var turn agyTurnResp
		select {
		case turn = <-ch:
		case <-runCtx.Done():
			w.closeProcess()
			w.mu.Unlock()
			p.evict(key, w)
			res.DurationMs = time.Since(t0).Milliseconds()
			if ctx.Err() == context.Canceled {
				res.ErrorText = "任务已手动取消"
			} else {
				res.ErrorText = fmt.Sprintf("执行超时（超过 %ds）", int(req.Timeout.Seconds()))
			}
			return res
		}

		if turn.eof {
			w.closeProcess()
			w.mu.Unlock()
			p.evict(key, w)
			if reused && attempt == 0 && runCtx.Err() == nil {
				continue
			}
			errMsg := turn.errText
			if errMsg == "" {
				errMsg = "antigravity 进程提前退出"
			}
			if looksLikeAgyAuthError(errMsg) {
				InvalidateAgyAuthCache()
			}
			if len(errMsg) > 600 {
				errMsg = errMsg[:600]
			}
			res.ErrorText = fmt.Sprintf("antigravity 执行失败: %s", errMsg)
			res.DurationMs = time.Since(t0).Milliseconds()
			return res
		}

		w.turns++
		w.lastUsed = time.Now()
		cid := turn.conversationID
		if cid == "" {
			cid = req.NativeSession
		}
		reachedCap := w.maxTurns > 0 && w.turns >= w.maxTurns
		if reachedCap {
			w.closeProcess()
		}
		w.mu.Unlock()
		if reachedCap {
			p.evict(key, w)
		}

		res.DurationMs = time.Since(t0).Milliseconds()
		res.NativeSession = cid
		if cid != "" {
			res.SessionID = fmt.Sprintf("direct:%s:%s", config.EngineAntigravity, cid)
		}
		if turn.errText != "" && turn.reply == "" {
			if looksLikeAgyAuthError(turn.errText) {
				InvalidateAgyAuthCache()
			}
			errMsg := turn.errText
			if len(errMsg) > 600 {
				errMsg = errMsg[:600]
			}
			res.ErrorText = fmt.Sprintf("antigravity 返回错误: %s", errMsg)
			return res
		}
		res.ReplyText = RedactSecrets(turn.reply, p.cfg)
		res.OK = true
		return res
	}

	res.DurationMs = time.Since(t0).Milliseconds()
	res.ErrorText = "antigravity 会话重建失败"
	return res
}

func looksLikeAgyAuthError(msg string) bool {
	low := strings.ToLower(msg)
	return strings.Contains(low, "not logged in") ||
		strings.Contains(low, "unauthenticated") ||
		strings.Contains(low, "sign in") ||
		strings.Contains(low, "oauth")
}
