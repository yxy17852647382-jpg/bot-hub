package tunnel

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

var (
	quickTunnelURLRe  = regexp.MustCompile(`https://[a-zA-Z0-9-]+\.trycloudflare\.com`)
	metricsServerRe   = regexp.MustCompile(`127\.0\.0\.1:\d+/metrics`)
	releaseTagSafeRe  = regexp.MustCompile(`^[0-9A-Za-z._-]+$`)
	sha256DigestHexRe = regexp.MustCompile(`(?i)sha256:([0-9a-f]{64})`)
)

type Status struct {
	Enabled    bool   `json:"enabled"`
	Mode       string `json:"mode"`  // "quick" | "token"
	State      string `json:"state"` // "stopped" | "installing" | "starting" | "connected" | "error"
	PublicURL  string `json:"public_url"`
	BinaryPath string `json:"binary_path,omitempty"`
	Installed  bool   `json:"installed"`
	LastError  string `json:"last_error,omitempty"`
	RetryAt    int64  `json:"retry_at,omitempty"`
	UpdatedAt  int64  `json:"updated_at"`
}

type runSpec struct {
	enabled   bool
	mode      string
	token     string // empty in quick mode so unrelated token edits never restart quick tunnels
	localAddr string
}

type Manager struct {
	cfg          *config.Config
	onChange     func(Status)
	onQuickReady func(ctx context.Context, publicURL string)

	mu           sync.Mutex
	baseCtx      context.Context
	stopped      bool
	gen          uint64
	workerCancel context.CancelFunc
	workerDone   chan struct{}
	activeSpec   runSpec
	state        string
	activeURL    string
	activeBin    string
	lastErr      string
	updatedAt    int64

	handler        http.Handler
	instance       string
	check          chan chan bool
	rateLimitHits  int
	rateLimitUntil time.Time

	binCheckMu   sync.Mutex
	verifiedBins map[string]int64 // binPath -> modTimeUnixNano (only successful checks are cached)
}

func NewManager(cfg *config.Config, onChange func(Status), onQuickReady func(context.Context, string)) *Manager {
	return &Manager{
		cfg:          cfg,
		onChange:     onChange,
		onQuickReady: onQuickReady,
		baseCtx:      context.Background(),
		stopped:      true,
		state:        "stopped",
		instance:     rand.Text(),
		check:        make(chan chan bool),
		updatedAt:    time.Now().Unix(),
		verifiedBins: make(map[string]int64),
	}
}

func managedBinaryPath(cfg *config.Config) string {
	if cfg != nil {
		return filepath.Join(cfg.ManagedBinDir(), "cloudflared")
	}
	return filepath.Join(config.DefaultBotHubRoot(), "bin", "cloudflared")
}

// DetectBinary locates an executable cloudflared binary without executing it (fast status snapshot).
func DetectBinary(cfg *config.Config) string {
	if cfg != nil {
		bins := cfg.BinariesSnapshot()
		if custom := strings.TrimSpace(bins.Cloudflared); custom != "" {
			p := config.ExpandPath(custom)
			if config.IsExecutableFile(p) {
				return p
			}
			return ""
		}
	}
	if sys := config.DetectBinary("cloudflared"); sys != "" {
		return sys
	}
	mp := managedBinaryPath(cfg)
	if config.IsExecutableFile(mp) {
		return mp
	}
	return ""
}

func (m *Manager) verifyBinaryRunnable(ctx context.Context, binPath string) error {
	st, err := os.Stat(binPath)
	if err != nil {
		return err
	}
	if st.IsDir() || st.Mode().Perm()&0o111 == 0 {
		return fmt.Errorf("文件无可执行权限: %s", binPath)
	}
	mtime := st.ModTime().UnixNano()

	m.binCheckMu.Lock()
	if prevMtime, ok := m.verifiedBins[binPath]; ok && prevMtime == mtime {
		m.binCheckMu.Unlock()
		return nil
	}
	m.binCheckMu.Unlock()

	vCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	out, runErr := exec.CommandContext(vCtx, binPath, "--version").CombinedOutput()
	if runErr != nil {
		msg := strings.TrimSpace(string(out))
		if msg == "" {
			msg = runErr.Error()
		}
		return fmt.Errorf("cloudflared 无法运行 (%s): %s", binPath, msg)
	}

	m.binCheckMu.Lock()
	m.verifiedBins[binPath] = mtime
	m.binCheckMu.Unlock()
	return nil
}

func (m *Manager) Start(ctx context.Context) {
	m.mu.Lock()
	if ctx != nil {
		m.baseCtx = ctx
	}
	m.loadCooldownLocked()
	m.stopped = false
	m.mu.Unlock()
	cc := m.cfg.ConsoleSnapshot()
	if !cc.TunnelEnabled || cc.TunnelMode == "token" {
		if err := StopQuickConnector(m.cfg); err != nil {
			log.Printf("[tunnel] 清理旧隧道失败: %v", err)
		}
	}
	m.Sync()
}

func (m *Manager) Stop() {
	m.mu.Lock()
	m.stopped = true
	m.gen++
	cancel := m.workerCancel
	done := m.workerDone
	m.workerCancel = nil
	// Retain m.workerDone until process exits so any subsequent worker chains cleanly behind it.
	m.activeSpec = runSpec{}
	m.state = "stopped"
	m.activeURL = ""
	m.lastErr = ""
	m.updatedAt = time.Now().Unix()
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-time.After(4 * time.Second):
		}
	}
}

func (m *Manager) Snapshot() Status {
	cc := m.cfg.ConsoleSnapshot()
	m.mu.Lock()
	st := m.state
	pubURL := m.activeURL
	bin := m.activeBin
	lastErr := m.lastErr
	upd := m.updatedAt
	var retryAt int64
	if cc.TunnelMode != "token" && cc.TunnelEnabled && st != "connected" && time.Now().Before(m.rateLimitUntil) {
		st = "error"
		retryAt = m.rateLimitUntil.Unix()
		lastErr = rateLimitMessage(m.rateLimitUntil)
	}
	m.mu.Unlock()

	if bin == "" {
		bin = DetectBinary(m.cfg)
	}
	mode := cc.TunnelMode
	if mode != "token" {
		mode = "quick"
	}
	if mode == "token" && cc.TunnelEnabled && st == "connected" && pubURL == "" {
		pubURL = strings.TrimSpace(cc.TunnelPublicURL)
	}
	return Status{
		Enabled:    cc.TunnelEnabled,
		Mode:       mode,
		State:      st,
		PublicURL:  pubURL,
		BinaryPath: bin,
		Installed:  bin != "",
		LastError:  lastErr,
		UpdatedAt:  upd,
		RetryAt:    retryAt,
	}
}

func (m *Manager) emitChange() {
	if m.onChange != nil {
		m.onChange(m.Snapshot())
	}
}

func (m *Manager) parseRetryAfter(raw string, now time.Time) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.Atoi(raw); err == nil {
		if secs <= 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(raw); err == nil {
		if d := t.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}

func (m *Manager) recordQuickRateLimit(retryAfterHeader string) time.Duration {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rateLimitHits++
	var wait time.Duration
	switch {
	case m.rateLimitHits == 1:
		wait = 20 * time.Second
	case m.rateLimitHits == 2:
		wait = 40 * time.Second
	default:
		wait = 60 * time.Second
	}
	if headerWait := m.parseRetryAfter(retryAfterHeader, now); headerWait > wait {
		wait = headerWait
	}
	until := now.Add(wait)
	if until.After(m.rateLimitUntil) {
		m.rateLimitUntil = until
		m.saveCooldownLocked()
	}
	return time.Until(m.rateLimitUntil)
}

func (m *Manager) clearRateLimit() {
	m.mu.Lock()
	if m.rateLimitHits != 0 || !m.rateLimitUntil.IsZero() {
		_ = os.Remove(m.cooldownPath())
	}
	m.rateLimitHits = 0
	m.rateLimitUntil = time.Time{}
	m.mu.Unlock()
}

func (m *Manager) remainingQuickRateLimit() time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rateLimitUntil.IsZero() {
		return 0
	}
	rem := time.Until(m.rateLimitUntil)
	if rem <= 0 {
		return 0
	}
	return rem
}

func (m *Manager) Sync() {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return
	}
	cc := m.cfg.ConsoleSnapshot()
	mode := cc.TunnelMode
	if mode != "token" {
		mode = "quick"
	}
	tok := ""
	if mode == "token" {
		tok = strings.TrimSpace(cc.TunnelToken)
	}
	desired := runSpec{
		enabled:   cc.TunnelEnabled,
		mode:      mode,
		token:     tok,
		localAddr: cc.LocalHostPort(),
	}

	if !desired.enabled {
		if m.workerCancel == nil && m.state == "stopped" {
			m.mu.Unlock()
			return
		}
		m.gen++
		cancel := m.workerCancel
		done := m.workerDone
		m.workerCancel = nil
		// Keep m.workerDone reference so an immediate re-enable strictly waits for this worker to exit.
		m.activeSpec = runSpec{}
		m.state = "stopped"
		m.activeURL = ""
		m.lastErr = ""
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

		if cancel != nil {
			cancel()
		}
		if done != nil {
			select {
			case <-done:
			case <-time.After(4 * time.Second):
			}
		}
		m.emitChange()
		return
	}

	if desired.mode == "token" && desired.token == "" {
		m.gen++
		cancel := m.workerCancel
		done := m.workerDone
		m.workerCancel = nil
		m.activeSpec = runSpec{}
		m.state = "error"
		m.activeURL = ""
		m.lastErr = "固定域名模式需填写 Cloudflare Tunnel Token"
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

		if cancel != nil {
			cancel()
		}
		if done != nil {
			select {
			case <-done:
			case <-time.After(4 * time.Second):
			}
		}
		m.emitChange()
		return
	}

	// Keep running worker untouched when effective runtime spec did not change.
	if m.workerCancel != nil && m.activeSpec == desired {
		if desired.mode == "token" && m.state == "connected" {
			m.activeURL = strings.TrimSpace(cc.TunnelPublicURL)
			m.updatedAt = time.Now().Unix()
		}
		m.mu.Unlock()
		m.emitChange()
		return
	}
	m.spawnWorkerLocked(desired)
}

// TryReconnect performs a state-checked runtime reconnect without touching persisted config or tearing down healthy tunnels.
func (m *Manager) TryReconnect() (restarted bool, reason string, snap Status) {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return false, "disabled", m.Snapshot()
	}
	cc := m.cfg.ConsoleSnapshot()
	if !cc.TunnelEnabled {
		m.mu.Unlock()
		return false, "disabled", m.Snapshot()
	}
	if m.state == "connected" && m.workerCancel != nil {
		m.mu.Unlock()
		return false, "already_connected", m.Snapshot()
	}
	if m.state == "starting" && m.workerCancel != nil {
		m.mu.Unlock()
		return false, "starting", m.Snapshot()
	}
	if m.state == "installing" && m.workerCancel != nil {
		m.mu.Unlock()
		return false, "installing", m.Snapshot()
	}
	mode := cc.TunnelMode
	if mode != "token" {
		mode = "quick"
	}
	tok := ""
	if mode == "token" {
		tok = strings.TrimSpace(cc.TunnelToken)
		if tok == "" {
			m.mu.Unlock()
			return false, "missing_token", m.Snapshot()
		}
	}
	if mode == "quick" && !m.rateLimitUntil.IsZero() {
		if rem := time.Until(m.rateLimitUntil); rem > 0 {
			secs := int((rem + 999*time.Millisecond) / time.Second)
			m.mu.Unlock()
			return false, fmt.Sprintf("rate_limited:%d", secs), m.Snapshot()
		}
	}
	desired := runSpec{
		enabled:   true,
		mode:      mode,
		token:     tok,
		localAddr: cc.LocalHostPort(),
	}
	m.spawnWorkerLocked(desired)
	return true, "reconnecting", m.Snapshot()
}

func (m *Manager) spawnWorkerLocked(desired runSpec) {
	m.gen++
	myGen := m.gen
	prevCancel := m.workerCancel
	prevDone := m.workerDone
	baseCtx := m.baseCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	wCtx, wCancel := context.WithCancel(baseCtx)
	doneCh := make(chan struct{})
	m.workerCancel = wCancel
	m.workerDone = doneCh
	m.activeSpec = desired
	m.state = "starting"
	m.activeURL = ""
	m.lastErr = ""
	m.updatedAt = time.Now().Unix()
	m.mu.Unlock()

	m.emitChange()

	go func() {
		defer close(doneCh)
		if prevCancel != nil {
			prevCancel()
		}
		// Strictly chain teardown: always wait for previous generation to exit even if wCtx is cancelled,
		// so rapid A -> B -> C switches never overlap two cloudflared child processes.
		if prevDone != nil {
			<-prevDone
		}
		if wCtx.Err() != nil {
			return
		}
		m.runWorker(wCtx, myGen, desired)
	}()
}

func (m *Manager) updateForGen(gen uint64, state, pubURL, binPath, errMsg string, clearWorker bool) bool {
	m.mu.Lock()
	if m.stopped || gen != m.gen || !m.activeSpec.enabled {
		m.mu.Unlock()
		return false
	}
	m.state = state
	m.activeURL = pubURL
	if binPath != "" {
		m.activeBin = binPath
	}
	m.lastErr = errMsg
	m.updatedAt = time.Now().Unix()
	if clearWorker {
		m.workerCancel = nil
		m.activeSpec = runSpec{}
	}
	m.mu.Unlock()
	m.emitChange()
	return true
}

func (m *Manager) resolveOrInstallBinary(ctx context.Context, gen uint64, repairedOnce *bool) (binPath string, fatalErr error) {
	bins := m.cfg.BinariesSnapshot()
	if custom := strings.TrimSpace(bins.Cloudflared); custom != "" {
		p := config.ExpandPath(custom)
		if err := m.verifyBinaryRunnable(ctx, p); err != nil {
			return "", fmt.Errorf("自定义 binaries.cloudflared 不可用: %w", err)
		}
		return p, nil
	}

	if sys := config.DetectBinary("cloudflared"); sys != "" {
		if err := m.verifyBinaryRunnable(ctx, sys); err == nil {
			return sys, nil
		} else {
			log.Printf("[tunnel] system cloudflared at %s failed verification (%v), falling back to bot-hub managed binary", sys, err)
		}
	}

	mp := managedBinaryPath(m.cfg)
	if config.IsExecutableFile(mp) {
		if err := m.verifyBinaryRunnable(ctx, mp); err == nil {
			return mp, nil
		}
	}

	if *repairedOnce {
		return "", fmt.Errorf("托管的 cloudflared 组件校验失败，请检查网络或手动安装 cloudflared")
	}
	*repairedOnce = true

	if !m.updateForGen(gen, "installing", "", "", "", false) {
		return "", context.Canceled
	}
	installed, err := EnsureManagedBinary(ctx, m.cfg)
	if err != nil {
		return "", fmt.Errorf("自动下载 cloudflared 失败: %w", err)
	}
	m.binCheckMu.Lock()
	delete(m.verifiedBins, installed)
	m.binCheckMu.Unlock()
	if err := m.verifyBinaryRunnable(ctx, installed); err != nil {
		return "", err
	}
	return installed, nil
}

type quickRelayState struct {
	mu          sync.Mutex
	upstreamErr string
}

// 统一通过本机中继申请新地址，直连和代理模式都读取上游 Retry-After。
func startQuickServiceRelay(
	ctx context.Context,
	proxyURL string,
	autoDetectedProxy bool,
	noProxy string,
	onRateLimit func(retryAfter string),
) (baseURL string, st *quickRelayState, closeFn func(), initErr error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, nil, fmt.Errorf("初始化本地隧道申请中继失败: %w", err)
	}
	hc, err := newHTTPClientWithProxy(proxyURL, noProxy, 12*time.Second)
	if err != nil {
		_ = ln.Close()
		return "", nil, nil, err
	}
	relaySt := &quickRelayState{}
	hc.CheckRedirect = noRedirect

	srv := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/tunnel" {
				http.NotFound(w, r)
				return
			}
			bodyBytes, readErr := io.ReadAll(io.LimitReader(r.Body, 64*1024))
			if readErr != nil {
				http.Error(w, readErr.Error(), http.StatusBadRequest)
				return
			}
			uReq, reqErr := http.NewRequestWithContext(r.Context(), http.MethodPost, "https://api.trycloudflare.com/tunnel", strings.NewReader(string(bodyBytes)))
			if reqErr != nil {
				http.Error(w, reqErr.Error(), http.StatusInternalServerError)
				return
			}
			uReq.Header.Set("Content-Type", "application/json")
			if ua := strings.TrimSpace(r.Header.Get("User-Agent")); ua != "" {
				uReq.Header.Set("User-Agent", ua)
			} else {
				uReq.Header.Set("User-Agent", "cloudflared")
			}

			resp, doErr := hc.Do(uReq)
			if doErr != nil {
				relaySt.mu.Lock()
				if autoDetectedProxy {
					relaySt.upstreamErr = fmt.Sprintf("通过自动探测的本机代理 (%s) 请求 api.trycloudflare.com 失败（可在系统配置中调整网络代理）: %v", proxyURL, doErr)
				} else {
					relaySt.upstreamErr = fmt.Sprintf("通过配置的代理 (%s) 请求 api.trycloudflare.com 失败: %v", proxyURL, doErr)
				}
				relaySt.mu.Unlock()
				http.Error(w, doErr.Error(), http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()

			raw, ioErr := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
			if ioErr != nil {
				relaySt.mu.Lock()
				relaySt.upstreamErr = fmt.Sprintf("读取 api.trycloudflare.com 响应失败: %v", ioErr)
				relaySt.mu.Unlock()
				http.Error(w, ioErr.Error(), http.StatusBadGateway)
				return
			}

			if resp.StatusCode == http.StatusTooManyRequests {
				retryHdr := resp.Header.Get("Retry-After")
				if onRateLimit != nil {
					onRateLimit(retryHdr)
				}
			}

			if ct := resp.Header.Get("Content-Type"); ct != "" {
				w.Header().Set("Content-Type", ct)
			}
			if ra := resp.Header.Get("Retry-After"); ra != "" {
				w.Header().Set("Retry-After", ra)
			}
			w.WriteHeader(resp.StatusCode)
			_, _ = w.Write(raw)
		}),
	}

	var once sync.Once
	shutdown := func() {
		once.Do(func() {
			sCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = srv.Shutdown(sCtx)
			_ = ln.Close()
		})
	}
	go func() {
		<-ctx.Done()
		shutdown()
	}()
	go func() {
		_ = srv.Serve(ln)
	}()
	return "http://" + ln.Addr().String(), relaySt, shutdown, nil
}

func (m *Manager) buildTunnelEnv(spec runSpec) []string {
	base := make([]string, 0, len(os.Environ())+8)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "TUNNEL_TOKEN=") {
			continue
		}
		base = append(base, kv)
	}
	if spec.mode == "token" && spec.token != "" {
		base = append(base, "TUNNEL_TOKEN="+spec.token)
	}
	if m.cfg != nil {
		px := m.cfg.ProxySnapshot()
		httpPx := strings.TrimSpace(px.HTTPProxy)
		httpsPx := strings.TrimSpace(px.HTTPSProxy)
		if httpsPx == "" {
			httpsPx = httpPx
		}
		if httpPx == "" {
			httpPx = httpsPx
		}
		if httpPx != "" {
			base = append(base, "HTTP_PROXY="+httpPx, "http_proxy="+httpPx)
		}
		if httpsPx != "" {
			base = append(base, "HTTPS_PROXY="+httpsPx, "https_proxy="+httpsPx)
		}
		noPx := strings.TrimSpace(px.NoProxy)
		if noPx == "" {
			noPx = config.DefaultNoProxy
		} else if !strings.Contains(noPx, "127.0.0.1") {
			noPx = "127.0.0.1,localhost," + noPx
		}
		base = append(base, "NO_PROXY="+noPx, "no_proxy="+noPx)
	}
	return base
}

func releaseAssetName() (assetName string, isTarGz bool, err error) {
	switch runtime.GOOS {
	case "darwin":
		switch runtime.GOARCH {
		case "arm64":
			return "cloudflared-darwin-arm64.tgz", true, nil
		case "amd64":
			return "cloudflared-darwin-amd64.tgz", true, nil
		}
	case "linux":
		switch runtime.GOARCH {
		case "amd64":
			return "cloudflared-linux-amd64", false, nil
		case "arm64":
			return "cloudflared-linux-arm64", false, nil
		}
	}
	return "", false, fmt.Errorf("当前系统架构 %s/%s 暂不支持自动下载，请手动安装 cloudflared", runtime.GOOS, runtime.GOARCH)
}

func newHTTPClientWithProxy(proxyURL, noProxy string, timeout time.Duration) (*http.Client, error) {
	proxyFn, err := config.BuildProxyFunc(proxyURL, noProxy)
	if err != nil {
		return nil, err
	}
	tr := &http.Transport{
		DialContext: (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
		Proxy:       proxyFn,
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
	}, nil
}

func parseExpandedAssetsSHA256(htmlBody, assetName string) string {
	// Primary: match the exact <clipboard-copy ... aria-label="Copy to clipboard digest for <assetName>" ... value="sha256:<64hex>"> element.
	labelNeedle := `aria-label="Copy to clipboard digest for ` + assetName + `"`
	if idx := strings.Index(htmlBody, labelNeedle); idx >= 0 {
		tagStart := strings.LastIndex(htmlBody[:idx], "<")
		tagEndRel := strings.Index(htmlBody[idx:], ">")
		if tagStart >= 0 && tagEndRel >= 0 {
			elem := htmlBody[tagStart : idx+tagEndRel+1]
			if m := sha256DigestHexRe.FindStringSubmatch(elem); len(m) == 2 {
				return strings.ToLower(m[1])
			}
		}
	}
	// Secondary: locate the <li ...> row containing `/releases/download/.../<assetName>"` and extract its sole sha256:<64hex>.
	hrefNeedle := "/" + assetName + `"`
	if idx := strings.Index(htmlBody, hrefNeedle); idx >= 0 {
		rowEnd := len(htmlBody)
		if nextLi := strings.Index(htmlBody[idx:], "<li"); nextLi > 0 {
			rowEnd = idx + nextLi
		}
		segment := htmlBody[idx:rowEnd]
		matches := sha256DigestHexRe.FindAllStringSubmatch(segment, -1)
		if len(matches) > 0 {
			first := strings.ToLower(matches[0][1])
			consistent := true
			for _, m := range matches[1:] {
				if !strings.EqualFold(m[1], first) {
					consistent = false
					break
				}
			}
			if consistent {
				return first
			}
		}
	}
	return ""
}

func fetchVerifiedReleaseViaWeb(ctx context.Context, baseClient *http.Client, assetName string) (downloadURL string, expectedSHA string, err error) {
	webCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	// Step 1: resolve exact release tag via 302 redirect on github.com/.../releases/latest (immune to api.github.com 60/hr IP rate limit).
	noRedirectClient := *baseClient
	noRedirectClient.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	latestReq, err := http.NewRequestWithContext(webCtx, http.MethodGet, "https://github.com/cloudflare/cloudflared/releases/latest", nil)
	if err != nil {
		return "", "", err
	}
	latestReq.Header.Set("User-Agent", "bot-hub-cloudflared-installer/1.0")
	latestResp, err := noRedirectClient.Do(latestReq)
	if err != nil {
		return "", "", fmt.Errorf("解析最新版本重定向失败: %w", err)
	}
	_ = latestResp.Body.Close()
	loc := strings.TrimSpace(latestResp.Header.Get("Location"))
	const tagMarker = "/releases/tag/"
	markerIdx := strings.Index(loc, tagMarker)
	if markerIdx < 0 {
		return "", "", fmt.Errorf("解析最新版本标签失败 (HTTP %d)", latestResp.StatusCode)
	}
	tag := strings.Trim(loc[markerIdx+len(tagMarker):], "/")
	if qIdx := strings.IndexAny(tag, "?#"); qIdx >= 0 {
		tag = tag[:qIdx]
	}
	if tag == "" || !releaseTagSafeRe.MatchString(tag) {
		return "", "", fmt.Errorf("无效的版本标签: %q", tag)
	}

	// Step 2: fetch version-pinned expanded_assets/<tag> fragment to extract the official SHA256 digest.
	assetsURL := "https://github.com/cloudflare/cloudflared/releases/expanded_assets/" + url.PathEscape(tag)
	assetsReq, err := http.NewRequestWithContext(webCtx, http.MethodGet, assetsURL, nil)
	if err != nil {
		return "", "", err
	}
	assetsReq.Header.Set("User-Agent", "bot-hub-cloudflared-installer/1.0")
	assetsReq.Header.Set("Accept", "text/html")
	assetsResp, err := baseClient.Do(assetsReq)
	if err != nil {
		return "", "", fmt.Errorf("获取版本 %s 资产清单失败: %w", tag, err)
	}
	defer assetsResp.Body.Close()
	if assetsResp.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("获取版本 %s 资产清单返回 HTTP %d", tag, assetsResp.StatusCode)
	}
	const maxAssetsHTMLBytes = 512 * 1024
	rawHTML, err := io.ReadAll(io.LimitReader(assetsResp.Body, maxAssetsHTMLBytes+1))
	if err != nil {
		return "", "", fmt.Errorf("读取资产清单失败: %w", err)
	}
	if len(rawHTML) > maxAssetsHTMLBytes {
		return "", "", fmt.Errorf("版本 %s 资产清单超过 %d 字节上限", tag, maxAssetsHTMLBytes)
	}
	sha := parseExpandedAssetsSHA256(string(rawHTML), assetName)
	if len(sha) != 64 {
		return "", "", fmt.Errorf("版本 %s 资产清单中未解析到 %s 的 SHA256 摘要", tag, assetName)
	}
	dlURL := fmt.Sprintf("https://github.com/cloudflare/cloudflared/releases/download/%s/%s", url.PathEscape(tag), url.PathEscape(assetName))
	return dlURL, sha, nil
}

func fetchVerifiedReleaseViaAPI(ctx context.Context, baseClient *http.Client, assetName string) (downloadURL string, expectedSHA string, err error) {
	metaCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(metaCtx, http.MethodGet, "https://api.github.com/repos/cloudflare/cloudflared/releases/latest", nil)
	if err != nil {
		return "", "", err
	}
	req.Header.Set("User-Agent", "bot-hub-cloudflared-installer/1.0")
	req.Header.Set("Accept", "application/vnd.github+json")
	resp, err := baseClient.Do(req)
	if err != nil {
		return "", "", fmt.Errorf("查询官方发布元数据失败: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("查询官方发布元数据返回 HTTP %d", resp.StatusCode)
	}
	var meta struct {
		Assets []struct {
			Name               string `json:"name"`
			Digest             string `json:"digest"`
			BrowserDownloadURL string `json:"browser_download_url"`
		} `json:"assets"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
		return "", "", fmt.Errorf("解析官方发布元数据失败: %w", err)
	}
	for _, a := range meta.Assets {
		if a.Name != assetName {
			continue
		}
		dl := strings.TrimSpace(a.BrowserDownloadURL)
		dig := strings.ToLower(strings.TrimSpace(a.Digest))
		if dl == "" || !strings.HasPrefix(dig, "sha256:") {
			return "", "", fmt.Errorf("官方发布资产 %s 缺少有效 SHA256 摘要", assetName)
		}
		sha := strings.TrimPrefix(dig, "sha256:")
		if len(sha) != 64 {
			return "", "", fmt.Errorf("官方发布资产 %s SHA256 摘要格式无效", assetName)
		}
		return dl, sha, nil
	}
	return "", "", fmt.Errorf("官方最新发布中未找到资产 %s", assetName)
}

func fetchVerifiedReleaseAsset(ctx context.Context, metaClient *http.Client, proxyHint string, assetName string) (downloadURL string, expectedSHA string, err error) {
	dl, sha, webErr := fetchVerifiedReleaseViaWeb(ctx, metaClient, assetName)
	if webErr == nil {
		return dl, sha, nil
	}
	dl, sha, apiErr := fetchVerifiedReleaseViaAPI(ctx, metaClient, assetName)
	if apiErr == nil {
		return dl, sha, nil
	}
	if proxyHint != "" {
		return "", "", fmt.Errorf("%v（API 备用通道: %v；%s）", webErr, apiErr, proxyHint)
	}
	return "", "", fmt.Errorf("%v（API 备用通道: %v）", webErr, apiErr)
}

// EnsureManagedBinary downloads and strictly SHA256-verifies the official cloudflared binary into ~/.bot-hub/bin/cloudflared.
func EnsureManagedBinary(ctx context.Context, cfg *config.Config) (string, error) {
	assetName, isTarGz, err := releaseAssetName()
	if err != nil {
		return "", err
	}
	// Resolve proxy configuration once for the entire metadata + artifact download flow.
	pxURL, autoPx, noPx := config.ResolveEffectiveProxy(cfg)
	proxyHint := ""
	if autoPx && pxURL != "" {
		proxyHint = fmt.Sprintf("当前自动探测使用本机代理 %s，若端口非 HTTP 代理请在系统配置中调整", pxURL)
	}
	metaClient, err := newHTTPClientWithProxy(pxURL, noPx, 12*time.Second)
	if err != nil {
		return "", err
	}
	dlURL, expectedSHA, err := fetchVerifiedReleaseAsset(ctx, metaClient, proxyHint, assetName)
	if err != nil {
		return "", err
	}

	destPath := managedBinaryPath(cfg)
	destDir := filepath.Dir(destPath)
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return "", fmt.Errorf("创建目录 %s 失败: %w", destDir, err)
	}

	dlTmpFile, err := os.CreateTemp(destDir, ".cloudflared-dl-*")
	if err != nil {
		return "", err
	}
	dlTmpPath := dlTmpFile.Name()
	defer os.Remove(dlTmpPath)

	dlCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()

	req, err := http.NewRequestWithContext(dlCtx, http.MethodGet, dlURL, nil)
	if err != nil {
		_ = dlTmpFile.Close()
		return "", err
	}
	req.Header.Set("User-Agent", "bot-hub-cloudflared-installer/1.0")

	dlClient, err := newHTTPClientWithProxy(pxURL, noPx, 3*time.Minute)
	if err != nil {
		_ = dlTmpFile.Close()
		return "", err
	}
	resp, err := dlClient.Do(req)
	if err != nil {
		_ = dlTmpFile.Close()
		if proxyHint != "" {
			return "", fmt.Errorf("请求 %s 失败: %w（%s）", dlURL, err, proxyHint)
		}
		return "", fmt.Errorf("请求 %s 失败: %w", dlURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_ = dlTmpFile.Close()
		return "", fmt.Errorf("下载返回 HTTP %d", resp.StatusCode)
	}

	hasher := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(dlTmpFile, hasher), resp.Body)
	closeErr := dlTmpFile.Close()
	if copyErr != nil {
		return "", copyErr
	}
	if closeErr != nil {
		return "", closeErr
	}
	if n < 1024*1024 {
		return "", fmt.Errorf("下载文件体积异常 (%d bytes)", n)
	}
	actualSHA := hex.EncodeToString(hasher.Sum(nil))
	if !strings.EqualFold(actualSHA, expectedSHA) {
		return "", fmt.Errorf("cloudflared 下载校验值不匹配 (expected %s, got %s)", expectedSHA, actualSHA)
	}

	binTmpPath := dlTmpPath
	if isTarGz {
		f, err := os.Open(dlTmpPath)
		if err != nil {
			return "", err
		}
		binTmpFile, err := os.CreateTemp(destDir, ".cloudflared-bin-*")
		if err != nil {
			_ = f.Close()
			return "", err
		}
		binTmpPath = binTmpFile.Name()
		_ = binTmpFile.Close()
		defer os.Remove(binTmpPath)
		err = extractCloudflaredFromTgz(f, binTmpPath)
		_ = f.Close()
		if err != nil {
			return "", err
		}
	}

	if err := os.Chmod(binTmpPath, 0o755); err != nil {
		return "", err
	}
	vCtx, vCancel := context.WithTimeout(ctx, 5*time.Second)
	defer vCancel()
	if out, vErr := exec.CommandContext(vCtx, binTmpPath, "--version").CombinedOutput(); vErr != nil {
		return "", fmt.Errorf("下载的 cloudflared 自检失败: %v (%s)", vErr, strings.TrimSpace(string(out)))
	}
	if err := os.Rename(binTmpPath, destPath); err != nil {
		return "", err
	}
	log.Printf("[tunnel] installed verified cloudflared binary to %s", destPath)
	return destPath, nil
}

func extractCloudflaredFromTgz(r io.Reader, destTmpPath string) error {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return fmt.Errorf("解压 gzip 失败: %w", err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("读取 tar 归档失败: %w", err)
		}
		if hdr.Typeflag == tar.TypeReg && filepath.Base(hdr.Name) == "cloudflared" {
			outFile, err := os.OpenFile(destTmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
			if err != nil {
				return err
			}
			n, copyErr := io.Copy(outFile, tr)
			closeErr := outFile.Close()
			if copyErr != nil {
				return copyErr
			}
			if closeErr != nil {
				return closeErr
			}
			if n < 1024*1024 {
				return fmt.Errorf("解压出的 cloudflared 体积异常 (%d bytes)", n)
			}
			return nil
		}
	}
	return fmt.Errorf("归档中未找到 cloudflared 可执行文件")
}
