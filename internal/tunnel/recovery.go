package tunnel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

func (m *Manager) SetHandler(handler http.Handler) { m.handler = handler }

func (m *Manager) cooldownPath() string { return filepath.Join(m.cfg.Service.StateDir, "quick-retry") }
func (m *Manager) loadCooldownLocked() {
	data, err := os.ReadFile(m.cooldownPath())
	if err != nil {
		return
	}
	when, err := strconv.ParseInt(string(data), 10, 64)
	if err == nil && when > time.Now().UnixMilli() {
		m.rateLimitUntil = time.UnixMilli(when)
		m.rateLimitHits = 1
	}
}
func (m *Manager) saveCooldownLocked() {
	path := m.cooldownPath()
	err := os.WriteFile(path+".tmp", []byte(strconv.FormatInt(m.rateLimitUntil.UnixMilli(), 10)), 0600)
	if err == nil {
		err = os.Rename(path+".tmp", path)
	}
	if err != nil {
		log.Printf("[tunnel] 保存限流截止时间失败: %v", err)
	}
}

func rateLimitMessage(until time.Time) string {
	return fmt.Sprintf("临时域名申请受到 Cloudflare 限流（HTTP 429），预计 %s 自动重试", until.Format("01-02 15:04:05 MST"))
}

// 主人私聊和控制台共用重连逻辑。检查正在使用的旧链接时，复用同一轮健康检查。
func (m *Manager) WebStatus(ctx context.Context) Status {
	_, _, s := m.TryReconnect()
	if !s.Enabled || s.State != "connected" || s.Mode != "quick" {
		return s
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	done := make(chan bool, 1)
	select {
	case m.check <- done:
		select {
		case ok := <-done:
			if ok {
				return m.Snapshot()
			}
		case <-ctx.Done():
		}
	case <-ctx.Done():
	}
	s = m.Snapshot()
	if s.State == "connected" {
		s.State = "starting"
		s.PublicURL = ""
	}
	return s
}

func (m *Manager) runWorker(ctx context.Context, gen uint64, spec runSpec) {
	repaired := false
	backoff := 5 * time.Second
	for ctx.Err() == nil {
		var old connectorState
		if spec.mode == "quick" {
			old, _ = quickRequest(m.cfg.Service.StateDir, opStatus)
			if old.Target != "" && old.Target != spec.localAddr {
				if err := StopQuickConnector(m.cfg); err != nil {
					m.updateForGen(gen, "error", "", "", err.Error(), true)
					return
				}
				old = connectorState{}
			}
			if wait := m.remainingQuickRateLimit(); wait > 0 && !old.Handoff {
				m.updateForGen(gen, "error", "", "", rateLimitMessage(time.Now().Add(wait)), false)
				select {
				case <-ctx.Done():
					return
				case <-time.After(wait):
				}
				continue
			}
		}
		bin := DetectBinary(m.cfg)
		if !old.Handoff {
			var err error
			bin, err = m.resolveOrInstallBinary(ctx, gen, &repaired)
			if err != nil {
				m.updateForGen(gen, "error", "", "", err.Error(), true)
				return
			}
		}
		if !m.updateForGen(gen, "starting", "", bin, "", false) {
			return
		}
		start := time.Now()
		err := m.runConnection(ctx, gen, spec, bin, old)
		if ctx.Err() != nil {
			return
		}
		if m.remainingQuickRateLimit() > 0 && spec.mode == "quick" {
			continue
		}
		if time.Since(start) > 2*time.Minute {
			backoff = 5 * time.Second
		}
		if !m.updateForGen(gen, "error", "", bin, fmt.Sprintf("%v，%d 秒后自动重试", err, int(backoff.Seconds())), false) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, time.Minute)
	}
}

func (m *Manager) runConnection(ctx context.Context, gen uint64, spec runSpec, bin string, old connectorState) error {
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	if spec.mode == "token" {
		child, err := startConnector(attempt, bin, m.buildTunnelEnv(spec), "", "")
		if err != nil {
			return err
		}
		defer func() { cancel(); <-child.done }()
		return m.watch(attempt, gen, spec, bin, func() (connectorState, error) { return child.snapshot(), nil }, nil)
	}
	if m.handler == nil {
		return fmt.Errorf("控制台尚未就绪")
	}
	px, auto, noPx := config.ResolveEffectiveProxy(m.cfg)
	client, err := newHTTPClientWithProxy(px, noPx, 3*time.Second)
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	client.CheckRedirect = noRedirect
	var relay *quickRelayState
	var shutdown func()
	if !old.Handoff {
		if old.Target != "" {
			return fmt.Errorf("已有临时隧道正在运行")
		}
		var url string
		url, relay, shutdown, err = startQuickServiceRelay(attempt, px, auto, noPx, func(ra string) { m.recordQuickRateLimit(ra) })
		if err != nil {
			return err
		}
		defer shutdown()
		if _, err = m.launchQuick(attempt, bin, spec, url); err != nil {
			return err
		}
	}
	closeOwner, err := m.serveQuick()
	if err != nil {
		return err
	}
	defer closeOwner()
	dir := m.cfg.Service.StateDir
	read := func() (connectorState, error) {
		s, err := quickRequest(dir, opStatus)
		if err == nil && s.URL != "" && shutdown != nil {
			shutdown()
			shutdown = nil
		}
		if s.Limited && m.remainingQuickRateLimit() == 0 {
			m.recordQuickRateLimit("")
		}
		return s, err
	}
	err = m.watch(attempt, gen, spec, bin, read, client)
	if relay != nil {
		relay.mu.Lock()
		defer relay.mu.Unlock()
		if relay.upstreamErr != "" {
			return errors.New(relay.upstreamErr)
		}
	}
	return err
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// 不向公网携带密钥，校验当前实例的随机标识，防止缓存、其他服务和跳转页面被当作就绪。
func (m *Manager) reachable(ctx context.Context, client *http.Client, addr string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr+"/api/status", nil)
	if err != nil {
		return false
	}
	req.Header.Set("Cache-Control", "no-cache")
	req.Header.Set("X-Bot-Hub-Probe", m.instance)
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Bot-Hub-Instance") != m.instance {
		return false
	}
	var v struct {
		OK      bool
		Service string
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&v) == nil && v.OK && v.Service == "bot-hub"
}

func edgeReady(ctx context.Context, hc *http.Client, s connectorState) bool {
	if s.Metrics == "" {
		return s.Edge
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+s.Metrics+"/ready", nil)
	if err != nil {
		return false
	}
	resp, err := hc.Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (m *Manager) watch(ctx context.Context, gen uint64, spec runSpec, bin string, read func() (connectorState, error), public *http.Client) error {
	local := &http.Client{Timeout: 1500 * time.Millisecond, Transport: &http.Transport{}, CheckRedirect: noRedirect}
	defer local.CloseIdleConnections()
	quick := spec.mode == "quick"
	var nextProbe time.Time
	badSince := time.Now()
	var connected, announced bool
	var check chan bool
	defer func() {
		if check != nil {
			check <- false
		}
	}()
	for {
		s, err := read()
		if err != nil {
			return fmt.Errorf("临时隧道连接中断: %w", err)
		}
		if s.Handoff {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(handoffTimeout):
				return fmt.Errorf("重启交接超时")
			}
		}
		if s.Exited {
			return fmt.Errorf("cloudflared 已退出 %s", s.Failure)
		}
		ready := edgeReady(ctx, local, s)
		addr := m.cfg.ConsoleSnapshot().TunnelPublicURL
		if quick {
			addr = s.URL
			ready = ready && addr != ""
			if ready && (!connected || check != nil || time.Now().After(nextProbe)) {
				ready = m.reachable(ctx, public, addr)
				nextProbe = time.Now().Add(30 * time.Second)
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if ready != connected {
			connected = ready
			if connected {
				if quick && !announced {
					if _, err := quickRequest(m.cfg.Service.StateDir, opReady); err != nil {
						return fmt.Errorf("确认隧道接管失败: %w", err)
					}
				}
				if !m.updateForGen(gen, "connected", addr, bin, "", false) {
					return context.Canceled
				}
				if quick {
					m.clearRateLimit()
					if !announced && !s.Announced && m.onQuickReady != nil {
						go m.onQuickReady(ctx, addr)
					}
					announced = true
				}
			} else {
				badSince = time.Now()
				if !m.updateForGen(gen, "starting", "", bin, "", false) {
					return context.Canceled
				}
			}
		}
		if check != nil {
			check <- connected
			check = nil
		}
		// 给原连接自行恢复的机会。网络整体断开时不反复申请地址。
		if !connected && time.Since(badSince) >= time.Minute {
			if !quick || cloudflareReachable(ctx, public) {
				return fmt.Errorf("原隧道持续不可用")
			}
			badSince = time.Now()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case check = <-m.check:
		case <-time.After(3 * time.Second):
		}
	}
}

func cloudflareReachable(ctx context.Context, client *http.Client) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, "https://api.trycloudflare.com/", nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500
}
