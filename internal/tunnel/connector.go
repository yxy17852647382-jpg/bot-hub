package tunnel

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

const (
	opAttach       byte = 'O'
	opHandoff      byte = 'H'
	opStop         byte = 'X'
	opReady        byte = 'A'
	opStatus       byte = 'S'
	handoffTimeout      = 20 * time.Second
)

// 临时隧道由独立进程持有，主服务更新时仅重新接入。控制通道只在本机私有状态目录中开放。
type connectorState struct {
	Target    string
	URL       string
	Metrics   string
	Edge      bool
	Announced bool
	Handoff   bool
	Exited    bool
	Limited   bool
	Failure   string
}

type connector struct {
	mu    sync.Mutex
	state connectorState
	done  chan struct{}
}

func (c *connector) snapshot() connectorState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

func (c *connector) observe(line string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := &c.state
	if addr := metricsServerRe.FindString(line); addr != "" {
		s.Metrics = strings.TrimSuffix(addr, "/metrics")
	}
	if s.URL == "" {
		s.URL = quickTunnelURLRe.FindString(line)
	}
	lower := strings.ToLower(line)
	switch {
	case strings.Contains(lower, "unregistered tunnel connection"):
		s.Edge = false
	case strings.Contains(lower, "registered tunnel connection"):
		s.Edge = true
	case strings.Contains(lower, "quick tunnel provisioning failed with status 429"):
		s.Limited = true
	}
}

func startConnector(ctx context.Context, bin string, env []string, target, relay string) (*connector, error) {
	args := []string{"tunnel", "--no-autoupdate", "--protocol", "http2", "--metrics", "127.0.0.1:0"}
	if target == "" {
		args = append(args, "run")
	} else {
		args = append(args, "--quick-service", relay, "--url", "http://"+target)
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = env
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 2 * time.Second
	pr, pw := io.Pipe()
	cmd.Stdout, cmd.Stderr = pw, pw
	if err := cmd.Start(); err != nil {
		pr.Close()
		pw.Close()
		return nil, err
	}
	c := &connector{state: connectorState{Target: target}, done: make(chan struct{})}
	go func() {
		defer close(c.done)
		err := cmd.Wait()
		pw.Close()
		c.mu.Lock()
		c.state.Exited = true
		if err != nil {
			c.state.Failure = err.Error()
		}
		c.mu.Unlock()
	}()
	go func() {
		defer pr.Close()
		sc := bufio.NewScanner(pr)
		sc.Buffer(make([]byte, 64*1024), 256*1024)
		for sc.Scan() {
			c.observe(sc.Text())
		}
	}()
	return c, nil
}

func cleanSocket(path string) error {
	fi, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("隧道套接字路径被其他文件占用: %s", path)
	}
	return os.Remove(path)
}

func socketPath(dir string) string { return filepath.Join(dir, "quick.sock") }

// 子进程独占文件锁，避免服务重启或并发重连时重复申请。仅锁持有者可以清理遗留套接字。
func RunQuickConnector(ctx context.Context, args []string) error {
	if len(args) != 4 {
		return fmt.Errorf("临时隧道启动参数不完整")
	}
	dir, bin, target, relay := args[0], args[1], args[2], args[3]
	lock, err := os.OpenFile(filepath.Join(dir, "quick.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return err
	}
	path := socketPath(dir)
	if err = cleanSocket(path); err != nil {
		return err
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return err
	}
	defer ln.Close()
	if err = os.Chmod(path, 0600); err != nil {
		return err
	}
	// cloudflared 只连本进程持有的随机回环端口，不会把公网请求转给后来占用控制台端口的程序。
	origin, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer origin.Close()
	childCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	procCtx, childCancel := context.WithCancel(childCtx)
	defer childCancel()
	child, err := startConnector(procCtx, bin, os.Environ(), origin.Addr().String(), relay)
	if err != nil {
		return err
	}
	child.mu.Lock()
	child.state.Target = target
	child.mu.Unlock()
	defer func() { cancel(); <-child.done }()
	stop := context.AfterFunc(childCtx, func() { ln.Close() })
	defer stop()
	var gate originGate
	defer gate.disconnect()
	go gate.forward(origin, filepath.Join(dir, "web.sock"))
	// 新建后须由主服务立即接管。只有明确的重启请求才允许短时间无主等待。
	until := time.Now().Add(5 * time.Second)
	for {
		if err := ln.SetDeadline(until); err != nil {
			return err
		}
		conn, err := ln.AcceptUnix()
		if err != nil {
			return err
		}
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		var op [1]byte
		_, err = io.ReadFull(conn, op[:])
		if err != nil {
			conn.Close()
			continue
		}
		switch op[0] {
		case opAttach:
			if gate.attach(childCtx, conn, cancel) {
				// 交接必须在原截止时间前完成公网验证，接管控制连接不延长期限。
				if !child.snapshot().Handoff {
					until = time.Time{}
				}
				child.mu.Lock()
				child.state.Handoff = false
				child.mu.Unlock()
				continue
			}
			conn.Close()
			continue
		case opHandoff:
			if !gate.disconnect() {
				conn.Close()
				continue
			}
			until = time.Now().Add(handoffTimeout)
			child.mu.Lock()
			child.state.Handoff = true
			child.mu.Unlock()
		case opStop:
			gate.disconnect()
			childCancel()
			<-child.done
		case opReady:
			if child.snapshot().Handoff {
				conn.Close()
				continue
			}
			until = time.Time{}
			child.mu.Lock()
			child.state.Announced = true
			child.mu.Unlock()
		case opStatus:
		default:
			conn.Close()
			continue
		}
		state := child.snapshot()
		_ = json.NewEncoder(conn).Encode(state)
		conn.Close()
		if state.Exited {
			return nil
		}
	}
}

// 主服务关闭控制连接（含崩溃）时立即关闭转发和子进程。交接会先摘掉所有旧连接。
type originGate struct {
	mu    sync.Mutex
	owner net.Conn
	ctx   context.Context
	close context.CancelFunc
}

func (g *originGate) attach(parent context.Context, owner net.Conn, stop context.CancelFunc) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.owner != nil || parent.Err() != nil {
		return false
	}
	if _, err := owner.Write([]byte{opAttach}); err != nil {
		return false
	}
	_ = owner.SetDeadline(time.Time{})
	g.owner = owner
	g.ctx, g.close = context.WithCancel(parent)
	go func() {
		var b [1]byte
		_, _ = owner.Read(b[:])
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.owner == owner {
			g.close()
			stop()
		}
	}()
	return true
}

func (g *originGate) disconnect() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.owner == nil {
		return false
	}
	g.close()
	g.owner.Close()
	g.owner = nil
	g.ctx = nil
	return true
}

func (g *originGate) forward(ln net.Listener, path string) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		g.mu.Lock()
		ctx := g.ctx
		g.mu.Unlock()
		if ctx == nil {
			c.Close()
			continue
		}
		go func() {
			defer c.Close()
			dst, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "unix", path)
			if err != nil {
				return
			}
			defer dst.Close()
			closeBoth := func() { c.Close(); dst.Close() }
			stopClose := context.AfterFunc(ctx, closeBoth)
			defer stopClose()
			go func() { _, _ = io.Copy(dst, c); closeBoth() }()
			_, _ = io.Copy(c, dst)
		}()
	}
}

func PrepareRestart(cfg *config.Config) {
	if cfg.ConsoleSnapshot().TunnelMode == "quick" {
		_, _ = quickRequest(cfg.Service.StateDir, opHandoff)
	}
}

// 主服务独占控制连接及请求入口，旧地址只有通过当前实例探测后才放行控制台请求。
func (m *Manager) serveQuick() (func(), error) {
	dir := m.cfg.Service.StateDir
	owner, err := net.DialTimeout("unix", socketPath(dir), time.Second)
	if err != nil {
		return nil, err
	}
	_ = owner.SetDeadline(time.Now().Add(time.Second))
	var ack [1]byte
	if _, err = owner.Write([]byte{opAttach}); err == nil {
		_, err = io.ReadFull(owner, ack[:])
	}
	if err != nil || ack[0] != opAttach {
		owner.Close()
		return nil, fmt.Errorf("接管临时隧道失败")
	}
	_ = owner.SetDeadline(time.Time{})
	path := filepath.Join(dir, "web.sock")
	if err = cleanSocket(path); err != nil {
		owner.Close()
		return nil, err
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		owner.Close()
		return nil, err
	}
	if err = os.Chmod(path, 0600); err != nil {
		ln.Close()
		owner.Close()
		return nil, err
	}
	srv := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		open := m.state == "connected" && m.activeSpec.mode == "quick" && !m.stopped
		m.mu.Unlock()
		// 校验流量只返回本实例的就绪标识，不能读取登录会话和控制台数据。
		if r.Method == "GET" && r.URL.Path == "/api/status" && r.Header.Get("X-Bot-Hub-Probe") == m.instance {
			w.Header().Set("X-Bot-Hub-Instance", m.instance)
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"ok":true,"service":"bot-hub"}`)
			return
		}
		if !open {
			http.Error(w, "暂时不可用", http.StatusServiceUnavailable)
			return
		}
		r.RemoteAddr = "127.0.0.1:0"
		m.handler.ServeHTTP(w, r)
	})}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			owner.Close()
		}
	}()
	return func() { srv.Close(); ln.Close(); owner.Close() }, nil
}

func quickRequest(dir string, op byte) (connectorState, error) {
	var state connectorState
	conn, err := net.DialTimeout("unix", socketPath(dir), time.Second)
	if err != nil {
		return state, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err = conn.Write([]byte{op}); err != nil {
		return state, err
	}
	err = json.NewDecoder(io.LimitReader(conn, 4096)).Decode(&state)
	return state, err
}

func StopQuickConnector(cfg *config.Config) error {
	_, err := quickRequest(cfg.Service.StateDir, opStop)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED) {
		return nil
	}
	return err
}

func (m *Manager) launchQuick(ctx context.Context, bin string, spec runSpec, relay string) (connectorState, error) {
	dir := m.cfg.Service.StateDir
	var s connectorState
	exe, err := os.Executable()
	if err != nil {
		return s, err
	}
	cmd := exec.Command(exe, "tunnel-connector", dir, bin, spec.localAddr, relay)
	cmd.Env = m.buildTunnelEnv(spec)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err = cmd.Start(); err != nil {
		return s, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	deadline := time.NewTimer(4 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case <-ctx.Done():
			return s, ctx.Err()
		case <-deadline.C:
			return s, fmt.Errorf("接入临时隧道超时")
		case err := <-done:
			return s, fmt.Errorf("临时隧道进程启动失败: %v", err)
		case <-time.After(50 * time.Millisecond):
			s, err = quickRequest(dir, opStatus)
			if err == nil && s.Target == spec.localAddr {
				return s, nil
			}
		}
	}
}
