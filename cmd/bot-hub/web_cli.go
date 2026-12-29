package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/agent-bridge/bot-hub/internal/config"
)

func canonicalConfigPath(p string) string {
	p = config.ExpandPath(strings.TrimSpace(p))
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	if realP, err := filepath.EvalSymlinks(p); err == nil && realP != "" {
		return filepath.Clean(realP)
	}
	// If file does not exist yet, resolve parent directory symlinks (e.g. macOS /var -> /private/var)
	if realDir, err := filepath.EvalSymlinks(filepath.Dir(p)); err == nil && realDir != "" {
		return filepath.Join(filepath.Clean(realDir), filepath.Base(p))
	}
	return filepath.Clean(p)
}

func sameConfigPath(a, b string) bool {
	if strings.TrimSpace(a) == "" || strings.TrimSpace(b) == "" {
		return false
	}
	return canonicalConfigPath(a) == canonicalConfigPath(b)
}

func isLocalDaemonOffline(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection refused")
}

func isTransientTimeout(err error) bool {
	if err == nil {
		return false
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func requestLocalDaemonWebAPI(cfg *config.Config, method, path string, payload any) (statusCode int, respData []byte, offline bool, err error) {
	baseURL := cfg.LocalBaseURL()
	tokPath := filepath.Join(cfg.Service.StateDir, "admin.token")
	tokBytes, tokErr := os.ReadFile(tokPath)
	adminToken := strings.TrimSpace(string(tokBytes))

	client := &http.Client{
		Timeout: 4 * time.Second,
		Transport: &http.Transport{
			Proxy: nil,
		},
	}

	if tokErr != nil || adminToken == "" {
		resp, pErr := client.Get(baseURL + "/api/status")
		if pErr != nil {
			if isLocalDaemonOffline(pErr) {
				return 0, nil, true, nil
			}
			return 0, nil, false, fmt.Errorf("探测本地服务失败: %w", pErr)
		}
		_ = resp.Body.Close()
		return 0, nil, false, fmt.Errorf("本地服务 (%s) 正在运行，但未在 %s 找到对应 admin.token（请确认 --config 指向运行中的实例）", baseURL, tokPath)
	}

	var rawBody []byte
	if payload != nil {
		rawBody, err = json.Marshal(payload)
		if err != nil {
			return 0, nil, false, err
		}
	}

	// Only retry read-only GET requests on transient timeout; POST mutations are never auto-retried.
	maxAttempts := 1
	if method == http.MethodGet {
		maxAttempts = 2
	}

	for attempt := 0; attempt < maxAttempts; attempt++ {
		var bodyReader io.Reader
		if rawBody != nil {
			bodyReader = bytes.NewReader(rawBody)
		}
		req, rErr := http.NewRequest(method, baseURL+path, bodyReader)
		if rErr != nil {
			return 0, nil, false, rErr
		}
		req.Header.Set("X-FOB-Admin-Token", adminToken)
		if rawBody != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, doErr := client.Do(req)
		if doErr != nil {
			if isLocalDaemonOffline(doErr) {
				return 0, nil, true, nil
			}
			if attempt+1 < maxAttempts && isTransientTimeout(doErr) {
				time.Sleep(350 * time.Millisecond)
				continue
			}
			return 0, nil, false, doErr
		}
		data, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, data, false, readErr
	}
	return 0, nil, false, fmt.Errorf("请求本地服务超时")
}

func runWeb(args []string) {
	fs := flag.NewFlagSet("web", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	setKey := fs.String("set-key", "", "set a custom Web Console login key (min 4 chars)")
	randomKey := fs.Bool("random-key", false, "regenerate a random Web Console login key")
	asJSON := fs.Bool("json", false, "output json")
	_ = fs.Parse(args)

	hasSetKey := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "set-key" {
			hasSetKey = true
		}
	})

	if hasSetKey && *randomKey {
		fatal(fmt.Errorf("--set-key and --random-key cannot be used together"))
	}

	var candKey string
	if *randomKey {
		// Pre-generate candidate key once so submission is deterministic and never double-randomized.
		candKey = config.GenerateWebKey()
	} else if hasSetKey {
		candKey = strings.TrimSpace(*setKey)
		if utf8.RuneCountInString(candKey) < 4 {
			fatal(fmt.Errorf("Web Key 长度至少为 4 个字符"))
		}
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fatal(err)
	}
	if err := cfg.EnsureDirs(); err != nil {
		fatal(err)
	}

	// Probe daemon status first (also verifies that the running daemon owns this exact config_path).
	statusCode, statusRaw, offline, err := requestLocalDaemonWebAPI(cfg, http.MethodGet, "/api/remote/status?full=1", nil)
	if err != nil {
		fatal(err)
	}

	wantMutate := hasSetKey || *randomKey
	if !offline {
		var probe struct {
			OK     bool           `json:"ok"`
			Error  string         `json:"error"`
			Remote map[string]any `json:"remote"`
		}
		if jErr := json.Unmarshal(statusRaw, &probe); jErr != nil {
			fatal(fmt.Errorf("解析本地服务响应失败 (HTTP %d): %w", statusCode, jErr))
		}
		if statusCode != http.StatusOK || !probe.OK {
			msg := strings.TrimSpace(probe.Error)
			if msg == "" {
				msg = fmt.Sprintf("HTTP %d", statusCode)
			}
			fatal(fmt.Errorf("读取本地服务状态失败: %s", msg))
		}
		daemonCfgPath, _ := probe.Remote["config_path"].(string)
		if daemonCfgPath == "" || !sameConfigPath(daemonCfgPath, cfg.ConfigPath) {
			fatal(fmt.Errorf("本地端口 %s 正在运行另一个实例 (配置: %s)，无法在线操作 %s；请先停止该实例或为目标配置指定不同的 console.port / state_dir",
				cfg.LocalBaseURL(), daemonCfgPath, cfg.ConfigPath))
		}

		rem := probe.Remote
		if wantMutate {
			mCode, mRaw, mOffline, mErr := requestLocalDaemonWebAPI(cfg, http.MethodPost, "/api/config/remote", map[string]any{
				"web_key": candKey,
			})
			if mErr != nil {
				fatal(mErr)
			}
			if mOffline {
				fatal(fmt.Errorf("更新期间本地服务连接已断开，请重试"))
			}
			var mParsed struct {
				OK     bool           `json:"ok"`
				Error  string         `json:"error"`
				Remote map[string]any `json:"remote"`
			}
			if jErr := json.Unmarshal(mRaw, &mParsed); jErr != nil {
				fatal(fmt.Errorf("解析更新响应失败 (HTTP %d): %w", mCode, jErr))
			}
			if mCode != http.StatusOK || !mParsed.OK {
				msg := strings.TrimSpace(mParsed.Error)
				if msg == "" {
					msg = fmt.Sprintf("HTTP %d", mCode)
				}
				fatal(fmt.Errorf("更新失败: %s", msg))
			}
			rem = mParsed.Remote
		}

		localURL, _ := rem["local_url"].(string)
		webKey, _ := rem["web_key"].(string)
		tEnabled, _ := rem["tunnel_enabled"].(bool)
		tMode, _ := rem["tunnel_mode"].(string)
		cfgPubURL, _ := rem["tunnel_public_url"].(string)
		liveURL, liveState := "", "stopped"
		if tunMap, ok := rem["tunnel"].(map[string]any); ok {
			liveURL, _ = tunMap["public_url"].(string)
			liveState, _ = tunMap["state"].(string)
		}
		if tMode != "token" {
			cfgPubURL = ""
		}

		if *asJSON {
			emitJSON(map[string]any{
				"ok":                true,
				"daemon_online":     true,
				"updated":           wantMutate,
				"config_path":       cfg.ConfigPath,
				"local_url":         localURL,
				"web_key":           webKey,
				"tunnel_enabled":    tEnabled,
				"tunnel_mode":       tMode,
				"tunnel_state":      liveState,
				"public_url":        liveURL,
				"tunnel_public_url": cfgPubURL,
			})
			return
		}

		if wantMutate {
			fmt.Fprintln(os.Stdout, "✓ 已通过运行中的服务更新 Web Key（其他旧登录设备已失效）")
		}
		fmt.Printf("本地地址: %s\n", localURL)
		if tEnabled {
			if liveURL != "" && liveState == "connected" {
				fmt.Printf("远程域名: %s (%s · 已连接)\n", liveURL, tMode)
			} else {
				fmt.Printf("远程域名: 开启 (%s · 状态: %s)\n", tMode, liveState)
			}
		} else {
			fmt.Println("远程域名: 未开启（可在控制台「系统配置 → 远程 Web 访问」一键开启）")
		}
		fmt.Printf("Web Key : %s\n", webKey)
		return
	}

	// Offline mode: daemon confirmed not running -> safely lock, merge, and persist on disk.
	if wantMutate {
		cfg, err = config.UpdateDiskFile(*cfgPath, func(latest *config.Config) error {
			latest.Console.WebKey = candKey
			return nil
		})
		if err != nil {
			fatal(err)
		}
	} else {
		if err := cfg.EnsurePersisted(); err != nil {
			fatal(err)
		}
	}

	cc := cfg.ConsoleSnapshot()
	localURL := cc.LocalBaseURL()
	cfgPubURL := ""
	if cc.TunnelMode == "token" {
		cfgPubURL = cc.TunnelPublicURL
	}

	if *asJSON {
		emitJSON(map[string]any{
			"ok":                true,
			"daemon_online":     false,
			"updated":           wantMutate,
			"config_path":       cfg.ConfigPath,
			"local_url":         localURL,
			"web_key":           cc.WebKey,
			"tunnel_enabled":    cc.TunnelEnabled,
			"tunnel_mode":       cc.TunnelMode,
			"tunnel_state":      "stopped",
			"public_url":        "",
			"tunnel_public_url": cfgPubURL,
		})
		return
	}

	if wantMutate {
		fmt.Fprintln(os.Stdout, "✓ 已离线更新配置文件中的 Web Key")
	}
	fmt.Printf("本地地址: %s (当前后台服务未运行)\n", localURL)
	if cc.TunnelEnabled {
		if cc.TunnelMode == "token" && cfgPubURL != "" {
			fmt.Printf("远程域名: %s (固定域名模式，待服务启动后自动挂载)\n", cfgPubURL)
		} else {
			fmt.Printf("远程域名: 已配置开启 (%s 模式，待服务启动后自动挂载)\n", cc.TunnelMode)
		}
	} else {
		fmt.Println("远程域名: 未开启")
	}
	fmt.Printf("Web Key : %s\n", cc.WebKey)
}
