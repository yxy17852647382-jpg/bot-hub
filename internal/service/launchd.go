package service

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/tunnel"
)

func PlistPath() string {
	return filepath.Join(config.HomeDir(), "Library", "LaunchAgents", config.LaunchdLabel+".plist")
}

func uidDomain() string {
	return fmt.Sprintf("gui/%d", os.Getuid())
}

type AutoStartInfo struct {
	Supported bool   `json:"supported"`
	Enabled   bool   `json:"enabled"`
	Loaded    bool   `json:"loaded"`
	PlistPath string `json:"plist_path,omitempty"`
}

func IsLoaded() bool {
	if runtime.GOOS != "darwin" {
		return false
	}
	return exec.Command("launchctl", "print", uidDomain()+"/"+config.LaunchdLabel).Run() == nil
}

// GetAutoStartStatus returns the current macOS login auto-start state.
func GetAutoStartStatus(cfg *config.Config) AutoStartInfo {
	if runtime.GOOS != "darwin" {
		return AutoStartInfo{Supported: false, Enabled: false, Loaded: false}
	}
	plist := PlistPath()
	raw, err := os.ReadFile(plist)
	hasPlist := err == nil
	enabled := false
	if hasPlist {
		enabled = true
		if idx := strings.Index(string(raw), "<key>RunAtLoad</key>"); idx >= 0 {
			after := strings.TrimSpace(string(raw[idx+len("<key>RunAtLoad</key>"):]))
			if strings.HasPrefix(after, "<false/>") {
				enabled = false
			}
		}
	} else if cfg != nil && cfg.Service.AutoStart == nil {
		enabled = true
	}
	return AutoStartInfo{
		Supported: true,
		Enabled:   enabled,
		Loaded:    IsLoaded(),
		PlistPath: plist,
	}
}

// EnsureDefaultAutoStart ensures the LaunchAgent plist is installed on macOS when
// auto_start is enabled (the default), without disrupting the currently running server.
func EnsureDefaultAutoStart(cfg *config.Config) {
	if runtime.GOOS != "darwin" || !cfg.AutoStartEnabled() {
		return
	}
	if _, err := os.Stat(PlistPath()); err == nil {
		return
	}
	if _, err := Install(cfg); err == nil {
		target := uidDomain() + "/" + config.LaunchdLabel
		_ = exec.Command("launchctl", "enable", target).Run()
	}
}

// SetAutoStart toggles macOS login auto-start without killing the currently running console process.
func SetAutoStart(cfg *config.Config, enabled bool) error {
	if runtime.GOOS != "darwin" {
		return fmt.Errorf("开机自启动开关目前仅支持 macOS (darwin)")
	}
	target := uidDomain() + "/" + config.LaunchdLabel
	if enabled {
		if _, err := Install(cfg); err != nil {
			return err
		}
		_ = exec.Command("launchctl", "enable", target).Run()
		return nil
	}
	_ = exec.Command("launchctl", "disable", target).Run()
	if err := os.Remove(PlistPath()); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func Install(cfg *config.Config) (string, error) {
	if runtime.GOOS != "darwin" {
		return "", fmt.Errorf("launchd service install is supported on macOS (darwin) only")
	}
	if err := cfg.EnsureDirs(); err != nil {
		return "", err
	}
	exePath, err := os.Executable()
	if err != nil {
		return "", err
	}
	exePath, _ = filepath.EvalSymlinks(exePath)

	stdoutLog := filepath.Join(cfg.LogsDir(), "daemon.stdout.log")
	stderrLog := filepath.Join(cfg.LogsDir(), "daemon.stderr.log")
	pathEnv := buildLaunchdPath(cfg)

	plist := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>%s</string>
	<key>ProgramArguments</key>
	<array>
		<string>%s</string>
		<string>serve</string>
		<string>--config</string>
		<string>%s</string>
	</array>
	<key>WorkingDirectory</key>
	<string>%s</string>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<dict>
		<key>SuccessfulExit</key>
		<false/>
	</dict>
	<key>ThrottleInterval</key>
	<integer>5</integer>
	<key>EnvironmentVariables</key>
	<dict>
		<key>PATH</key>
		<string>%s</string>
	</dict>
	<key>StandardOutPath</key>
	<string>%s</string>
	<key>StandardErrorPath</key>
	<string>%s</string>
</dict>
</plist>
`, config.LaunchdLabel, exePath, cfg.ConfigPath, cfg.Service.BotHubRoot, pathEnv, stdoutLog, stderrLog)

	plistFile := PlistPath()
	if err := os.MkdirAll(filepath.Dir(plistFile), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(plistFile, []byte(plist), 0o644); err != nil {
		return "", err
	}
	return plistFile, nil
}

func Start(cfg *config.Config) error {
	plistFile := PlistPath()
	if _, err := os.Stat(plistFile); err != nil {
		if _, err := Install(cfg); err != nil {
			return err
		}
	}
	target := uidDomain() + "/" + config.LaunchdLabel
	_ = exec.Command("launchctl", "enable", target).Run()
	for attempt := 0; attempt < 4; attempt++ {
		if IsLoaded() {
			if err := exec.Command("launchctl", "kickstart", "-k", target).Run(); err == nil {
				return waitHealthy(cfg, 15*time.Second)
			}
			time.Sleep(500 * time.Millisecond)
			continue
		}
		out, err := exec.Command("launchctl", "bootstrap", uidDomain(), plistFile).CombinedOutput()
		if err == nil {
			return waitHealthy(cfg, 15*time.Second)
		}
		// Retry on transient launchd exit 37 (teardown still in progress)
		if attempt < 3 && strings.Contains(err.Error(), "37") {
			time.Sleep(600 * time.Millisecond)
			continue
		}
		return fmt.Errorf("launchctl bootstrap failed: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	return waitHealthy(cfg, 15*time.Second)
}

func Stop() error {
	target := uidDomain() + "/" + config.LaunchdLabel
	if !IsLoaded() {
		return nil
	}
	_ = exec.Command("launchctl", "bootout", target).Run()
	return nil
}

func Restart(cfg *config.Config) error {
	if _, err := Install(cfg); err != nil {
		return err
	}
	tunnel.PrepareRestart(cfg)
	_ = Stop()
	time.Sleep(500 * time.Millisecond)
	return Start(cfg)
}

func Uninstall() error {
	target := uidDomain() + "/" + config.LaunchdLabel
	_ = exec.Command("launchctl", "disable", target).Run()
	_ = Stop()
	return os.Remove(PlistPath())
}

func waitHealthy(cfg *config.Config, timeout time.Duration) error {
	url := cfg.LocalBaseURL() + "/api/status"
	client := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			Proxy: nil, // bypass system proxy for loopback
		},
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(400 * time.Millisecond)
	}
	return fmt.Errorf("daemon started but %s did not respond healthy within %s", url, timeout)
}

func buildLaunchdPath(cfg *config.Config) string {
	home := config.HomeDir()
	seen := map[string]struct{}{}
	var parts []string
	add := func(dir string) {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			return
		}
		if _, ok := seen[dir]; ok {
			return
		}
		seen[dir] = struct{}{}
		parts = append(parts, dir)
	}
	if cfg != nil {
		bins := cfg.BinariesSnapshot()
		for _, b := range []string{bins.Codex, bins.Claude, bins.Antigravity, bins.Dws} {
			if strings.TrimSpace(b) != "" {
				add(filepath.Dir(config.ExpandPath(b)))
			}
		}
	}
	// Also include current PATH entries if present
	for _, p := range filepath.SplitList(os.Getenv("PATH")) {
		add(p)
	}
	for _, d := range []string{
		"/Applications/Orca.app/Contents/Resources/bin",
		filepath.Join(home, ".local", "bin"),
		"/opt/homebrew/bin",
		"/usr/local/bin",
		"/usr/bin",
		"/bin",
	} {
		add(d)
	}
	return strings.Join(parts, ":")
}

type DoctorReport struct {
	OK                   bool              `json:"ok"`
	OS                   string            `json:"os"`
	Arch                 string            `json:"arch"`
	ConfigPath           string            `json:"config_path"`
	ConfigExists         bool              `json:"config_exists"`
	FeishuReady          bool              `json:"feishu_ready"`
	DingTalkReady        bool              `json:"dingtalk_ready"`
	Engines              map[string]string `json:"engines"`
	EngineAuth           map[string]bool   `json:"engine_auth"`
	AvailableCount       int               `json:"available_engines"`
	AuthenticatedEngines int               `json:"authenticated_engines"`
	OrcaAvailable        bool              `json:"orca_available"`
	ServiceLoaded        bool              `json:"service_loaded"`
	ServiceLabel         string            `json:"service_label"`
	ConsoleURL           string            `json:"console_url"`
	NextSteps            []string          `json:"next_steps"`
}

func RunDoctor(cfg *config.Config) DoctorReport {
	_, cfgErr := os.Stat(cfg.ConfigPath)
	engines := map[string]string{
		config.EngineCodex:       config.DetectBinary("codex"),
		config.EngineAntigravity: config.DetectBinary("agy"),
		config.EngineClaude:      config.DetectBinary("claude"),
	}
	bins := cfg.BinariesSnapshot()
	if bins.Codex != "" {
		engines[config.EngineCodex] = bins.Codex
	}
	if bins.Antigravity != "" {
		engines[config.EngineAntigravity] = bins.Antigravity
	}
	if bins.Claude != "" {
		engines[config.EngineClaude] = bins.Claude
	}
	avail := 0
	authed := 0
	engineAuth := make(map[string]bool, len(engines))
	var unauthedCmds []string
	for _, eng := range []string{config.EngineCodex, config.EngineClaude, config.EngineAntigravity} {
		p := engines[eng]
		if p == "" {
			continue
		}
		avail++
		st := executor.ProbeEngineAuth(context.Background(), cfg, eng, p, true)
		engineAuth[eng] = st.Authenticated
		if st.Authenticated {
			authed++
		} else if st.LoginCommand != "" {
			unauthedCmds = append(unauthedCmds, "`"+st.LoginCommand+"`")
		}
	}
	orcaBin := bins.Orca
	if orcaBin == "" {
		orcaBin = config.DetectBinary("orca", "/Applications/Orca.app/Contents/Resources/bin/orca")
	}
	feishuReady := false
	dingtalkReady := false
	for _, b := range cfg.BotsSnapshot() {
		if b.AppID == "" || b.AppSecret == "" {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(b.Platform), "dingtalk") {
			dingtalkReady = true
		} else {
			feishuReady = true
		}
	}
	anyBotReady := feishuReady || dingtalkReady

	var next []string
	if avail == 0 {
		next = append(next, "至少安装一个 Agent CLI：codex、claude 或 agy")
	} else if authed == 0 && len(unauthedCmds) > 0 {
		next = append(next, "已安装的 Agent CLI 尚未登录，请在终端完成登录："+strings.Join(unauthedCmds, " / "))
	}
	if !anyBotReady {
		next = append(next, "运行 `bot-hub feishu setup` 或 `bot-hub dingtalk setup` 扫码创建机器人（也可使用 `bind` 手动绑定凭证）")
	}
	loaded := IsLoaded()
	if anyBotReady && !loaded {
		next = append(next, "运行 `bot-hub service install && bot-hub service start` 启动后台守护服务")
	}

	return DoctorReport{
		OK:                   authed > 0 && anyBotReady,
		OS:                   runtime.GOOS,
		Arch:                 runtime.GOARCH,
		ConfigPath:           cfg.ConfigPath,
		ConfigExists:         cfgErr == nil,
		FeishuReady:          feishuReady,
		DingTalkReady:        dingtalkReady,
		Engines:              engines,
		EngineAuth:           engineAuth,
		AvailableCount:       avail,
		AuthenticatedEngines: authed,
		OrcaAvailable:        orcaBin != "",
		ServiceLoaded:        loaded,
		ServiceLabel:         config.LaunchdLabel,
		ConsoleURL:           cfg.LocalBaseURL(),
		NextSteps:            next,
	}
}
