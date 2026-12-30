package config

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/BurntSushi/toml"
)

const (
	LaunchdLabel = "com.agent.bridge.bot-hub"

	EngineCodex       = "codex"
	EngineAntigravity = "antigravity"
	EngineClaude      = "claude"
)

var (
	BotAvatarPresets = []string{
		"orange-diamond", "emerald-square", "violet-cloud", "sky-diamond",
		"coral-cloud", "amber-square", "teal-hex", "indigo-pill",
		"rose-clover", "lime-cloud", "cobalt-square", "peach-hex",
	}
	ValidEngines       = []string{EngineCodex, EngineAntigravity, EngineClaude}
	GroupRoles         = []string{"work_mentions", "work_follow", "work_active", "casual_mention", "casual_follow", "casual_active", "ignore"}
	LocalProxyFallback = []int{7901, 7890, 7897, 1087}
	sanRe              = regexp.MustCompile(`[^a-z0-9_-]+`)
	ioMu               sync.Mutex
)

// Config is the clean, single-architecture configuration for bot-hub.
// No legacy runtime_mode, no old cache/orca-sandbox paths, no hardcoded personal names.
type Config struct {
	mu sync.RWMutex `toml:"-" json:"-"`

	ConfigPath string `toml:"-" json:"config_path"`

	Service  ServiceConfig  `toml:"service" json:"service"`
	Feishu   FeishuConfig   `toml:"feishu" json:"feishu"`
	Owner    OwnerConfig    `toml:"owner" json:"owner"`
	Console  ConsoleConfig  `toml:"console" json:"console"`
	Engines  EnginesConfig  `toml:"engines" json:"engines"`
	Binaries BinariesConfig `toml:"binaries" json:"binaries"`
	Proxy    ProxyConfig    `toml:"proxy" json:"proxy"`
	Policy   PolicyConfig   `toml:"policy" json:"policy"`
	Memes    MemesConfig    `toml:"memes" json:"memes"`
	Bots     []BotConfig    `toml:"bots" json:"bots"`
}

type ServiceConfig struct {
	StateDir         string `toml:"state_dir" json:"state_dir"`
	BotHubRoot       string `toml:"bot_hub_root" json:"bot_hub_root"`
	DefaultWorkspace string `toml:"default_workspace" json:"default_workspace"`
	AssistantName    string `toml:"assistant_name" json:"assistant_name"`
	UpdateRepo       string `toml:"update_repo" json:"update_repo"`
	PersistConfig    bool   `toml:"persist_config" json:"persist_config"`
	AutoStart        *bool  `toml:"auto_start,omitempty" json:"auto_start"`
}

// AutoStartEnabled reports whether login auto-start is enabled (defaults to true).
func (c *Config) AutoStartEnabled() bool {
	if c == nil {
		return true
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Service.AutoStart == nil || *c.Service.AutoStart
}

type FeishuConfig struct {
	AppID     string `toml:"app_id" json:"app_id"`
	AppSecret string `toml:"app_secret" json:"app_secret"`
	Brand     string `toml:"brand" json:"brand"` // "feishu" or "lark"
	BotOpenID string `toml:"bot_open_id" json:"bot_open_id"`
}

type OwnerConfig struct {
	OpenID string `toml:"open_id" json:"open_id"`
	Name   string `toml:"name" json:"name"`
}

type ConsoleConfig struct {
	Host              string `toml:"host" json:"host"`
	Port              int    `toml:"port" json:"port"`
	WebKey            string `toml:"web_key" json:"-"`
	TunnelEnabled     bool   `toml:"tunnel_enabled" json:"tunnel_enabled"`
	TunnelMode        string `toml:"tunnel_mode" json:"tunnel_mode"` // "quick" | "token"
	TunnelToken       string `toml:"tunnel_token" json:"-"`
	TunnelPublicURL   string `toml:"tunnel_public_url" json:"tunnel_public_url"`
	TunnelNotifyOwner *bool  `toml:"tunnel_notify_owner,omitempty" json:"tunnel_notify_owner"`
}

func (cc ConsoleConfig) NotifyOwnerEnabled() bool {
	return cc.TunnelNotifyOwner == nil || *cc.TunnelNotifyOwner
}

// LocalHostPort resolves the loopback/LAN target address for local daemon clients and cloudflared.
// Wildcard bind addresses ("", "0.0.0.0", "::", "[::]") map to 127.0.0.1; specific bind IPs are preserved.
func (cc ConsoleConfig) LocalHostPort() string {
	host := strings.Trim(strings.TrimSpace(cc.Host), "[]")
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	port := cc.Port
	if port <= 0 {
		port = 8766
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}

func (cc ConsoleConfig) LocalBaseURL() string {
	return "http://" + cc.LocalHostPort()
}

func (c *Config) LocalBaseURL() string {
	return c.ConsoleSnapshot().LocalBaseURL()
}

func cloneConsoleConfig(cc ConsoleConfig) ConsoleConfig {
	if cc.TunnelNotifyOwner != nil {
		v := *cc.TunnelNotifyOwner
		cc.TunnelNotifyOwner = &v
	}
	return cc
}

// ConsoleSnapshot returns a thread-safe value copy of ConsoleConfig.
func (c *Config) ConsoleSnapshot() ConsoleConfig {
	if c == nil {
		return ConsoleConfig{Host: "127.0.0.1", Port: 8766, TunnelMode: "quick"}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return cloneConsoleConfig(c.Console)
}

// ProxySnapshot returns a thread-safe value copy of ProxyConfig.
// 读取时取副本，避免后台处理与控制台热更新共享可变配置。
func (c *Config) PolicySnapshot() PolicyConfig {
	c.mu.RLock()
	defer c.mu.RUnlock()
	p := c.Policy
	p.PrivacyDenyPaths = slices.Clone(p.PrivacyDenyPaths)
	return p
}
func (c *Config) ServiceSnapshot() ServiceConfig {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s := c.Service
	if s.AutoStart != nil {
		v := *s.AutoStart
		s.AutoStart = &v
	}
	return s
}
func (c *Config) MemesSnapshot() MemesConfig {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Memes
}

func (c *Config) ProxySnapshot() ProxyConfig {
	if c == nil {
		return ProxyConfig{NoProxy: DefaultNoProxy}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Proxy
}

// 在配置内部遮盖密钥及角色原文，避免把整份私人配置复制给调用方。
func (c *Config) RedactPrivateValues(text string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	hide := func(value string) {
		if value != "" && strings.Contains(text, value) {
			text = strings.ReplaceAll(text, value, "[REDACTED_SECRET]")
		}
	}
	for _, b := range c.Bots {
		role := b.customRole()
		if len(role) >= 8 || text == role {
			hide(role)
			if strings.Contains(role, "\n") {
				hide(strings.ReplaceAll(role, "\n", `\n`))
			}
		}
		if secret := strings.TrimSpace(b.AppSecret); len(secret) >= 8 {
			hide(secret)
		}
	}
	if secret := strings.TrimSpace(c.Feishu.AppSecret); len(secret) >= 8 {
		hide(secret)
	}
	for _, secret := range []string{c.Console.TunnelToken, c.Memes.MemeCubToken, c.Memes.KlipyAPIKey, c.Memes.RuseoAPIKey, c.Memes.ApiHZKey} {
		if len(secret) >= 8 {
			hide(secret)
		}
	}
	hide(c.Console.WebKey)
	return text
}

// 隐私路径变化后，已有原生会话不得复用旧的进程权限。
func (c *Config) PrivacyPaths() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return append([]string(nil), c.Policy.PrivacyDenyPaths...)
}

// 非主人执行器始终隔离宿主账号、角色与运行记录。用户配置只能增加自己的保护目录。
func (c *Config) ExecutionPrivacyPaths() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	paths := slices.Clone(c.Policy.PrivacyDenyPaths)
	paths = append(paths, c.ConfigPath, c.Service.StateDir)
	if root := c.Service.BotHubRoot; root != "" {
		paths = append(paths, filepath.Join(root, "backups"), filepath.Join(root, "logs"))
		for _, bot := range c.Bots {
			paths = append(paths, filepath.Join(root, "bots", SanitizeBotID(bot.BotID), "ROLE.md"))
		}
	}
	return paths
}

// BinariesSnapshot returns a thread-safe value copy of BinariesConfig.
func (c *Config) BinariesSnapshot() BinariesConfig {
	if c == nil {
		return BinariesConfig{}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Binaries
}

// TunnelNotifyOwnerEnabled reports whether quick-tunnel URL updates should DM the owner (defaults to true).
func (c *Config) TunnelNotifyOwnerEnabled() bool {
	return c.ConsoleSnapshot().NotifyOwnerEnabled()
}

// CurrentWebKey returns the active Web Console key under read lock.
func (c *Config) CurrentWebKey() string {
	return c.ConsoleSnapshot().WebKey
}

const webKeyAlphabet = "abcdefghijkmnpqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789"

// GenerateWebKey creates a human-friendly, double-click-selectable random Web Key without ambiguous glyphs.
func GenerateWebKey() string {
	buf := make([]byte, 20)
	_, _ = rand.Read(buf)
	out := make([]byte, 20)
	for i, b := range buf {
		out[i] = webKeyAlphabet[int(b)%len(webKeyAlphabet)]
	}
	return "bhk_" + string(out)
}

type EnginesConfig struct {
	RouterAgent  string `toml:"router_agent" json:"router_agent"`
	RouterModel  string `toml:"router_model" json:"router_model"`
	RouterEffort string `toml:"router_effort" json:"router_effort"`
	RouterFast   bool   `toml:"router_fast" json:"router_fast"`

	ReadAgent  string `toml:"read_agent" json:"read_agent"`
	ReadModel  string `toml:"read_model" json:"read_model"`
	ReadEffort string `toml:"read_effort" json:"read_effort"`
	ReadFast   bool   `toml:"read_fast" json:"read_fast"`

	WriteAgent  string `toml:"write_agent" json:"write_agent"`
	WriteModel  string `toml:"write_model" json:"write_model"`
	WriteEffort string `toml:"write_effort" json:"write_effort"`
	WriteFast   bool   `toml:"write_fast" json:"write_fast"`
}

type BinariesConfig struct {
	Codex       string `toml:"codex" json:"codex"`
	Antigravity string `toml:"antigravity" json:"antigravity"`
	Claude      string `toml:"claude" json:"claude"`
	Orca        string `toml:"orca" json:"orca"`               // Optional: only used for on-demand desktop takeover
	Dws         string `toml:"dws" json:"dws"`                 // Optional: official DingTalk Workspace CLI (dws) for personal custody
	Cloudflared string `toml:"cloudflared" json:"cloudflared"` // Optional: Cloudflare Tunnel binary for remote HTTPS console access
}

type ProxyConfig struct {
	HTTPProxy  string `toml:"http_proxy" json:"http_proxy"`
	HTTPSProxy string `toml:"https_proxy" json:"https_proxy"`
	NoProxy    string `toml:"no_proxy" json:"no_proxy"`
}

// ResolveEffectiveProxy returns the active HTTP/HTTPS proxy URL, whether it came from local port auto-detection,
// and the effective NO_PROXY list. Shared across executor, updater, and tunnel manager.
func ResolveEffectiveProxy(c *Config) (proxyURL string, autoDetected bool, noProxy string) {
	if c != nil {
		px := c.ProxySnapshot()
		proxyURL = strings.TrimSpace(px.HTTPSProxy)
		if proxyURL == "" {
			proxyURL = strings.TrimSpace(px.HTTPProxy)
		}
		noProxy = strings.TrimSpace(px.NoProxy)
	}
	if noProxy == "" {
		for _, k := range []string{"NO_PROXY", "no_proxy"} {
			if v := strings.TrimSpace(os.Getenv(k)); v != "" {
				noProxy = v
				break
			}
		}
	}
	if noProxy == "" {
		noProxy = DefaultNoProxy
	}
	if proxyURL == "" {
		for _, k := range []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"} {
			if v := strings.TrimSpace(os.Getenv(k)); v != "" {
				proxyURL = v
				break
			}
		}
	}
	if proxyURL == "" {
		for _, port := range LocalProxyFallback {
			addr := fmt.Sprintf("127.0.0.1:%d", port)
			if conn, err := net.DialTimeout("tcp", addr, 150*time.Millisecond); err == nil {
				_ = conn.Close()
				proxyURL = "http://" + addr
				autoDetected = true
				break
			}
		}
	}
	if proxyURL != "" && !strings.Contains(proxyURL, "://") {
		proxyURL = "http://" + proxyURL
	}
	return proxyURL, autoDetected, noProxy
}

// ShouldBypassProxy evaluates whether targetHost (host or host:port) matches a comma-separated NO_PROXY list.
func ShouldBypassProxy(targetHost, noProxy string) bool {
	host := strings.TrimSpace(targetHost)
	port := ""
	if h, p, err := net.SplitHostPort(host); err == nil {
		host = h
		port = p
	}
	host = strings.Trim(strings.ToLower(host), "[]")
	if host == "" {
		return false
	}
	if host == "localhost" || host == "127.0.0.1" || host == "::1" {
		return true
	}
	ip := net.ParseIP(host)
	for _, rawRule := range strings.Split(noProxy, ",") {
		rule := strings.ToLower(strings.TrimSpace(rawRule))
		if rule == "" {
			continue
		}
		if rule == "*" {
			return true
		}
		if ip != nil && strings.Contains(rule, "/") {
			if _, cidr, err := net.ParseCIDR(rule); err == nil && cidr.Contains(ip) {
				return true
			}
			continue
		}
		ruleHost := rule
		rulePort := ""
		if strings.Count(rule, ":") == 1 && !strings.HasPrefix(rule, "[") {
			if rh, rp, err := net.SplitHostPort(rule); err == nil {
				ruleHost = rh
				rulePort = rp
			}
		} else if strings.HasPrefix(rule, "[") {
			if rh, rp, err := net.SplitHostPort(rule); err == nil {
				ruleHost = strings.Trim(rh, "[]")
				rulePort = rp
			}
		}
		ruleHost = strings.Trim(ruleHost, "[]")
		if rulePort != "" && port != "" && rulePort != port {
			continue
		}
		if rulePort != "" && port == "" {
			continue
		}
		if host == ruleHost {
			return true
		}
		trimmed := strings.TrimPrefix(ruleHost, ".")
		if trimmed != "" && ip == nil {
			if host == trimmed || strings.HasSuffix(host, "."+trimmed) {
				return true
			}
		}
	}
	return false
}

// BuildProxyFunc constructs an http.Transport Proxy callback for a pre-resolved proxy URL and NO_PROXY list.
// Returns (nil, nil) ONLY when proxyURL is empty; returns a non-nil error if proxyURL is malformed so callers never silently fall back to direct egress.
func BuildProxyFunc(proxyURL, noProxy string) (func(*http.Request) (*url.URL, error), error) {
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" {
		return nil, nil
	}
	parsed, err := url.Parse(proxyURL)
	if err != nil || parsed.Host == "" {
		return nil, fmt.Errorf("无效的网络代理地址 %q", proxyURL)
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "socks5", "socks5h":
	default:
		return nil, fmt.Errorf("不支持的代理协议 %q（仅支持 http/https/socks5）", parsed.Scheme)
	}
	if h := parsed.Hostname(); h == "" {
		return nil, fmt.Errorf("无效的网络代理主机 %q", proxyURL)
	}
	return func(req *http.Request) (*url.URL, error) {
		if req == nil || req.URL == nil {
			return parsed, nil
		}
		target := req.URL.Host
		if _, _, splitErr := net.SplitHostPort(target); splitErr != nil {
			switch strings.ToLower(req.URL.Scheme) {
			case "https", "wss":
				target = net.JoinHostPort(req.URL.Hostname(), "443")
			case "http", "ws":
				target = net.JoinHostPort(req.URL.Hostname(), "80")
			}
		}
		if ShouldBypassProxy(target, noProxy) {
			return nil, nil
		}
		return parsed, nil
	}, nil
}

type MemesConfig struct {
	Enabled        bool   `toml:"enabled" json:"enabled"`
	Strategy       string `toml:"strategy" json:"strategy"` // "weighted" | "round_robin" | "fallback"
	LocalWeight    int    `toml:"local_weight" json:"local_weight"`
	OnlineWeight   int    `toml:"online_weight" json:"online_weight"`
	OnlineProvider string `toml:"online_provider" json:"online_provider"` // "memecub" | "klipy" | "ruseo" | "apihz"
	MemeCubToken   string `toml:"memecub_token" json:"-"`
	KlipyAPIKey    string `toml:"klipy_api_key" json:"-"`
	RuseoAPIKey    string `toml:"ruseo_api_key" json:"-"`
	ApiHZID        string `toml:"apihz_id" json:"apihz_id"`
	ApiHZKey       string `toml:"apihz_key" json:"-"`
}

type PolicyConfig struct {
	Enabled              bool     `toml:"enabled" json:"enabled"`
	EnableRead           bool     `toml:"enable_read" json:"enable_read"`
	EnableWrite          bool     `toml:"enable_write" json:"enable_write"`
	EnableCasual         bool     `toml:"enable_casual" json:"enable_casual"`
	DebounceSeconds      float64  `toml:"debounce_seconds" json:"debounce_seconds"`
	ApprovalTTLSeconds   int      `toml:"approval_ttl_seconds" json:"approval_ttl_seconds"`
	ApprovalNotifyMode   string   `toml:"approval_notify_mode" json:"approval_notify_mode"` // "card" | "off"
	TypingAckEnabled     bool     `toml:"typing_ack_enabled" json:"typing_ack_enabled"`
	TypingAckEmoji       string   `toml:"typing_ack_emoji" json:"typing_ack_emoji"`
	DefaultGroupRole     string   `toml:"default_group_role" json:"default_group_role"`
	PrivacyDenyPaths     []string `toml:"privacy_deny_paths" json:"privacy_deny_paths"`
	WorkTimeoutSeconds   int      `toml:"work_timeout_seconds" json:"work_timeout_seconds"`
	ReadConcurrency      int      `toml:"read_concurrency" json:"read_concurrency"`
	WriteConcurrency     int      `toml:"write_concurrency" json:"write_concurrency"`
	P2PSessionTTLMinutes int      `toml:"p2p_session_ttl_minutes" json:"p2p_session_ttl_minutes"`
}

type GroupRule struct {
	ChatID string `toml:"chat_id" json:"chat_id"`
	Name   string `toml:"name" json:"name"`
	Role   string `toml:"role" json:"role"`
}

// 只接受控制台支持的群策略。未知值不启用跟进、免点名或闲聊。
func groupRole(value, fallback string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return fallback
	}
	if !slices.Contains(GroupRoles, value) {
		return "work_mentions"
	}
	return value
}

// 机器人与托管使用同一份群设置，直接按聊天 ID 查找。
func (b BotConfig) GroupFor(chatID string) GroupRule {
	for _, g := range b.Groups {
		if g.ChatID == chatID {
			g.Role = groupRole(g.Role, "work_mentions")
			return g
		}
	}
	return GroupRule{ChatID: chatID, Role: groupRole(b.DefaultGroupRole, "work_follow")}
}

type MemeWeights struct {
	Local   int `toml:"local" json:"local"`
	Memecub int `toml:"memecub" json:"memecub"`
}

type BotConfig struct {
	// 只用于接收新建或旧配置中的初始角色，写入 ROLE.md 后清空。运行时角色不参与序列化。
	role             string
	RolePrompt       *string      `toml:"role_prompt,omitempty" json:"-"`
	BotID            string       `toml:"bot_id" json:"bot_id"`
	Name             string       `toml:"name" json:"name"`
	Enabled          *bool        `toml:"enabled,omitempty" json:"enabled"`
	Platform         string       `toml:"platform" json:"platform"` // "feishu" (default) | "dingtalk" | "weixin"
	Avatar           string       `toml:"avatar" json:"avatar"`
	IsPrimary        bool         `toml:"is_primary" json:"is_primary"`
	AppID            string       `toml:"app_id" json:"bot_app_id"`
	AppSecret        string       `toml:"app_secret" json:"bot_app_secret,omitempty"`
	HasAppSecret     bool         `toml:"-" json:"has_app_secret"`
	Connected        bool         `toml:"-" json:"connected"`
	Brand            string       `toml:"brand" json:"brand"`
	BotOpenID        string       `toml:"bot_open_id" json:"bot_open_id"`
	RobotCode        string       `toml:"robot_code" json:"robot_code"`
	CardTemplateID   string       `toml:"card_template_id" json:"card_template_id"`
	OwnerOpenID      string       `toml:"owner_open_id" json:"owner_open_id"`
	OwnerName        string       `toml:"owner_name" json:"owner_name"`
	WorkspaceRoot    string       `toml:"workspace_root" json:"workspace_root"`
	ConsultProject   string       `toml:"consult_project" json:"consult_project"`
	EnableRead       bool         `toml:"enable_read" json:"enable_read"`
	EnableWrite      bool         `toml:"enable_write" json:"enable_write"`
	EnableCasual     bool         `toml:"enable_casual" json:"enable_casual"`
	DefaultGroupRole string       `toml:"default_group_role" json:"default_group_role"`
	RouterAgent      string       `toml:"router_agent" json:"router_agent"`
	RouterModel      string       `toml:"router_model" json:"router_model"`
	RouterEffort     string       `toml:"router_effort" json:"router_effort"`
	RouterFast       bool         `toml:"router_fast" json:"router_fast"`
	ReadAgent        string       `toml:"read_agent" json:"read_agent"`
	ReadModel        string       `toml:"read_model" json:"read_model"`
	ReadEffort       string       `toml:"read_effort" json:"read_effort"`
	ReadFast         bool         `toml:"read_fast" json:"read_fast"`
	WriteAgent       string       `toml:"write_agent" json:"write_agent"`
	WriteModel       string       `toml:"write_model" json:"write_model"`
	WriteEffort      string       `toml:"write_effort" json:"write_effort"`
	WriteFast        bool         `toml:"write_fast" json:"write_fast"`
	NotifyOwnerDM    *bool        `toml:"notify_owner_dm" json:"notify_owner_dm"`
	ActionTTLSeconds int          `toml:"action_ttl_seconds" json:"action_ttl_seconds"`
	MemesEnabled     *bool        `toml:"memes_enabled" json:"memes_enabled"`
	MemeStrategy     string       `toml:"meme_strategy" json:"meme_strategy"`
	MemeWeights      *MemeWeights `toml:"meme_weights" json:"meme_weights"`
	Groups           []GroupRule  `toml:"groups" json:"groups"`
}

// IsEnabled reports whether this bot is enabled (defaults to true when unset).
func (b BotConfig) IsEnabled() bool {
	return b.Enabled == nil || *b.Enabled
}

func boolPtr(v bool) *bool { return &v }

func HomeDir() string {
	h, err := os.UserHomeDir()
	if err != nil || h == "" {
		return "."
	}
	return h
}

func ExpandPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if p == "~" {
		return HomeDir()
	}
	if strings.HasPrefix(p, "~/") {
		return filepath.Join(HomeDir(), p[2:])
	}
	return p
}

func DefaultBotHubRoot() string {
	return filepath.Join(HomeDir(), ".bot-hub")
}

func DefaultConfigPath() string {
	if env := strings.TrimSpace(os.Getenv("BOT_HUB_CONFIG")); env != "" {
		return ExpandPath(env)
	}
	return filepath.Join(DefaultBotHubRoot(), "config.toml")
}

func SanitizeBotID(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = sanRe.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-_")
	if s == "" {
		return "main"
	}
	if len(s) > 40 {
		return s[:40]
	}
	return s
}

func NormalizeEngine(raw, fallback string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "codex":
		return EngineCodex
	case "agy", "antigravity":
		return EngineAntigravity
	case "claude", "claude-code":
		return EngineClaude
	}
	if fallback != "" {
		return fallback
	}
	return EngineCodex
}

func DefaultModelForEngine(engine string) string {
	switch NormalizeEngine(engine, EngineCodex) {
	case EngineAntigravity:
		return "gemini-4-neon-high"
	case EngineClaude:
		return "claude-sonnet-4-6"
	default:
		return "gpt-5.4"
	}
}

// IsExecutableFile reports whether path exists as a non-directory file with execute permission bits.
func IsExecutableFile(p string) bool {
	p = ExpandPath(p)
	if p == "" {
		return false
	}
	info, err := os.Stat(p)
	if err != nil || info.IsDir() {
		return false
	}
	return info.Mode().Perm()&0o111 != 0
}

func DetectBinary(name string, extraCandidates ...string) string {
	if p, err := exec.LookPath(name); err == nil && IsExecutableFile(p) {
		return p
	}
	home := HomeDir()
	candidates := append([]string{
		filepath.Join(home, ".local", "bin", name),
		filepath.Join("/opt/homebrew/bin", name),
		filepath.Join("/usr/local/bin", name),
	}, extraCandidates...)
	for _, c := range candidates {
		c = ExpandPath(c)
		if IsExecutableFile(c) {
			return c
		}
	}
	return ""
}

const DefaultNoProxy = "127.0.0.1,localhost,::1,.feishu.cn,.larksuite.com,.larkoffice.com,.dingtalk.com"

func DefaultPrivacyDenyPaths() []string {
	return []string{
		"~/.ssh",
		"~/.aws",
		"~/.gnupg",
		"~/.bot-hub/config.toml",
		"~/.bot-hub/state",
	}
}

func DefaultConfig() *Config {
	root := DefaultBotHubRoot()
	wsDefault := filepath.Join(HomeDir(), "workspace")
	codexBin := DetectBinary("codex")
	agyBin := DetectBinary("agy")
	claudeBin := DetectBinary("claude")
	orcaBin := DetectBinary("orca", "/Applications/Orca.app/Contents/Resources/bin/orca")

	// Pick best available default engine automatically
	defaultEngine := EngineCodex
	if codexBin == "" && claudeBin != "" {
		defaultEngine = EngineClaude
	} else if codexBin == "" && agyBin != "" {
		defaultEngine = EngineAntigravity
	}
	defaultModel := DefaultModelForEngine(defaultEngine)

	cfg := &Config{
		ConfigPath: DefaultConfigPath(),
		Service: ServiceConfig{
			StateDir:         filepath.Join(root, "state"),
			BotHubRoot:       root,
			DefaultWorkspace: wsDefault,
			AssistantName:    "BotHub",
			PersistConfig:    true,
		},
		Feishu: FeishuConfig{
			Brand: "feishu",
		},
		Owner: OwnerConfig{
			Name: "Owner",
		},
		Console: ConsoleConfig{
			Host: "127.0.0.1",
			Port: 8766,
		},
		Engines: EnginesConfig{
			RouterAgent:  defaultEngine,
			RouterModel:  defaultModel,
			RouterEffort: "low",
			ReadAgent:    defaultEngine,
			ReadModel:    defaultModel,
			ReadEffort:   "medium",
			WriteAgent:   defaultEngine,
			WriteModel:   defaultModel,
			WriteEffort:  "high",
		},
		Binaries: BinariesConfig{
			Codex:       codexBin,
			Antigravity: agyBin,
			Claude:      claudeBin,
			Orca:        orcaBin,
		},
		Proxy: ProxyConfig{
			NoProxy: DefaultNoProxy,
		},
		Policy: PolicyConfig{
			Enabled:              true,
			EnableRead:           true,
			EnableWrite:          true,
			EnableCasual:         false,
			DebounceSeconds:      2.0,
			ApprovalTTLSeconds:   86400,
			ApprovalNotifyMode:   "card",
			TypingAckEnabled:     true,
			TypingAckEmoji:       "Typing",
			DefaultGroupRole:     "work_follow",
			PrivacyDenyPaths:     DefaultPrivacyDenyPaths(),
			WorkTimeoutSeconds:   1800,
			ReadConcurrency:      4,
			WriteConcurrency:     1,
			P2PSessionTTLMinutes: 0, // 0 = 永不空闲过期（与 cc-connect 一致，通过 /new 或「新话题」手动重置）
		},
		Memes: MemesConfig{
			Enabled:        true,
			Strategy:       "weighted",
			LocalWeight:    3,
			OnlineWeight:   1,
			OnlineProvider: "memecub",
		},
	}
	cfg.Normalize()
	return cfg
}

func Load(path string) (*Config, error) {
	if strings.TrimSpace(path) == "" {
		path = DefaultConfigPath()
	}
	path = ExpandPath(path)
	cfg := DefaultConfig()
	cfg.ConfigPath = path

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, nil
		}
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	if _, err := toml.Decode(string(data), cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	cfg.ConfigPath = path
	cfg.Normalize()
	_, err = cfg.loadRoles()
	return cfg, err
}

func withConfigFileLock(configPath string, fn func() error) error {
	dir := filepath.Dir(configPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("mkdir config dir: %w", err)
	}
	lockPath := filepath.Join(dir, ".config.lock")
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open config lock: %w", err)
	}
	defer lf.Close()
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX); err != nil {
		return fmt.Errorf("acquire config lock: %w", err)
	}
	defer func() { _ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN) }()
	return fn()
}

func writeConfigBytesAtomic(path string, content []byte) error {
	dir := filepath.Dir(path)
	tmpFile, err := os.CreateTemp(dir, ".config.toml.*.tmp")
	if err != nil {
		return fmt.Errorf("create temp config: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmpFile.Write(content); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("write temp config: %w", err)
	}
	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (c *Config) saveLocked() error {
	c.normalizeLocked()
	// 先原子保存私有角色，成功后才移除原配置中的内联值。
	for i := range c.Bots {
		b := &c.Bots[i]
		if b.RolePrompt != nil {
			if err := c.writeRole(b, *b.RolePrompt); err != nil {
				return err
			}
		}
	}
	path := c.ConfigPath
	if path == "" {
		path = DefaultConfigPath()
		c.ConfigPath = path
	}
	var buf bytes.Buffer
	enc := toml.NewEncoder(&buf)
	if err := enc.Encode(c); err != nil {
		return fmt.Errorf("encode toml: %w", err)
	}
	return writeConfigBytesAtomic(path, buf.Bytes())
}

func cloneBotsSlice(src []BotConfig) []BotConfig {
	if src == nil {
		return nil
	}
	out := make([]BotConfig, len(src))
	for i, b := range src {
		out[i] = cloneBot(b)
	}
	return out
}

func (c *Config) applySelectiveDiffLocked(cand *Config) {
	c.Console = cloneConsoleConfig(cand.Console)
	c.Proxy = cand.Proxy
	c.Binaries = cand.Binaries
	c.Bots = cloneBotsSlice(cand.Bots)
	if c.Feishu != cand.Feishu {
		c.Feishu = cand.Feishu
	}
	if c.Owner != cand.Owner {
		c.Owner = cand.Owner
	}
	if c.Engines != cand.Engines {
		c.Engines = cand.Engines
	}
	if c.Memes != cand.Memes {
		c.Memes = cand.Memes
	}
	if c.Service.UpdateRepo != cand.Service.UpdateRepo {
		c.Service.UpdateRepo = cand.Service.UpdateRepo
	}
	if c.Service.DefaultWorkspace != cand.Service.DefaultWorkspace {
		c.Service.DefaultWorkspace = cand.Service.DefaultWorkspace
	}
	if (c.Service.AutoStart == nil) != (cand.Service.AutoStart == nil) ||
		(cand.Service.AutoStart != nil && *c.Service.AutoStart != *cand.Service.AutoStart) {
		if cand.Service.AutoStart != nil {
			v := *cand.Service.AutoStart
			c.Service.AutoStart = &v
		} else {
			c.Service.AutoStart = nil
		}
	}
	if c.Policy.Enabled != cand.Policy.Enabled {
		c.Policy.Enabled = cand.Policy.Enabled
	}
	if c.Policy.ApprovalNotifyMode != cand.Policy.ApprovalNotifyMode {
		c.Policy.ApprovalNotifyMode = cand.Policy.ApprovalNotifyMode
	}
	if c.Policy.TypingAckEnabled != cand.Policy.TypingAckEnabled {
		c.Policy.TypingAckEnabled = cand.Policy.TypingAckEnabled
	}
	if !equalStringSlices(c.Policy.PrivacyDenyPaths, cand.Policy.PrivacyDenyPaths) {
		cp := make([]string, len(cand.Policy.PrivacyDenyPaths))
		copy(cp, cand.Policy.PrivacyDenyPaths)
		c.Policy.PrivacyDenyPaths = cp
	}
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
func (c *Config) copyDataFromLocked(src *Config) {
	c.ConfigPath = src.ConfigPath
	c.Service = src.Service
	if src.Service.AutoStart != nil {
		v := *src.Service.AutoStart
		c.Service.AutoStart = &v
	}
	c.Feishu = src.Feishu
	c.Owner = src.Owner
	c.Console = cloneConsoleConfig(src.Console)
	c.Engines = src.Engines
	c.Binaries = src.Binaries
	c.Proxy = src.Proxy
	c.Policy = src.Policy
	if src.Policy.PrivacyDenyPaths != nil {
		cp := make([]string, len(src.Policy.PrivacyDenyPaths))
		copy(cp, src.Policy.PrivacyDenyPaths)
		c.Policy.PrivacyDenyPaths = cp
	}
	c.Memes = src.Memes
	c.Bots = cloneBotsSlice(src.Bots)
}

func (c *Config) buildCandidateFromDiskOrMemLocked(path string) (*Config, error) {
	cand := DefaultConfig()
	cand.copyDataFromLocked(c)
	cand.ConfigPath = path

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cand, nil
		}
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	diskCfg := DefaultConfig()
	diskCfg.ConfigPath = path
	diskCfg.Console.WebKey = ""
	if _, err := toml.Decode(string(data), diskCfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	if strings.TrimSpace(diskCfg.Console.WebKey) == "" {
		diskCfg.Console.WebKey = cand.Console.WebKey
	}
	diskCfg.ConfigPath = path
	diskCfg.normalizeLocked()
	_, err = diskCfg.loadRoles()
	return diskCfg, err
}

func (c *Config) Save() error {
	ioMu.Lock()
	defer ioMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	path := c.ConfigPath
	if path == "" {
		path = DefaultConfigPath()
		c.ConfigPath = path
	}
	return withConfigFileLock(path, func() error {
		return c.saveLocked()
	})
}

// EnsurePersisted guarantees config.toml exists on disk with a non-empty persisted web_key,
// syncing the full latest disk config into memory if another process already initialized it.
func (c *Config) EnsurePersisted() error {
	ioMu.Lock()
	defer ioMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()

	path := c.ConfigPath
	if path == "" {
		path = DefaultConfigPath()
		c.ConfigPath = path
	}
	return withConfigFileLock(path, func() error {
		if data, err := os.ReadFile(path); err == nil {
			diskCfg := DefaultConfig()
			diskCfg.ConfigPath = path
			diskCfg.Console.WebKey = ""
			if _, dErr := toml.Decode(string(data), diskCfg); dErr != nil {
				return fmt.Errorf("parse config %s: %w", path, dErr)
			}
			hadKey := strings.TrimSpace(diskCfg.Console.WebKey) != ""
			if !hadKey {
				diskCfg.Console.WebKey = c.Console.WebKey
			}
			diskCfg.normalizeLocked()
			migrate, err := diskCfg.loadRoles()
			if err != nil {
				return err
			}
			if !hadKey || migrate {
				if err := diskCfg.saveLocked(); err != nil {
					return err
				}
			}
			c.copyDataFromLocked(diskCfg)
			return nil
		} else if !os.IsNotExist(err) {
			return fmt.Errorf("read config %s: %w", path, err)
		}
		return c.saveLocked()
	})
}

// UpdateDiskFile acquires the short cross-process lock, reloads the latest config from disk,
// applies fn incrementally, and atomically writes back so CLI commands never clobber concurrent edits.
func UpdateDiskFile(path string, fn func(*Config) error) (*Config, error) {
	if strings.TrimSpace(path) == "" {
		path = DefaultConfigPath()
	}
	path = ExpandPath(path)
	ioMu.Lock()
	defer ioMu.Unlock()

	var updated *Config
	err := withConfigFileLock(path, func() error {
		cfg, err := Load(path)
		if err != nil {
			return err
		}
		if err := fn(cfg); err != nil {
			return err
		}
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		if err := cfg.saveLocked(); err != nil {
			return err
		}
		updated = cfg
		return nil
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func normalizeAndValidateConsole(cand *ConsoleConfig) error {
	if strings.TrimSpace(cand.Host) == "" {
		cand.Host = "127.0.0.1"
	}
	if cand.Port <= 0 {
		cand.Port = 8766
	}
	cand.WebKey = strings.TrimSpace(cand.WebKey)
	if utf8.RuneCountInString(cand.WebKey) < 4 {
		return errors.New("Web Key 长度至少为 4 个字符")
	}
	switch strings.ToLower(strings.TrimSpace(cand.TunnelMode)) {
	case "quick":
		cand.TunnelMode = "quick"
	case "token":
		cand.TunnelMode = "token"
	default:
		return fmt.Errorf("不支持的隧道模式 %q（仅支持 quick 或 token）", cand.TunnelMode)
	}
	cand.TunnelToken = strings.TrimSpace(cand.TunnelToken)
	u := strings.TrimSpace(cand.TunnelPublicURL)
	if u != "" && !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
		u = "https://" + u
	}
	cand.TunnelPublicURL = strings.TrimRight(u, "/")

	if cand.TunnelEnabled && cand.TunnelMode == "token" && cand.TunnelToken == "" {
		return errors.New("请先填写 Cloudflare Tunnel Token，再启用永久固定域名模式")
	}
	return nil
}

// UpdateConsole reloads latest disk state under file lock, merges only ConsoleConfig changes,
// validates, persists atomically, and updates in-memory config only after disk write succeeds.
func (c *Config) UpdateConsole(fn func(*ConsoleConfig) error) (ConsoleConfig, error) {
	ioMu.Lock()
	defer ioMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()

	prev := cloneConsoleConfig(c.Console)
	path := c.ConfigPath
	if path == "" {
		path = DefaultConfigPath()
		c.ConfigPath = path
	}

	var result ConsoleConfig
	err := withConfigFileLock(path, func() error {
		base, err := c.buildCandidateFromDiskOrMemLocked(path)
		if err != nil {
			return err
		}
		candCC := cloneConsoleConfig(base.Console)
		if err := fn(&candCC); err != nil {
			return err
		}
		if err := normalizeAndValidateConsole(&candCC); err != nil {
			return err
		}
		base.Console = cloneConsoleConfig(candCC)
		if err := base.saveLocked(); err != nil {
			return err
		}
		// Only update Console (and sync any newly CLI-added Bots) without touching unrelated runtime structs.
		c.Console = cloneConsoleConfig(base.Console)
		c.Bots = cloneBotsSlice(base.Bots)
		result = cloneConsoleConfig(c.Console)
		return nil
	})
	if err != nil {
		return prev, err
	}
	return result, nil
}

func (c *Config) Normalize() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.normalizeLocked()
}

func (c *Config) normalizeLocked() {
	if c.Service.BotHubRoot == "" {
		c.Service.BotHubRoot = DefaultBotHubRoot()
	}
	c.Service.BotHubRoot = ExpandPath(c.Service.BotHubRoot)
	if c.Service.StateDir == "" {
		c.Service.StateDir = filepath.Join(c.Service.BotHubRoot, "state")
	}
	c.Service.StateDir = ExpandPath(c.Service.StateDir)
	if c.Service.DefaultWorkspace == "" {
		c.Service.DefaultWorkspace = filepath.Join(HomeDir(), "workspace")
	}
	c.Service.DefaultWorkspace = ExpandPath(c.Service.DefaultWorkspace)
	if strings.TrimSpace(c.Service.AssistantName) == "" {
		c.Service.AssistantName = "BotHub"
	}
	if c.Console.Host == "" {
		c.Console.Host = "127.0.0.1"
	}
	if c.Console.Port <= 0 {
		c.Console.Port = 8766
	}
	c.Console.WebKey = strings.TrimSpace(c.Console.WebKey)
	if c.Console.WebKey == "" {
		c.Console.WebKey = GenerateWebKey()
	}
	switch strings.ToLower(strings.TrimSpace(c.Console.TunnelMode)) {
	case "token":
		c.Console.TunnelMode = "token"
	default:
		c.Console.TunnelMode = "quick"
	}
	c.Console.TunnelToken = strings.TrimSpace(c.Console.TunnelToken)
	c.Console.TunnelPublicURL = strings.TrimRight(strings.TrimSpace(c.Console.TunnelPublicURL), "/")
	if strings.TrimSpace(c.Proxy.NoProxy) == "" {
		c.Proxy.NoProxy = DefaultNoProxy
	}
	if c.Feishu.Brand == "" {
		c.Feishu.Brand = "feishu"
	}
	if c.Policy.ApprovalTTLSeconds <= 0 {
		c.Policy.ApprovalTTLSeconds = 86400
	}
	if c.Policy.DebounceSeconds < 0 {
		c.Policy.DebounceSeconds = 0
	}
	if c.Policy.WorkTimeoutSeconds <= 0 {
		c.Policy.WorkTimeoutSeconds = 1800
	}
	if c.Policy.ReadConcurrency <= 0 {
		c.Policy.ReadConcurrency = 4
	}
	if c.Policy.WriteConcurrency <= 0 {
		c.Policy.WriteConcurrency = 1
	}
	if c.Policy.P2PSessionTTLMinutes < 0 {
		c.Policy.P2PSessionTTLMinutes = 0
	}
	if c.Policy.TypingAckEmoji == "" {
		c.Policy.TypingAckEmoji = "Typing"
	}
	c.Policy.DefaultGroupRole = groupRole(c.Policy.DefaultGroupRole, "work_follow")
	if c.Memes.Strategy == "" {
		c.Memes.Strategy = "weighted"
	}
	if c.Memes.LocalWeight <= 0 {
		c.Memes.LocalWeight = 3
	}
	if c.Memes.OnlineWeight <= 0 {
		c.Memes.OnlineWeight = 1
	}
	if strings.TrimSpace(c.Memes.OnlineProvider) == "" {
		c.Memes.OnlineProvider = "memecub"
	}

	c.Engines.RouterAgent = NormalizeEngine(c.Engines.RouterAgent, EngineCodex)
	c.Engines.ReadAgent = NormalizeEngine(c.Engines.ReadAgent, c.Engines.RouterAgent)
	c.Engines.WriteAgent = NormalizeEngine(c.Engines.WriteAgent, c.Engines.ReadAgent)

	// Sync a primary bot from top-level [feishu] only when real credentials are configured.
	if len(c.Bots) == 0 && strings.TrimSpace(c.Feishu.AppID) != "" {
		botID := SanitizeBotID(c.Service.AssistantName)
		c.Bots = []BotConfig{
			{
				BotID:          botID,
				Name:           c.Service.AssistantName,
				Platform:       "feishu",
				IsPrimary:      true,
				AppID:          c.Feishu.AppID,
				AppSecret:      c.Feishu.AppSecret,
				Brand:          c.Feishu.Brand,
				BotOpenID:      c.Feishu.BotOpenID,
				OwnerOpenID:    c.Owner.OpenID,
				OwnerName:      c.Owner.Name,
				WorkspaceRoot:  c.Service.DefaultWorkspace,
				ConsultProject: filepath.Join(c.Service.BotHubRoot, "bots", botID, "consult"),
				EnableRead:     c.Policy.EnableRead,
				EnableWrite:    c.Policy.EnableWrite,
				EnableCasual:   c.Policy.EnableCasual,
				RouterAgent:    c.Engines.RouterAgent,
				RouterModel:    c.Engines.RouterModel,
				RouterEffort:   c.Engines.RouterEffort,
				RouterFast:     c.Engines.RouterFast,
				ReadAgent:      c.Engines.ReadAgent,
				ReadModel:      c.Engines.ReadModel,
				ReadEffort:     c.Engines.ReadEffort,
				ReadFast:       c.Engines.ReadFast,
				WriteAgent:     c.Engines.WriteAgent,
				WriteModel:     c.Engines.WriteModel,
				WriteEffort:    c.Engines.WriteEffort,
				WriteFast:      c.Engines.WriteFast,
			},
		}
	}

	hasPrimary := false
	for i := range c.Bots {
		b := &c.Bots[i]
		b.BotID = SanitizeBotID(b.BotID)
		if b.Enabled == nil {
			b.Enabled = boolPtr(true)
		}
		if strings.TrimSpace(b.Name) == "" {
			b.Name = b.BotID
		}
		if strings.EqualFold(strings.TrimSpace(b.Platform), "weixin") {
			b.Platform = "weixin"
		} else if strings.ToLower(strings.TrimSpace(b.Platform)) == "dingtalk" {
			b.Platform = "dingtalk"
		} else {
			b.Platform = "feishu"
		}
		if b.Platform == "feishu" {
			if b.Brand == "" {
				b.Brand = c.Feishu.Brand
			}
		}
		if b.WorkspaceRoot == "" {
			b.WorkspaceRoot = c.Service.DefaultWorkspace
		}
		b.WorkspaceRoot = ExpandPath(b.WorkspaceRoot)
		if b.ConsultProject == "" {
			b.ConsultProject = filepath.Join(c.Service.BotHubRoot, "bots", b.BotID, "consult")
		}
		b.ConsultProject = ExpandPath(b.ConsultProject)
		b.RouterAgent = NormalizeEngine(b.RouterAgent, c.Engines.RouterAgent)
		if strings.TrimSpace(b.RouterModel) == "" {
			b.RouterModel = DefaultModelForEngine(b.RouterAgent)
		}
		b.ReadAgent = NormalizeEngine(b.ReadAgent, c.Engines.ReadAgent)
		if strings.TrimSpace(b.ReadModel) == "" {
			b.ReadModel = DefaultModelForEngine(b.ReadAgent)
		}
		b.WriteAgent = NormalizeEngine(b.WriteAgent, c.Engines.WriteAgent)
		if strings.TrimSpace(b.WriteModel) == "" {
			b.WriteModel = DefaultModelForEngine(b.WriteAgent)
		}
		b.DefaultGroupRole = groupRole(b.DefaultGroupRole, c.Policy.DefaultGroupRole)
		for j := range b.Groups {
			b.Groups[j].Role = groupRole(b.Groups[j].Role, "work_mentions")
		}
		if b.NotifyOwnerDM == nil {
			b.NotifyOwnerDM = boolPtr(c.Policy.ApprovalNotifyMode != "off")
		}
		if b.ActionTTLSeconds <= 0 {
			b.ActionTTLSeconds = c.Policy.ApprovalTTLSeconds
		}
		if b.MemesEnabled == nil {
			b.MemesEnabled = boolPtr(c.Memes.Enabled)
		}
		if strings.TrimSpace(b.MemeStrategy) == "" {
			b.MemeStrategy = c.Memes.Strategy
		}
		if b.MemeWeights == nil {
			b.MemeWeights = &MemeWeights{
				Local:   c.Memes.LocalWeight,
				Memecub: c.Memes.OnlineWeight,
			}
		}
		if b.Groups == nil {
			b.Groups = []GroupRule{}
		}
		if b.IsPrimary {
			hasPrimary = true
			if b.Platform == "feishu" {
				if b.AppID == "" && c.Feishu.AppID != "" {
					b.AppID = c.Feishu.AppID
				}
				if b.AppSecret == "" && c.Feishu.AppSecret != "" {
					b.AppSecret = c.Feishu.AppSecret
				}
				if b.BotOpenID == "" && c.Feishu.BotOpenID != "" {
					b.BotOpenID = c.Feishu.BotOpenID
				}
			}
		}
	}
	if !hasPrimary && len(c.Bots) > 0 {
		c.Bots[0].IsPrimary = true
	}
}

func cloneBot(b BotConfig) BotConfig {
	if b.RolePrompt != nil {
		p := *b.RolePrompt
		b.RolePrompt = &p
	}
	if b.Groups != nil {
		cp := make([]GroupRule, len(b.Groups))
		copy(cp, b.Groups)
		b.Groups = cp
	}
	if b.NotifyOwnerDM != nil {
		v := *b.NotifyOwnerDM
		b.NotifyOwnerDM = &v
	}
	if b.MemesEnabled != nil {
		v := *b.MemesEnabled
		b.MemesEnabled = &v
	}
	if b.MemeWeights != nil {
		w := *b.MemeWeights
		b.MemeWeights = &w
	}
	return b
}

func (c *Config) BotsSnapshot() []BotConfig {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]BotConfig, len(c.Bots))
	for i, b := range c.Bots {
		out[i] = cloneBot(b)
	}
	return out
}

func (c *Config) PrimaryBot() BotConfig {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, b := range c.Bots {
		if b.IsPrimary {
			return cloneBot(b)
		}
	}
	if len(c.Bots) > 0 {
		return cloneBot(c.Bots[0])
	}
	defRole := c.Policy.DefaultGroupRole
	if defRole == "" {
		defRole = "work_follow"
	}
	return BotConfig{
		BotID:            "main",
		Name:             c.Service.AssistantName,
		Platform:         "feishu",
		IsPrimary:        true,
		Brand:            c.Feishu.Brand,
		OwnerOpenID:      c.Owner.OpenID,
		OwnerName:        c.Owner.Name,
		WorkspaceRoot:    c.Service.DefaultWorkspace,
		ConsultProject:   filepath.Join(c.Service.BotHubRoot, "bots", "main", "consult"),
		EnableRead:       true,
		EnableWrite:      true,
		EnableCasual:     false,
		DefaultGroupRole: defRole,
		RouterAgent:      c.Engines.RouterAgent,
		RouterModel:      c.Engines.RouterModel,
		RouterEffort:     c.Engines.RouterEffort,
		RouterFast:       c.Engines.RouterFast,
		ReadAgent:        c.Engines.ReadAgent,
		ReadModel:        c.Engines.ReadModel,
		ReadEffort:       c.Engines.ReadEffort,
		ReadFast:         c.Engines.ReadFast,
		WriteAgent:       c.Engines.WriteAgent,
		WriteModel:       c.Engines.WriteModel,
		WriteEffort:      c.Engines.WriteEffort,
		WriteFast:        c.Engines.WriteFast,
	}
}

func (c *Config) BotByID(botID string) (BotConfig, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	id := SanitizeBotID(botID)
	for _, b := range c.Bots {
		if b.BotID == id {
			return cloneBot(b), true
		}
	}
	return BotConfig{}, false
}

// FindBotByPlatformApp finds an existing bot by platform ("feishu" | "dingtalk") and appID.
func (c *Config) FindBotByPlatformApp(platform, appID string) (BotConfig, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	plat := strings.ToLower(strings.TrimSpace(platform))
	if plat != "weixin" && plat != "dingtalk" {
		plat = "feishu"
	}
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return BotConfig{}, false
	}
	for _, b := range c.Bots {
		bp := strings.ToLower(strings.TrimSpace(b.Platform))
		if bp != "weixin" && bp != "dingtalk" {
			bp = "feishu"
		}
		if bp == plat && strings.TrimSpace(b.AppID) == appID {
			return cloneBot(b), true
		}
	}
	return BotConfig{}, false
}

func (c *Config) pickUnusedAvatar(seed string) string {
	used := map[string]bool{}
	for _, b := range c.Bots {
		if b.Avatar != "" {
			used[b.Avatar] = true
		}
	}
	var h uint32 = 2166136261
	for i := 0; i < len(seed); i++ {
		h ^= uint32(seed[i])
		h *= 16777619
	}
	start := int(h) % len(BotAvatarPresets)
	for i := 0; i < len(BotAvatarPresets); i++ {
		cand := BotAvatarPresets[(start+i)%len(BotAvatarPresets)]
		if !used[cand] {
			return cand
		}
	}
	return BotAvatarPresets[start]
}

// NewBotDefaults constructs a clean, isolated BotConfig for a newly added bot.
// It deliberately starts with empty Groups and empty BotOpenID so it never inherits
// another bot's group policies or identity.
func (c *Config) NewBotDefaults(botID, name string) BotConfig {
	c.mu.RLock()
	defer c.mu.RUnlock()
	id := SanitizeBotID(botID)
	if strings.TrimSpace(name) == "" {
		name = id
	}
	defRole := strings.TrimSpace(c.Policy.DefaultGroupRole)
	if defRole == "" {
		defRole = "work_follow"
	}
	ttl := c.Policy.ApprovalTTLSeconds
	if ttl <= 0 {
		ttl = 86400
	}
	return BotConfig{
		BotID:            id,
		Name:             strings.TrimSpace(name),
		Platform:         "feishu",
		Avatar:           c.pickUnusedAvatar(id + ":" + name),
		Brand:            c.Feishu.Brand,
		WorkspaceRoot:    c.Service.DefaultWorkspace,
		ConsultProject:   filepath.Join(c.Service.BotHubRoot, "bots", id, "consult"),
		EnableRead:       true,
		EnableWrite:      true,
		EnableCasual:     false,
		DefaultGroupRole: defRole,
		RouterAgent:      c.Engines.RouterAgent,
		RouterModel:      c.Engines.RouterModel,
		RouterEffort:     c.Engines.RouterEffort,
		RouterFast:       c.Engines.RouterFast,
		ReadAgent:        c.Engines.ReadAgent,
		ReadModel:        c.Engines.ReadModel,
		ReadEffort:       c.Engines.ReadEffort,
		ReadFast:         c.Engines.ReadFast,
		WriteAgent:       c.Engines.WriteAgent,
		WriteModel:       c.Engines.WriteModel,
		WriteEffort:      c.Engines.WriteEffort,
		WriteFast:        c.Engines.WriteFast,
		NotifyOwnerDM:    boolPtr(c.Policy.ApprovalNotifyMode != "off"),
		ActionTTLSeconds: ttl,
		MemesEnabled:     boolPtr(c.Memes.Enabled),
		MemeStrategy:     c.Memes.Strategy,
		MemeWeights: &MemeWeights{
			Local:   c.Memes.LocalWeight,
			Memecub: c.Memes.OnlineWeight,
		},
		Groups: []GroupRule{},
	}
}

// AllocateBotID generates a guaranteed-unique internal bot_id for a new bot.
func (c *Config) AllocateBotID(name, appID string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	appID = strings.TrimSpace(appID)
	if appID != "" {
		for _, b := range c.Bots {
			if strings.TrimSpace(b.AppID) == appID {
				return b.BotID
			}
		}
	}
	exists := func(id string) bool {
		for _, b := range c.Bots {
			if b.BotID == id {
				return true
			}
		}
		return false
	}

	raw := strings.ToLower(strings.TrimSpace(name))
	slug := strings.Trim(sanRe.ReplaceAllString(raw, "-"), "-_")
	if len(slug) > 32 {
		slug = strings.Trim(slug[:32], "-_")
	}
	if slug == "" {
		cleanApp := strings.ToLower(strings.TrimPrefix(appID, "cli_"))
		cleanApp = strings.Trim(sanRe.ReplaceAllString(cleanApp, ""), "-_")
		if len(cleanApp) >= 6 {
			slug = "bot-" + cleanApp[len(cleanApp)-6:]
		} else if cleanApp != "" {
			slug = "bot-" + cleanApp
		} else {
			slug = "bot"
		}
	}
	if !exists(slug) {
		return slug
	}
	for i := 2; i < 1000; i++ {
		cand := fmt.Sprintf("%s-%d", slug, i)
		if !exists(cand) {
			return cand
		}
	}
	return fmt.Sprintf("bot-%d", len(c.Bots)+1)
}

func (c *Config) upsertBotLocked(bot BotConfig) {
	bot.BotID = SanitizeBotID(bot.BotID)
	for i := range c.Bots {
		if c.Bots[i].BotID == bot.BotID {
			prev := c.Bots[i]
			// 编辑模型、群策略或重新绑定同一账号时，保留磁盘中的最新角色。
			bot.role, bot.RolePrompt = prev.role, prev.RolePrompt
			if bot.AppSecret == "" {
				bot.AppSecret = prev.AppSecret
			}
			if bot.Enabled == nil {
				bot.Enabled = prev.Enabled
			}
			if strings.TrimSpace(bot.Platform) == "" {
				bot.Platform = prev.Platform
			}
			if strings.TrimSpace(bot.RobotCode) == "" {
				bot.RobotCode = prev.RobotCode
			}
			if strings.TrimSpace(bot.Avatar) == "" {
				bot.Avatar = prev.Avatar
			}
			if bot.Groups == nil {
				bot.Groups = prev.Groups
			}
			if bot.NotifyOwnerDM == nil {
				bot.NotifyOwnerDM = prev.NotifyOwnerDM
			}
			if bot.ActionTTLSeconds <= 0 {
				bot.ActionTTLSeconds = prev.ActionTTLSeconds
			}
			if bot.MemesEnabled == nil {
				bot.MemesEnabled = prev.MemesEnabled
			}
			if strings.TrimSpace(bot.MemeStrategy) == "" {
				bot.MemeStrategy = prev.MemeStrategy
			}
			if bot.MemeWeights == nil {
				bot.MemeWeights = prev.MemeWeights
			}
			c.Bots[i] = bot
			c.normalizeLocked()
			return
		}
	}
	c.Bots = append(c.Bots, bot)
	c.normalizeLocked()
}

func (c *Config) UpsertBot(bot BotConfig) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.upsertBotLocked(bot)
}

func (c *Config) deleteBotLocked(botID string) bool {
	id := SanitizeBotID(botID)
	for i, b := range c.Bots {
		if b.BotID == id {
			wasPrimary := b.IsPrimary
			c.Bots = append(c.Bots[:i], c.Bots[i+1:]...)
			if len(c.Bots) == 0 {
				c.Feishu.AppID = ""
				c.Feishu.AppSecret = ""
				c.Feishu.BotOpenID = ""
				c.Owner.OpenID = ""
			} else if wasPrimary {
				c.Bots[0].IsPrimary = true
				c.Owner.OpenID = c.Bots[0].OwnerOpenID
				if c.Bots[0].Platform == "feishu" {
					c.Feishu.AppID = c.Bots[0].AppID
					c.Feishu.AppSecret = c.Bots[0].AppSecret
					c.Feishu.BotOpenID = c.Bots[0].BotOpenID
					c.Feishu.Brand = c.Bots[0].Brand
				} else {
					c.Feishu.AppID = ""
					c.Feishu.AppSecret = ""
					c.Feishu.BotOpenID = ""
				}
			}
			return true
		}
	}
	return false
}

func (c *Config) DeleteBot(botID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.deleteBotLocked(botID)
}

// SaveBot atomically merges and persists a bot addition/update onto the latest disk config,
// committing only Bot/primary-mirror fields into memory after disk write succeeds.
func (c *Config) SaveBot(bot BotConfig, extraFn func(*Config)) (BotConfig, error) {
	ioMu.Lock()
	defer ioMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()

	path := c.ConfigPath
	if path == "" {
		path = DefaultConfigPath()
		c.ConfigPath = path
	}
	var saved BotConfig
	err := withConfigFileLock(path, func() error {
		cand, err := c.buildCandidateFromDiskOrMemLocked(path)
		if err != nil {
			return err
		}
		if extraFn != nil {
			extraFn(cand)
		}
		cand.upsertBotLocked(bot)
		if err := cand.saveLocked(); err != nil {
			return err
		}
		c.Bots = cloneBotsSlice(cand.Bots)
		if c.Feishu != cand.Feishu {
			c.Feishu = cand.Feishu
		}
		if c.Owner != cand.Owner {
			c.Owner = cand.Owner
		}
		id := SanitizeBotID(bot.BotID)
		for _, b := range c.Bots {
			if b.BotID == id {
				saved = cloneBot(b)
				break
			}
		}
		return nil
	})
	return saved, err
}

// RemoveBot atomically removes a bot from the latest disk config and updates in-memory Bots only on success.
func (c *Config) RemoveBot(botID string) (bool, error) {
	ioMu.Lock()
	defer ioMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()

	path := c.ConfigPath
	if path == "" {
		path = DefaultConfigPath()
		c.ConfigPath = path
	}
	removed := false
	err := withConfigFileLock(path, func() error {
		cand, err := c.buildCandidateFromDiskOrMemLocked(path)
		if err != nil {
			return err
		}
		if !cand.deleteBotLocked(botID) {
			return nil
		}
		// 同一编号可能再次分配。移走旧角色，避免新机器人继承之前的私人规则。
		role, err := cand.rolePath(SanitizeBotID(botID))
		if err != nil {
			return err
		}
		archive := fmt.Sprintf("%s.removed-%d", role, time.Now().UnixNano())
		moved := os.Rename(role, archive)
		if moved != nil && !os.IsNotExist(moved) {
			return moved
		}
		if err := cand.saveLocked(); err != nil {
			if moved == nil {
				return errors.Join(err, os.Rename(archive, role))
			}
			return err
		}
		removed = true
		c.Bots = cloneBotsSlice(cand.Bots)
		if c.Feishu != cand.Feishu {
			c.Feishu = cand.Feishu
		}
		if c.Owner != cand.Owner {
			c.Owner = cand.Owner
		}
		return nil
	})
	return removed, err
}

// Mutate reloads latest disk config under cross-process lock, applies fn onto a candidate copy,
// atomically persists to disk, and selectively commits only changed sections into memory.
func (c *Config) Mutate(fn func(*Config)) error {
	ioMu.Lock()
	defer ioMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	path := c.ConfigPath
	if path == "" {
		path = DefaultConfigPath()
		c.ConfigPath = path
	}
	return withConfigFileLock(path, func() error {
		cand, err := c.buildCandidateFromDiskOrMemLocked(path)
		if err != nil {
			return err
		}
		fn(cand)
		if err := cand.saveLocked(); err != nil {
			return err
		}
		c.applySelectiveDiffLocked(cand)
		return nil
	})
}

func (c *Config) ManagedBinDir() string {
	c.mu.RLock()
	root := c.Service.BotHubRoot
	c.mu.RUnlock()
	if root == "" {
		root = DefaultBotHubRoot()
	}
	return filepath.Join(root, "bin")
}

func (c *Config) RuntimeDir() string {
	return filepath.Join(c.Service.BotHubRoot, "runtime")
}

// AttachmentsDir stores downloaded IM attachments outside StateDir so default
// PrivacyDenyPaths (~/.bot-hub/state) never blocks non-owner requests from reading attachments.
func (c *Config) AttachmentsDir() string {
	return filepath.Join(c.RuntimeDir(), "attachments")
}

func (c *Config) LogsDir() string {
	return filepath.Join(c.Service.BotHubRoot, "logs")
}

func (c *Config) EnsureDirs() error {
	c.mu.RLock()
	dirs := []string{
		c.Service.BotHubRoot,
		c.Service.StateDir,
		c.RuntimeDir(),
		c.AttachmentsDir(),
		c.LogsDir(),
	}
	for _, b := range c.Bots {
		if b.ConsultProject != "" {
			dirs = append(dirs, b.ConsultProject)
		}
	}
	c.mu.RUnlock()
	for _, d := range dirs {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return fmt.Errorf("mkdir %s: %w", d, err)
		}
	}
	return nil
}
