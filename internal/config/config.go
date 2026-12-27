package config

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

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
	ValidEngines = []string{EngineCodex, EngineAntigravity, EngineClaude}
	GroupRoles   = []string{"work_mentions", "work_follow", "work_active", "casual_mention", "casual_follow", "casual_active", "ignore"}
	sanRe        = regexp.MustCompile(`[^a-z0-9_-]+`)
	ioMu         sync.Mutex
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
	Host string `toml:"host" json:"host"`
	Port int    `toml:"port" json:"port"`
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

	CasualAgent  string `toml:"casual_agent" json:"casual_agent"`
	CasualModel  string `toml:"casual_model" json:"casual_model"`
	CasualEffort string `toml:"casual_effort" json:"casual_effort"`
	CasualFast   bool   `toml:"casual_fast" json:"casual_fast"`
}

type BinariesConfig struct {
	Codex       string `toml:"codex" json:"codex"`
	Antigravity string `toml:"antigravity" json:"antigravity"`
	Claude      string `toml:"claude" json:"claude"`
	Orca        string `toml:"orca" json:"orca"` // Optional: only used for on-demand desktop takeover
	Dws         string `toml:"dws" json:"dws"`   // Optional: official DingTalk Workspace CLI (dws) for personal custody
}

type ProxyConfig struct {
	HTTPProxy  string `toml:"http_proxy" json:"http_proxy"`
	HTTPSProxy string `toml:"https_proxy" json:"https_proxy"`
	NoProxy    string `toml:"no_proxy" json:"no_proxy"`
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
	Enabled             bool     `toml:"enabled" json:"enabled"`
	EnableRead          bool     `toml:"enable_read" json:"enable_read"`
	EnableWrite         bool     `toml:"enable_write" json:"enable_write"`
	EnableCasual        bool     `toml:"enable_casual" json:"enable_casual"`
	DebounceSeconds     float64  `toml:"debounce_seconds" json:"debounce_seconds"`
	ApprovalTTLSeconds   int      `toml:"approval_ttl_seconds" json:"approval_ttl_seconds"`
	ApprovalNotifyMode   string   `toml:"approval_notify_mode" json:"approval_notify_mode"` // "card" | "off"
	TypingAckEnabled     bool     `toml:"typing_ack_enabled" json:"typing_ack_enabled"`
	TypingAckEmoji      string   `toml:"typing_ack_emoji" json:"typing_ack_emoji"`
	DefaultGroupRole    string   `toml:"default_group_role" json:"default_group_role"`
	PrivacyDenyPaths    []string `toml:"privacy_deny_paths" json:"privacy_deny_paths"`
	WorkTimeoutSeconds   int      `toml:"work_timeout_seconds" json:"work_timeout_seconds"`
	ReadConcurrency      int      `toml:"read_concurrency" json:"read_concurrency"`
	WriteConcurrency     int      `toml:"write_concurrency" json:"write_concurrency"`
	ShareGroupHistory    *bool    `toml:"share_group_history" json:"share_group_history"`
	P2PSessionTTLMinutes int      `toml:"p2p_session_ttl_minutes" json:"p2p_session_ttl_minutes"`
}

type GroupRule struct {
	ChatID            string `toml:"chat_id" json:"chat_id"`
	Name              string `toml:"name" json:"name"`
	Role              string `toml:"role" json:"role"`
	ReplyPlacement    string `toml:"reply_placement" json:"reply_placement"` // "auto" | "thread" | "direct"
	MemeEnabled       bool   `toml:"meme_enabled" json:"meme_enabled"`
	AllowA2ABots      bool   `toml:"allow_a2a_bots" json:"allow_a2a_bots"`
	ShareGroupHistory *bool  `toml:"share_group_history,omitempty" json:"share_group_history,omitempty"`
}

type MemeWeights struct {
	Local   int `toml:"local" json:"local"`
	Memecub int `toml:"memecub" json:"memecub"`
}

type BotConfig struct {
	BotID            string       `toml:"bot_id" json:"bot_id"`
	Name             string       `toml:"name" json:"name"`
	Enabled          *bool        `toml:"enabled,omitempty" json:"enabled"`
	Platform         string       `toml:"platform" json:"platform"` // "feishu" (default) | "dingtalk"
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
	CasualAgent      string       `toml:"casual_agent" json:"casual_agent"`
	CasualModel      string       `toml:"casual_model" json:"casual_model"`
	CasualEffort     string       `toml:"casual_effort" json:"casual_effort"`
	CasualFast       bool         `toml:"casual_fast" json:"casual_fast"`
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

func DetectBinary(name string, extraCandidates ...string) string {
	if p, err := exec.LookPath(name); err == nil && p != "" {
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
		if info, err := os.Stat(c); err == nil && !info.IsDir() {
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
		"~/Library/Keychains",
		"~/Desktop",
		"~/Documents",
		"~/Downloads",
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
			CasualAgent:  defaultEngine,
			CasualModel:  defaultModel,
			CasualEffort: "low",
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
			Enabled:            true,
			EnableRead:         true,
			EnableWrite:        true,
			EnableCasual:       false,
			DebounceSeconds:      2.0,
			ApprovalTTLSeconds:   86400,
			ApprovalNotifyMode:   "card",
			TypingAckEnabled:     true,
			TypingAckEmoji:     "Typing",
			DefaultGroupRole:   "work_follow",
			PrivacyDenyPaths:   DefaultPrivacyDenyPaths(),
			WorkTimeoutSeconds:   1800,
			ReadConcurrency:      4,
			WriteConcurrency:     1,
			ShareGroupHistory:    boolPtr(true),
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
	return cfg, nil
}

func (c *Config) Save() error {
	ioMu.Lock()
	defer ioMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()

	c.normalizeLocked()
	path := c.ConfigPath
	if path == "" {
		path = DefaultConfigPath()
		c.ConfigPath = path
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("mkdir config dir: %w", err)
	}
	var buf bytes.Buffer
	enc := toml.NewEncoder(&buf)
	if err := enc.Encode(c); err != nil {
		return fmt.Errorf("encode toml: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, buf.Bytes(), 0o600); err != nil {
		return fmt.Errorf("write temp config: %w", err)
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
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
	if c.Policy.ShareGroupHistory == nil {
		c.Policy.ShareGroupHistory = boolPtr(true)
	}
	if c.Policy.P2PSessionTTLMinutes < 0 {
		c.Policy.P2PSessionTTLMinutes = 0
	}
	if c.Policy.TypingAckEmoji == "" {
		c.Policy.TypingAckEmoji = "Typing"
	}
	if c.Policy.DefaultGroupRole == "" {
		c.Policy.DefaultGroupRole = "work_follow"
	}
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
	c.Engines.CasualAgent = NormalizeEngine(c.Engines.CasualAgent, c.Engines.RouterAgent)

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
				CasualAgent:    c.Engines.CasualAgent,
				CasualModel:    c.Engines.CasualModel,
				CasualEffort:   c.Engines.CasualEffort,
				CasualFast:     c.Engines.CasualFast,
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
		if strings.ToLower(strings.TrimSpace(b.Platform)) == "dingtalk" {
			b.Platform = "dingtalk"
		} else {
			b.Platform = "feishu"
		}
		if b.Platform == "feishu" {
			if b.Brand == "" {
				b.Brand = c.Feishu.Brand
			}
			if b.OwnerOpenID == "" {
				b.OwnerOpenID = c.Owner.OpenID
			}
		}
		if b.OwnerName == "" {
			b.OwnerName = c.Owner.Name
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
		b.CasualAgent = NormalizeEngine(b.CasualAgent, c.Engines.CasualAgent)
		if strings.TrimSpace(b.CasualModel) == "" {
			b.CasualModel = DefaultModelForEngine(b.CasualAgent)
		}
		if strings.TrimSpace(b.DefaultGroupRole) == "" {
			b.DefaultGroupRole = c.Policy.DefaultGroupRole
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
		CasualAgent:      c.Engines.CasualAgent,
		CasualModel:      c.Engines.CasualModel,
		CasualEffort:     c.Engines.CasualEffort,
		CasualFast:       c.Engines.CasualFast,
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
	if plat != "dingtalk" {
		plat = "feishu"
	}
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return BotConfig{}, false
	}
	for _, b := range c.Bots {
		bp := strings.ToLower(strings.TrimSpace(b.Platform))
		if bp != "dingtalk" {
			bp = "feishu"
		}
		if bp == plat && strings.TrimSpace(b.AppID) == appID {
			return cloneBot(b), true
		}
	}
	return BotConfig{}, false
}

// ShareGroupHistoryEnabled 返回指定群规则是否启用群聊前置历史共享（默认 true）。
func (c *Config) ShareGroupHistoryEnabled(rule GroupRule) bool {
	if rule.ShareGroupHistory != nil {
		return *rule.ShareGroupHistory
	}
	if c != nil && c.Policy.ShareGroupHistory != nil {
		return *c.Policy.ShareGroupHistory
	}
	return true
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
		OwnerOpenID:      c.Owner.OpenID,
		OwnerName:        c.Owner.Name,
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
		CasualAgent:      c.Engines.CasualAgent,
		CasualModel:      c.Engines.CasualModel,
		CasualEffort:     c.Engines.CasualEffort,
		CasualFast:       c.Engines.CasualFast,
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

func (c *Config) UpsertBot(bot BotConfig) {
	c.mu.Lock()
	defer c.mu.Unlock()
	bot.BotID = SanitizeBotID(bot.BotID)
	for i := range c.Bots {
		if c.Bots[i].BotID == bot.BotID {
			prev := c.Bots[i]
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

func (c *Config) DeleteBot(botID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	id := SanitizeBotID(botID)
	for i, b := range c.Bots {
		if b.BotID == id {
			wasPrimary := b.IsPrimary
			c.Bots = append(c.Bots[:i], c.Bots[i+1:]...)
			if len(c.Bots) == 0 {
				c.Feishu.AppID = ""
				c.Feishu.AppSecret = ""
				c.Feishu.BotOpenID = ""
			} else if wasPrimary {
				c.Bots[0].IsPrimary = true
				if c.Bots[0].Platform == "feishu" {
					c.Feishu.AppID = c.Bots[0].AppID
					c.Feishu.AppSecret = c.Bots[0].AppSecret
					c.Feishu.BotOpenID = c.Bots[0].BotOpenID
					c.Feishu.Brand = c.Bots[0].Brand
				}
			}
			return true
		}
	}
	return false
}

// Mutate acquires the config write lock, runs fn, normalizes, and atomically persists to disk.
func (c *Config) Mutate(fn func(*Config)) error {
	c.mu.Lock()
	fn(c)
	c.normalizeLocked()
	c.mu.Unlock()
	return c.Save()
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
