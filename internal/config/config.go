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
	ValidEngines = []string{EngineCodex, EngineAntigravity, EngineClaude}
	GroupRoles   = []string{"work_mentions", "work_follow", "casual_mention", "casual_follow", "casual_active", "ignore"}
	sanRe        = regexp.MustCompile(`[^a-z0-9_-]+`)
	ioMu         sync.Mutex
)

// Config is the clean, single-architecture configuration for bot-hub.
// No legacy runtime_mode, no old cache/orca-sandbox paths, no hardcoded personal names.
type Config struct {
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
	AllowSimulate    bool   `toml:"allow_simulate" json:"allow_simulate"`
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
	LarkCLI     string `toml:"lark_cli" json:"lark_cli"`
}

type ProxyConfig struct {
	HTTPProxy  string `toml:"http_proxy" json:"http_proxy"`
	HTTPSProxy string `toml:"https_proxy" json:"https_proxy"`
	NoProxy    string `toml:"no_proxy" json:"no_proxy"`
}

type MemesConfig struct {
	Enabled      bool   `toml:"enabled" json:"enabled"`
	Strategy     string `toml:"strategy" json:"strategy"` // "weighted" | "round_robin" | "fallback"
	LocalWeight  int    `toml:"local_weight" json:"local_weight"`
	OnlineWeight int    `toml:"online_weight" json:"online_weight"`
	MemeCubToken string `toml:"memecub_token" json:"-"`
	KlipyAPIKey  string `toml:"klipy_api_key" json:"-"`
	RuseoAPIKey  string `toml:"ruseo_api_key" json:"-"`
	ApiHZID      string `toml:"apihz_id" json:"apihz_id"`
	ApiHZKey     string `toml:"apihz_key" json:"-"`
}

type PolicyConfig struct {
	Enabled             bool     `toml:"enabled" json:"enabled"`
	EnableRead          bool     `toml:"enable_read" json:"enable_read"`
	EnableWrite         bool     `toml:"enable_write" json:"enable_write"`
	EnableCasual        bool     `toml:"enable_casual" json:"enable_casual"`
	DebounceSeconds     float64  `toml:"debounce_seconds" json:"debounce_seconds"`
	ApprovalTTLSeconds  int      `toml:"approval_ttl_seconds" json:"approval_ttl_seconds"`
	ApprovalNotifyMode  string   `toml:"approval_notify_mode" json:"approval_notify_mode"` // "card" | "off"
	WorkFooterScopes    []string `toml:"work_footer_scopes" json:"work_footer_scopes"`
	TypingAckEnabled    bool     `toml:"typing_ack_enabled" json:"typing_ack_enabled"`
	TypingAckEmoji      string   `toml:"typing_ack_emoji" json:"typing_ack_emoji"`
	DefaultGroupRole    string   `toml:"default_group_role" json:"default_group_role"`
	PrivacyDenyPaths    []string `toml:"privacy_deny_paths" json:"privacy_deny_paths"`
	WorkTimeoutSeconds  int      `toml:"work_timeout_seconds" json:"work_timeout_seconds"`
	ReadConcurrency     int      `toml:"read_concurrency" json:"read_concurrency"`
	WriteConcurrency    int      `toml:"write_concurrency" json:"write_concurrency"`
}

type GroupRule struct {
	ChatID           string `toml:"chat_id" json:"chat_id"`
	Name             string `toml:"name" json:"name"`
	Role             string `toml:"role" json:"role"`
	ReplyPlacement   string `toml:"reply_placement" json:"reply_placement"` // "auto" | "thread" | "direct"
	DefaultWorkspace string `toml:"default_workspace" json:"default_workspace"`
	MemeEnabled      bool   `toml:"meme_enabled" json:"meme_enabled"`
	OwnerBoost       bool   `toml:"owner_boost" json:"owner_boost"`
	AllowA2ABots     bool   `toml:"allow_a2a_bots" json:"allow_a2a_bots"`
}

type BotConfig struct {
	BotID           string      `toml:"bot_id" json:"bot_id"`
	Name            string      `toml:"name" json:"name"`
	IsPrimary       bool        `toml:"is_primary" json:"is_primary"`
	AppID            string      `toml:"app_id" json:"bot_app_id"`
	AppSecret        string      `toml:"app_secret" json:"bot_app_secret,omitempty"`
	HasAppSecret     bool        `toml:"-" json:"has_app_secret"`
	Brand           string      `toml:"brand" json:"brand"`
	BotOpenID       string      `toml:"bot_open_id" json:"bot_open_id"`
	OwnerOpenID     string      `toml:"owner_open_id" json:"owner_open_id"`
	OwnerName       string      `toml:"owner_name" json:"owner_name"`
	WorkspaceRoot   string      `toml:"workspace_root" json:"workspace_root"`
	ConsultProject  string      `toml:"consult_project" json:"consult_project"`
	WorkExecProject string      `toml:"work_exec_project" json:"work_exec_project"`
	LarkProfile     string      `toml:"lark_profile" json:"lark_profile"`
	EnableRead       bool        `toml:"enable_read" json:"enable_read"`
	EnableWrite      bool        `toml:"enable_write" json:"enable_write"`
	EnableCasual     bool        `toml:"enable_casual" json:"enable_casual"`
	DefaultGroupRole string      `toml:"default_group_role" json:"default_group_role"`
	RouterAgent      string      `toml:"router_agent" json:"router_agent"`
	RouterModel     string      `toml:"router_model" json:"router_model"`
	RouterEffort    string      `toml:"router_effort" json:"router_effort"`
	RouterFast      bool        `toml:"router_fast" json:"router_fast"`
	ReadAgent       string      `toml:"read_agent" json:"read_agent"`
	ReadModel       string      `toml:"read_model" json:"read_model"`
	ReadEffort      string      `toml:"read_effort" json:"read_effort"`
	ReadFast        bool        `toml:"read_fast" json:"read_fast"`
	WriteAgent      string      `toml:"write_agent" json:"write_agent"`
	WriteModel      string      `toml:"write_model" json:"write_model"`
	WriteEffort     string      `toml:"write_effort" json:"write_effort"`
	WriteFast       bool        `toml:"write_fast" json:"write_fast"`
	CasualAgent     string      `toml:"casual_agent" json:"casual_agent"`
	CasualModel     string      `toml:"casual_model" json:"casual_model"`
	CasualEffort    string      `toml:"casual_effort" json:"casual_effort"`
	CasualFast      bool        `toml:"casual_fast" json:"casual_fast"`
	Groups          []GroupRule `toml:"groups" json:"groups"`
}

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

func DefaultConfig() *Config {
	root := DefaultBotHubRoot()
	wsDefault := filepath.Join(HomeDir(), "workspace")
	codexBin := DetectBinary("codex")
	agyBin := DetectBinary("agy")
	claudeBin := DetectBinary("claude")
	orcaBin := DetectBinary("orca", "/Applications/Orca.app/Contents/Resources/bin/orca")
	larkBin := DetectBinary("lark-cli")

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
			AllowSimulate:    false,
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
			LarkCLI:     larkBin,
		},
		Proxy: ProxyConfig{
			NoProxy: "127.0.0.1,localhost,::1,.feishu.cn,.larksuite.com,.larkoffice.com",
		},
		Policy: PolicyConfig{
			Enabled:            true,
			EnableRead:         true,
			EnableWrite:        true,
			EnableCasual:       false,
			DebounceSeconds:    2.0,
			ApprovalTTLSeconds: 1800,
			ApprovalNotifyMode: "card",
			WorkFooterScopes:   []string{"approval", "error"},
			TypingAckEnabled:   true,
			TypingAckEmoji:     "Typing",
			DefaultGroupRole:   "work_follow",
			PrivacyDenyPaths: []string{
				"~/.ssh",
				"~/.aws",
				"~/.gnupg",
				"~/Library/Keychains",
				"~/Desktop",
				"~/Documents",
				"~/Downloads",
			},
			WorkTimeoutSeconds: 900,
			ReadConcurrency:    4,
			WriteConcurrency:   1,
		},
		Memes: MemesConfig{
			Enabled:      true,
			Strategy:     "weighted",
			LocalWeight:  3,
			OnlineWeight: 1,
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

	c.Normalize()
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
	if c.Feishu.Brand == "" {
		c.Feishu.Brand = "feishu"
	}
	if c.Policy.ApprovalTTLSeconds <= 0 {
		c.Policy.ApprovalTTLSeconds = 1800
	}
	if c.Policy.DebounceSeconds <= 0 {
		c.Policy.DebounceSeconds = 2.0
	}
	if c.Policy.WorkTimeoutSeconds <= 0 {
		c.Policy.WorkTimeoutSeconds = 900
	}
	if c.Policy.ReadConcurrency <= 0 {
		c.Policy.ReadConcurrency = 4
	}
	if c.Policy.WriteConcurrency <= 0 {
		c.Policy.WriteConcurrency = 1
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

	c.Engines.RouterAgent = NormalizeEngine(c.Engines.RouterAgent, EngineCodex)
	c.Engines.ReadAgent = NormalizeEngine(c.Engines.ReadAgent, c.Engines.RouterAgent)
	c.Engines.WriteAgent = NormalizeEngine(c.Engines.WriteAgent, c.Engines.ReadAgent)
	c.Engines.CasualAgent = NormalizeEngine(c.Engines.CasualAgent, c.Engines.RouterAgent)

	// Sync a primary bot from top-level [feishu] only when real credentials are configured.
	if len(c.Bots) == 0 && strings.TrimSpace(c.Feishu.AppID) != "" {
		botID := SanitizeBotID(c.Service.AssistantName)
		if botID == "" {
			botID = "main"
		}
		c.Bots = []BotConfig{
			{
				BotID:           botID,
				Name:            c.Service.AssistantName,
				IsPrimary:       true,
				AppID:           c.Feishu.AppID,
				AppSecret:       c.Feishu.AppSecret,
				Brand:           c.Feishu.Brand,
				BotOpenID:       c.Feishu.BotOpenID,
				OwnerOpenID:     c.Owner.OpenID,
				OwnerName:       c.Owner.Name,
				WorkspaceRoot:   c.Service.DefaultWorkspace,
				ConsultProject:  filepath.Join(c.Service.BotHubRoot, "bots", botID, "consult"),
				WorkExecProject: filepath.Join(c.Service.BotHubRoot, "bots", botID, "work"),
				EnableRead:      c.Policy.EnableRead,
				EnableWrite:     c.Policy.EnableWrite,
				EnableCasual:    c.Policy.EnableCasual,
				RouterAgent:     c.Engines.RouterAgent,
				RouterModel:     c.Engines.RouterModel,
				RouterEffort:    c.Engines.RouterEffort,
				RouterFast:      c.Engines.RouterFast,
				ReadAgent:       c.Engines.ReadAgent,
				ReadModel:       c.Engines.ReadModel,
				ReadEffort:      c.Engines.ReadEffort,
				ReadFast:        c.Engines.ReadFast,
				WriteAgent:      c.Engines.WriteAgent,
				WriteModel:      c.Engines.WriteModel,
				WriteEffort:     c.Engines.WriteEffort,
				WriteFast:       c.Engines.WriteFast,
				CasualAgent:     c.Engines.CasualAgent,
				CasualModel:     c.Engines.CasualModel,
				CasualEffort:    c.Engines.CasualEffort,
				CasualFast:      c.Engines.CasualFast,
			},
		}
	}

	hasPrimary := false
	for i := range c.Bots {
		b := &c.Bots[i]
		b.BotID = SanitizeBotID(b.BotID)
		if strings.TrimSpace(b.Name) == "" {
			b.Name = b.BotID
		}
		if b.Brand == "" {
			b.Brand = c.Feishu.Brand
		}
		if b.OwnerOpenID == "" {
			b.OwnerOpenID = c.Owner.OpenID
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
		if b.WorkExecProject == "" {
			b.WorkExecProject = filepath.Join(c.Service.BotHubRoot, "bots", b.BotID, "work")
		}
		b.WorkExecProject = ExpandPath(b.WorkExecProject)
		b.RouterAgent = NormalizeEngine(b.RouterAgent, c.Engines.RouterAgent)
		b.ReadAgent = NormalizeEngine(b.ReadAgent, c.Engines.ReadAgent)
		b.WriteAgent = NormalizeEngine(b.WriteAgent, c.Engines.WriteAgent)
		b.CasualAgent = NormalizeEngine(b.CasualAgent, c.Engines.CasualAgent)
		if strings.TrimSpace(b.DefaultGroupRole) == "" {
			b.DefaultGroupRole = c.Policy.DefaultGroupRole
		}
		if b.IsPrimary {
			hasPrimary = true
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
	if !hasPrimary && len(c.Bots) > 0 {
		c.Bots[0].IsPrimary = true
	}
}

func (c *Config) PrimaryBot() BotConfig {
	for _, b := range c.Bots {
		if b.IsPrimary {
			return b
		}
	}
	if len(c.Bots) > 0 {
		return c.Bots[0]
	}
	defRole := c.Policy.DefaultGroupRole
	if defRole == "" {
		defRole = "work_follow"
	}
	return BotConfig{
		BotID:            "main",
		Name:             c.Service.AssistantName,
		IsPrimary:        true,
		Brand:            c.Feishu.Brand,
		OwnerOpenID:      c.Owner.OpenID,
		OwnerName:        c.Owner.Name,
		WorkspaceRoot:    c.Service.DefaultWorkspace,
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
	id := SanitizeBotID(botID)
	for _, b := range c.Bots {
		if b.BotID == id {
			return b, true
		}
	}
	return c.PrimaryBot(), false
}

func (c *Config) UpsertBot(bot BotConfig) {
	bot.BotID = SanitizeBotID(bot.BotID)
	for i := range c.Bots {
		if c.Bots[i].BotID == bot.BotID {
			if bot.AppSecret == "" {
				bot.AppSecret = c.Bots[i].AppSecret
			}
			c.Bots[i] = bot
			c.Normalize()
			return
		}
	}
	c.Bots = append(c.Bots, bot)
	c.Normalize()
}

func (c *Config) DeleteBot(botID string) bool {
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
				c.Feishu.AppID = c.Bots[0].AppID
				c.Feishu.AppSecret = c.Bots[0].AppSecret
				c.Feishu.BotOpenID = c.Bots[0].BotOpenID
				c.Feishu.Brand = c.Bots[0].Brand
			}
			return true
		}
	}
	return false
}

func (c *Config) BotWorktreesDir(botID string) string {
	return filepath.Join(c.Service.BotHubRoot, "bots", SanitizeBotID(botID), "worktrees")
}

func (c *Config) BotSessionsDir(botID string) string {
	return filepath.Join(c.Service.BotHubRoot, "bots", SanitizeBotID(botID), "sessions")
}

func (c *Config) RuntimeDir() string {
	return filepath.Join(c.Service.BotHubRoot, "runtime")
}

func (c *Config) LogsDir() string {
	return filepath.Join(c.Service.BotHubRoot, "logs")
}

func (c *Config) EnsureDirs() error {
	dirs := []string{
		c.Service.BotHubRoot,
		c.Service.StateDir,
		c.RuntimeDir(),
		c.LogsDir(),
	}
	for _, b := range c.Bots {
		dirs = append(dirs,
			b.ConsultProject,
			b.WorkExecProject,
			c.BotWorktreesDir(b.BotID),
			c.BotSessionsDir(b.BotID),
		)
	}
	for _, d := range dirs {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return fmt.Errorf("mkdir %s: %w", d, err)
		}
	}
	return nil
}
