package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/console"
	"github.com/agent-bridge/bot-hub/internal/custody"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/router"
	"github.com/agent-bridge/bot-hub/internal/scheduler"
	"github.com/agent-bridge/bot-hub/internal/service"
	"github.com/agent-bridge/bot-hub/internal/store"
	"github.com/agent-bridge/bot-hub/internal/takeover"
)

var Version = "v0.1.0"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}
	sub := os.Args[1]
	args := os.Args[2:]

	switch sub {
	case "version", "--version", "-v":
		fmt.Printf("bot-hub %s\n", Version)
	case "serve":
		runServe(args)
	case "init":
		runInit(args)
	case "feishu":
		runFeishu(args)
	case "doctor":
		runDoctor(args)
	case "service":
		runService(args)
	case "update":
		runUpdate(args)
	case "help", "--help", "-h":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n\n", sub)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Print(`bot-hub — Zero-dependency Go Feishu Multi-Bot & Native Agent CLI Bridge

Usage:
  bot-hub init [--config <path>] [--json]                    Initialize ~/.bot-hub and generate config.toml
  bot-hub feishu setup [--app <id:secret>] [--name <name>] [--brand feishu|lark] [--json]
                                                             Unified Feishu onboarding (QR scan by default, or --app id:secret)
  bot-hub feishu new [--name <name>] [--brand feishu|lark] [--json]
                                                             Create a new Feishu bot via QR code + auto scopes/events
  bot-hub feishu bind [--app <id:secret>] [--app-id <id> --app-secret <sec>] [--owner-open-id <ou_xxx>] [--json]
                                                             Bind an existing Feishu bot manually (interactive or via flags)
  bot-hub feishu permissions                                 Print Feishu Developer Console bulk-import scopes JSON
  bot-hub doctor [--config <path>] [--json]                  Check CLIs (codex/claude/agy), Feishu & daemon status
  bot-hub serve [--config <path>]                            Run Feishu WS bridge, scheduler, custody & Web Console
  bot-hub service <install|start|stop|restart|uninstall|status> [--config <path>]
                                                             Manage macOS LaunchAgent (com.agent.bridge.bot-hub)
  bot-hub update [--check] [--repo owner/repo] [--json]      Check or upgrade binary (preserves local config & DB)
  bot-hub version                                            Print version
`)
}

func runInit(args []string) {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	asJSON := fs.Bool("json", false, "output json")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fatal(err)
	}
	if err := cfg.EnsureDirs(); err != nil {
		fatal(err)
	}
	if err := cfg.Save(); err != nil {
		fatal(err)
	}
	report := service.RunDoctor(cfg)
	if *asJSON {
		emitJSON(map[string]any{
			"ok":          true,
			"config_path": cfg.ConfigPath,
			"doctor":      report,
		})
		return
	}
	fmt.Printf("Initialized bot-hub at %s\n", cfg.ConfigPath)
	for _, step := range report.NextSteps {
		fmt.Printf("Next: %s\n", step)
	}
}

func runFeishu(args []string) {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: bot-hub feishu <setup|new|bind|permissions>")
		os.Exit(1)
	}
	action := args[0]
	rest := args[1:]

	switch action {
	case "permissions":
		fmt.Println(feishu.BulkPermissionsJSON())
	case "setup", "new", "bind":
		fs := flag.NewFlagSet("feishu "+action, flag.ExitOnError)
		cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
		botName := fs.String("name", "", "bot display name")
		brand := fs.String("brand", "feishu", "feishu or lark")
		appPair := fs.String("app", "", "shorthand app_id:app_secret for direct binding")
		appID := fs.String("app-id", "", "existing Feishu App ID")
		appSecret := fs.String("app-secret", "", "existing Feishu App Secret")
		ownerOpenID := fs.String("owner-open-id", "", "optional owner open_id")
		asJSON := fs.Bool("json", false, "emit newline-delimited JSON events for AI agents")
		_ = fs.Parse(rest)

		if *appPair != "" {
			if id, sec, ok := strings.Cut(*appPair, ":"); ok {
				*appID = strings.TrimSpace(id)
				*appSecret = strings.TrimSpace(sec)
			}
		}

		cfg, err := config.Load(*cfgPath)
		if err != nil {
			fatal(err)
		}

		// Manual bind mode (`feishu bind`, or `feishu setup --app id:secret`)
		if action == "bind" || (*appID != "" && *appSecret != "") {
			if *appID == "" || *appSecret == "" {
				reader := bufio.NewReader(os.Stdin)
				prompt := func(label, def string) string {
					if def != "" {
						fmt.Printf("%s [%s]: ", label, def)
					} else {
						fmt.Printf("%s: ", label)
					}
					line, _ := reader.ReadString('\n')
					line = strings.TrimSpace(line)
					if line == "" {
						return def
					}
					return line
				}
				fmt.Println("手动绑定已有飞书机器人（如需批量导入权限，可运行 `bot-hub feishu permissions`）：")
				*botName = prompt("机器人名称", *botName)
				*brand = prompt("站点 (feishu/lark)", *brand)
				*appID = prompt("飞书 App ID (cli_xxx)", *appID)
				*appSecret = prompt("飞书 App Secret", *appSecret)
				*ownerOpenID = prompt("主人 Open ID (ou_xxx，可选)", *ownerOpenID)
			}
			if *appID == "" || *appSecret == "" {
				fatal(fmt.Errorf("app_id and app_secret are required"))
			}
			applyFeishuCredentials(cfg, *botName, *appID, *appSecret, *ownerOpenID, *brand)
			if err := cfg.EnsureDirs(); err != nil {
				fatal(err)
			}
			if err := cfg.Save(); err != nil {
				fatal(err)
			}
			if *asJSON {
				emitJSON(map[string]any{"event": "completed", "ok": true, "mode": "manual", "app_id": *appID, "config_path": cfg.ConfigPath})
			} else {
				fmt.Printf("✓ 已保存飞书凭证 (%s) 至 %s (0600)\n", *appID, cfg.ConfigPath)
			}
			return
		}

		// QR-code one-click registration (`feishu setup` / `feishu new`)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()

		res, err := feishu.RegisterBotViaQR(ctx, feishu.QRRegistrationParams{
			BotName:    *botName,
			Brand:      *brand,
			CreateOnly: action == "new",
			AppID:      *appID,
			OnQRCode: func(info feishu.QRReadyInfo) {
				if *asJSON {
					emitJSON(map[string]any{
						"event":     "qr_ready",
						"url":       info.URL,
						"expire_in": info.ExpireIn,
						"ascii":     info.ASCII,
					})
					return
				}
				fmt.Println("\n请使用飞书 App 扫描下方二维码，一键创建机器人并开通全部必需权限与长连接事件：")
				fmt.Println(info.ASCII)
				fmt.Printf("或在浏览器打开授权链接（%d 秒内有效）：\n%s\n\n等待扫码确认中...\n", info.ExpireIn, info.URL)
			},
			OnStatus: func(st string, _ int) {
				if *asJSON && st == "domain_switched" {
					emitJSON(map[string]any{"event": "domain_switched"})
				}
			},
		})
		if err != nil {
			if *asJSON {
				emitJSON(map[string]any{
					"event":                     "error",
					"ok":                        false,
					"error":                     err.Error(),
					"fallback_permissions_json": feishu.BulkPermissionsJSON(),
				})
				os.Exit(1)
			}
			fatal(err)
		}

		applyFeishuCredentials(cfg, *botName, res.AppID, res.AppSecret, res.OwnerOpenID, res.Brand)
		if err := cfg.EnsureDirs(); err != nil {
			fatal(err)
		}
		if err := cfg.Save(); err != nil {
			fatal(err)
		}

		if *asJSON {
			emitJSON(map[string]any{
				"event":         "completed",
				"ok":            true,
				"mode":          "qr",
				"app_id":        res.AppID,
				"owner_open_id": res.OwnerOpenID,
				"brand":         res.Brand,
				"config_path":   cfg.ConfigPath,
			})
			return
		}
		fmt.Printf("\n✓ 飞书机器人创建并授权成功！\n  App ID: %s\n  Owner OpenID: %s\n  已写入配置: %s (0600)\n",
			res.AppID, res.OwnerOpenID, cfg.ConfigPath)
		fmt.Println("下一步：运行 `bot-hub service install && bot-hub service start` 启动后台服务。")
	default:
		fmt.Fprintf(os.Stderr, "unknown feishu subcommand: %s\n", action)
		os.Exit(1)
	}
}

func applyFeishuCredentials(cfg *config.Config, botName, appID, appSecret, ownerOpenID, brand string) {
	if brand != "" {
		cfg.Feishu.Brand = brand
	}
	if cfg.Feishu.AppID == "" || cfg.Feishu.AppID == appID {
		cfg.Feishu.AppID = appID
		cfg.Feishu.AppSecret = appSecret
		if ownerOpenID != "" {
			cfg.Owner.OpenID = ownerOpenID
		}
		pb := cfg.PrimaryBot()
		if strings.TrimSpace(botName) != "" {
			pb.Name = strings.TrimSpace(botName)
			cfg.Service.AssistantName = pb.Name
		}
		pb.AppID = appID
		pb.AppSecret = appSecret
		pb.Brand = cfg.Feishu.Brand
		if ownerOpenID != "" {
			pb.OwnerOpenID = ownerOpenID
		}
		cfg.UpsertBot(pb)
		return
	}
	name := strings.TrimSpace(botName)
	if name == "" {
		name = "Bot-" + appID[max(0, len(appID)-4):]
	}
	botID := config.SanitizeBotID(name)
	nb := cfg.PrimaryBot()
	nb.BotID = botID
	nb.Name = name
	nb.IsPrimary = false
	nb.AppID = appID
	nb.AppSecret = appSecret
	nb.Brand = brand
	if ownerOpenID != "" {
		nb.OwnerOpenID = ownerOpenID
	}
	nb.ConsultProject = filepath.Join(cfg.Service.BotHubRoot, "bots", botID, "consult")
	nb.WorkExecProject = filepath.Join(cfg.Service.BotHubRoot, "bots", botID, "work")
	cfg.UpsertBot(nb)
}

func runDoctor(args []string) {
	fs := flag.NewFlagSet("doctor", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	asJSON := fs.Bool("json", false, "output json")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fatal(err)
	}
	rep := service.RunDoctor(cfg)
	if *asJSON {
		emitJSON(rep)
		return
	}
	fmt.Printf("bot-hub doctor (%s/%s)\n", rep.OS, rep.Arch)
	fmt.Printf("  Config:  %s (exists=%v)\n", rep.ConfigPath, rep.ConfigExists)
	fmt.Printf("  Feishu:  ready=%v\n", rep.FeishuReady)
	fmt.Printf("  Engines: codex=%q claude=%q antigravity=%q\n",
		rep.Engines[config.EngineCodex], rep.Engines[config.EngineClaude], rep.Engines[config.EngineAntigravity])
	fmt.Printf("  Service: %s (loaded=%v)\n", rep.ServiceLabel, rep.ServiceLoaded)
	fmt.Printf("  Console: %s\n", rep.ConsoleURL)
	for _, s := range rep.NextSteps {
		fmt.Printf("  Next:    %s\n", s)
	}
}

func runService(args []string) {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: bot-hub service <install|start|stop|restart|uninstall|status>")
		os.Exit(1)
	}
	action := args[0]
	fs := flag.NewFlagSet("service", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	_ = fs.Parse(args[1:])

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fatal(err)
	}
	switch action {
	case "install":
		p, err := service.Install(cfg)
		if err != nil {
			fatal(err)
		}
		fmt.Printf("Installed LaunchAgent: %s\n", p)
	case "start":
		if err := service.Start(cfg); err != nil {
			fatal(err)
		}
		fmt.Printf("Started & verified healthy: %s (%s:%d)\n", config.LaunchdLabel, cfg.Console.Host, cfg.Console.Port)
	case "stop":
		if err := service.Stop(); err != nil {
			fatal(err)
		}
		fmt.Printf("Stopped: %s\n", config.LaunchdLabel)
	case "restart":
		if err := service.Restart(cfg); err != nil {
			fatal(err)
		}
		fmt.Printf("Restarted & verified healthy: %s (%s:%d)\n", config.LaunchdLabel, cfg.Console.Host, cfg.Console.Port)
	case "uninstall":
		if err := service.Uninstall(); err != nil {
			fatal(err)
		}
		fmt.Printf("Uninstalled: %s\n", config.LaunchdLabel)
	case "status":
		emitJSON(map[string]any{
			"label":  config.LaunchdLabel,
			"plist":  service.PlistPath(),
			"loaded": service.IsLoaded(),
		})
	default:
		fmt.Fprintf(os.Stderr, "unknown service action: %s\n", action)
		os.Exit(1)
	}
}

func runUpdate(args []string) {
	fs := flag.NewFlagSet("update", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	repoFlag := fs.String("repo", "", "optional GitHub owner/repo override")
	checkOnly := fs.Bool("check", false, "check only without installing")
	asJSON := fs.Bool("json", false, "output json")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fatal(err)
	}
	if strings.TrimSpace(*repoFlag) != "" {
		cfg.Service.UpdateRepo = strings.TrimSpace(*repoFlag)
	}
	ctx := context.Background()
	if *checkOnly {
		info := service.CheckUpdate(ctx, cfg, Version, true)
		if *asJSON {
			emitJSON(info)
			return
		}
		fmt.Printf("Current: %s  Latest: %s\n%s\n", info.CurrentVersion, info.LatestVersion, info.Message)
		return
	}
	info, err := service.ApplyUpdate(ctx, cfg, Version)
	if err != nil {
		if *asJSON {
			emitJSON(map[string]any{"ok": false, "error": err.Error(), "info": info})
			os.Exit(1)
		}
		fatal(err)
	}
	if service.IsLoaded() {
		_ = service.Restart(cfg)
	}
	if *asJSON {
		emitJSON(map[string]any{"ok": true, "info": info})
		return
	}
	fmt.Println(info.Message)
}

func runServe(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fatal(err)
	}
	if err := cfg.EnsureDirs(); err != nil {
		fatal(err)
	}

	dbPath := filepath.Join(cfg.Service.StateDir, "bridge.sqlite3")
	st, err := store.Open(dbPath)
	if err != nil {
		fatal(err)
	}
	defer st.Close()

	execEngine := executor.NewDirectExecutor(cfg)
	cls := executor.NewClassifier(cfg, execEngine)
	orca := takeover.NewOrcaClient(cfg)
	rt := router.New(cfg, st, execEngine, cls, orca)
	cm := custody.NewManager(cfg, st, rt, cls)
	sc := scheduler.New(cfg, st, execEngine, rt)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var botMu sync.Mutex
	botCancels := map[string]context.CancelFunc{}

	stopBotWS := func(botID string) {
		id := config.SanitizeBotID(botID)
		botMu.Lock()
		if cancel, ok := botCancels[id]; ok {
			cancel()
			delete(botCancels, id)
		}
		botMu.Unlock()
		rt.UnregisterBotClient(id)
	}

	startBotWS := func(bot config.BotConfig) {
		if bot.AppID == "" || bot.AppSecret == "" {
			return
		}
		id := config.SanitizeBotID(bot.BotID)
		botMu.Lock()
		if prev, ok := botCancels[id]; ok {
			prev()
		}
		bCtx, bCancel := context.WithCancel(ctx)
		botCancels[id] = bCancel
		botMu.Unlock()

		client := feishu.NewBotClient(bot.BotID, bot.AppID, bot.AppSecret, bot.Brand)
		rt.RegisterBotClient(bot.BotID, client)
		go func() {
			for {
				if err := client.StartWS(bCtx); err != nil && bCtx.Err() == nil {
					log.Printf("[feishu:%s] ws exited: %v; reconnecting in 5s", bot.BotID, err)
				}
				select {
				case <-bCtx.Done():
					return
				case <-time.After(5 * time.Second):
				}
			}
		}()
	}

	for _, bot := range cfg.Bots {
		startBotWS(bot)
	}

	cm.Start(ctx)
	if err := sc.Start(); err != nil {
		log.Printf("WARN: scheduler start failed: %v", err)
	}
	defer sc.Stop()

	srv, err := console.NewServer(cfg, st, rt, cm, sc, startBotWS)
	if err != nil {
		fatal(err)
	}
	srv.SetVersion(Version)
	srv.SetOnBotDeleted(stopBotWS)
	log.Printf("bot-hub %s serving console at http://%s:%d (state=%s)", Version, cfg.Console.Host, cfg.Console.Port, dbPath)
	if err := srv.Start(ctx); err != nil {
		fatal(err)
	}
}

func emitJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func fatal(err error) {
	fmt.Fprintf(os.Stderr, "error: %v\n", err)
	os.Exit(1)
}
