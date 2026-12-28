package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/scheduler"
	"github.com/agent-bridge/bot-hub/internal/store"
)

func runCron(args []string) {
	if len(args) == 0 {
		printCronUsage()
		return
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	rest := args[1:]
	switch sub {
	case "list", "ls":
		runCronList(rest)
	case "add", "create":
		runCronAdd(rest)
	case "edit", "update":
		runCronEdit(rest)
	case "run", "exec", "trigger":
		runCronRun(rest)
	case "enable":
		runCronToggle(rest, true)
	case "disable":
		runCronToggle(rest, false)
	case "del", "delete", "rm", "remove":
		runCronDelete(rest)
	case "help", "--help", "-h":
		printCronUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown cron subcommand: %s\n\n", sub)
		printCronUsage()
		os.Exit(1)
	}
}

func printCronUsage() {
	fmt.Print(`bot-hub cron — Manage built-in bot-hub scheduled jobs (replaces macOS launchd / crontab)

Usage:
  bot-hub cron list [--bot <bot_id>] [--json]
  bot-hub cron add --name <name> --cron "<min hour dom mon dow>" --prompt "<prompt>" [options]
  bot-hub cron edit <job_id> [options]
  bot-hub cron run <job_id> [--dry-run] [--json]
  bot-hub cron enable <job_id> [--json]
  bot-hub cron disable <job_id> [--json]
  bot-hub cron del <job_id> [--json]

Add / Edit Options:
  --bot <bot_id>           Target bot ID (defaults to $BOT_HUB_BOT_ID or primary bot)
  --name <name>            Job display name
  --cron <expr>            Standard 5-field cron expression (e.g. "23 * * * *", "0 9 * * 1-5")
  --prompt <text>          Prompt executed by the agent on each run
  --access <read|write>    Execution access mode (default: read)
  --tz <timezone>          IANA timezone (default: Asia/Shanghai)
  --owner-dm               Deliver result to owner's bot DM (default when in DM or no target set)
  --chat <chat_id>         Deliver result to a group chat_id (repeatable; defaults to $BOT_HUB_CHAT_ID in groups)
  --user <open_id>         Deliver result to a user open_id (repeatable)
  --send-as <bot|user>     Delivery identity for --chat/--user targets (default: bot for chat, user for user)
  --delivery <notify|none> Delivery mode (default: notify; use "none" to record only)
  --engine <name>          Optional engine override (codex | antigravity | claude)
  --model <model>          Optional model override
  --effort <level>         Optional reasoning effort override
  --timeout <seconds>      Execution timeout in seconds (default: 1800)
  --disabled               Create job in disabled state (add only)
  --enable / --disable     Toggle enabled state (edit only)
  --json                   Output structured JSON

Conditional Silent Alerts:
  In the job prompt, instruct the agent to reply with exactly "[NO_NOTIFY]" when no alert
  condition is met; bot-hub will record the run as ok and skip pushing any chat notification.
`)
}

type multiStringFlag []string

func (m *multiStringFlag) String() string { return strings.Join(*m, ",") }
func (m *multiStringFlag) Set(v string) error {
	for _, part := range strings.Split(v, ",") {
		if s := strings.TrimSpace(part); s != "" {
			*m = append(*m, s)
		}
	}
	return nil
}

func cronDaemonBaseURL(cfg *config.Config) string {
	if u := strings.TrimSpace(os.Getenv("BOT_HUB_URL")); u != "" {
		return strings.TrimRight(u, "/")
	}
	host := strings.TrimSpace(cfg.Console.Host)
	if host == "" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	port := cfg.Console.Port
	if port <= 0 {
		port = 8766
	}
	return fmt.Sprintf("http://%s:%d", host, port)
}

func readCronAdminToken(cfg *config.Config) string {
	tokPath := filepath.Join(cfg.Service.StateDir, "admin.token")
	b, err := os.ReadFile(tokPath)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func cronAPIRequest(cfg *config.Config, method, path string, payload any) (int, []byte, error) {
	baseURL := cronDaemonBaseURL(cfg)
	token := readCronAdminToken(cfg)
	if token == "" {
		return 0, nil, fmt.Errorf("未读取到 admin.token（请确认当前以主人权限运行且已初始化 ~/.bot-hub）")
	}
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, baseURL+path, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("X-FOB-Admin-Token", token)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			Proxy: nil, // always bypass proxy for loopback daemon
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return resp.StatusCode, data, err
}

func loadCronConfig(cfgPath string) *config.Config {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		fatal(err)
	}
	return cfg
}

func openCronStoreFallback(cfg *config.Config) *store.Store {
	if err := cfg.EnsureDirs(); err != nil {
		fatal(err)
	}
	st, err := store.Open(filepath.Join(cfg.Service.StateDir, "bridge.sqlite3"))
	if err != nil {
		fatal(err)
	}
	return st
}

func buildCronDeliveryTargets(ownerDM bool, chats, users []string, sendAs string, useEnvDefault bool) []store.DeliveryTarget {
	var targets []store.DeliveryTarget
	if ownerDM {
		targets = append(targets, store.DeliveryTarget{Kind: "owner_dm", Label: "私聊主人", SendAs: "bot"})
	}
	for _, cid := range chats {
		sa := strings.ToLower(strings.TrimSpace(sendAs))
		if sa != "user" {
			sa = "bot"
		}
		targets = append(targets, store.DeliveryTarget{Kind: "chat", ChatID: cid, Label: cid, SendAs: sa})
	}
	for _, uid := range users {
		sa := strings.ToLower(strings.TrimSpace(sendAs))
		if sa != "bot" {
			sa = "user"
		}
		targets = append(targets, store.DeliveryTarget{Kind: "user", OpenID: uid, Label: uid, SendAs: sa})
	}
	if len(targets) == 0 && useEnvDefault {
		envChatID := strings.TrimSpace(os.Getenv("BOT_HUB_CHAT_ID"))
		envChatType := strings.ToLower(strings.TrimSpace(os.Getenv("BOT_HUB_CHAT_TYPE")))
		if envChatType == "group" && envChatID != "" {
			targets = append(targets, store.DeliveryTarget{Kind: "chat", ChatID: envChatID, Label: envChatID, SendAs: "bot"})
		} else {
			targets = append(targets, store.DeliveryTarget{Kind: "owner_dm", Label: "私聊主人", SendAs: "bot"})
		}
	}
	return store.NormalizeDeliveryTargets(targets)
}

func resolveCronBotID(cfg *config.Config, flagVal string) string {
	if s := strings.TrimSpace(flagVal); s != "" {
		return config.SanitizeBotID(s)
	}
	if s := strings.TrimSpace(os.Getenv("BOT_HUB_BOT_ID")); s != "" {
		return config.SanitizeBotID(s)
	}
	pb := cfg.PrimaryBot()
	if pb.BotID != "" {
		return pb.BotID
	}
	return "main"
}

func runCronList(args []string) {
	fs := flag.NewFlagSet("cron list", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	botID := fs.String("bot", "", "filter by bot_id")
	asJSON := fs.Bool("json", false, "output json")
	_ = fs.Parse(args)

	cfg := loadCronConfig(*cfgPath)
	path := "/api/crons"
	if strings.TrimSpace(*botID) != "" {
		path += "?bot_id=" + strings.TrimSpace(*botID)
	}
	var jobs []store.ScheduledJob
	status, raw, err := cronAPIRequest(cfg, http.MethodGet, path, nil)
	if err == nil && status == http.StatusOK {
		var resp struct {
			Jobs []store.ScheduledJob `json:"jobs"`
		}
		if json.Unmarshal(raw, &resp) == nil {
			jobs = resp.Jobs
		}
	} else {
		st := openCronStoreFallback(cfg)
		defer st.Close()
		jobs, err = st.ListScheduledJobs(strings.TrimSpace(*botID))
		if err != nil {
			fatal(err)
		}
	}

	if *asJSON {
		emitJSON(map[string]any{"ok": true, "count": len(jobs), "jobs": jobs})
		return
	}
	if len(jobs) == 0 {
		fmt.Println("暂无定时任务")
		return
	}
	for _, j := range jobs {
		state := "enabled"
		if !j.Enabled {
			state = "disabled"
		}
		if j.Running {
			state = "running"
		}
		nextStr := "-"
		if j.NextRunAt != nil && *j.NextRunAt > 0 {
			nextStr = time.Unix(int64(*j.NextRunAt), 0).Format("2006-01-02 15:04")
		}
		fmt.Printf("%s  [%s]  bot=%s  cron=%q  access=%s  next=%s  %s\n",
			j.JobID, state, j.BotID, j.CronExpr, j.Access, nextStr, j.Name)
	}
}

func runCronAdd(args []string) {
	fs := flag.NewFlagSet("cron add", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	botID := fs.String("bot", "", "bot id")
	name := fs.String("name", "", "job name")
	cronExpr := fs.String("cron", "", "5-field cron expression")
	prompt := fs.String("prompt", "", "agent prompt")
	access := fs.String("access", "read", "read or write")
	tz := fs.String("tz", "Asia/Shanghai", "timezone")
	ownerDM := fs.Bool("owner-dm", false, "deliver to owner DM")
	var chats multiStringFlag
	var users multiStringFlag
	fs.Var(&chats, "chat", "deliver to group chat_id (repeatable)")
	fs.Var(&users, "user", "deliver to user open_id (repeatable)")
	sendAs := fs.String("send-as", "", "bot or user")
	delivery := fs.String("delivery", "notify", "notify or none")
	engine := fs.String("engine", "", "optional engine override")
	model := fs.String("model", "", "optional model override")
	effort := fs.String("effort", "", "optional effort override")
	timeout := fs.Int("timeout", 1800, "timeout seconds")
	disabled := fs.Bool("disabled", false, "create disabled")
	asJSON := fs.Bool("json", false, "output json")
	_ = fs.Parse(args)

	if strings.TrimSpace(*name) == "" || strings.TrimSpace(*cronExpr) == "" || strings.TrimSpace(*prompt) == "" {
		fatal(fmt.Errorf("--name、--cron 和 --prompt 均为必填项"))
	}
	if _, err := scheduler.PreviewCron(*cronExpr, *tz, 1); err != nil {
		fatal(fmt.Errorf("Cron 表达式无效：%w", err))
	}
	acc := strings.ToLower(strings.TrimSpace(*access))
	if acc != "write" {
		acc = "read"
	}
	delMode := strings.ToLower(strings.TrimSpace(*delivery))
	if delMode != "none" {
		delMode = "notify"
	}

	cfg := loadCronConfig(*cfgPath)
	targets := buildCronDeliveryTargets(*ownerDM, chats, users, *sendAs, delMode != "none")
	job := store.ScheduledJob{
		Name:               strings.TrimSpace(*name),
		Enabled:            !*disabled,
		BotID:              resolveCronBotID(cfg, *botID),
		CronExpr:           strings.TrimSpace(*cronExpr),
		Timezone:           strings.TrimSpace(*tz),
		Prompt:             strings.TrimSpace(*prompt),
		Access:             acc,
		AgentOverride:      strings.TrimSpace(*engine),
		ModelOverride:      strings.TrimSpace(*model),
		EffortOverride:     strings.TrimSpace(*effort),
		FastOverride:       -1,
		DeliveryMode:       delMode,
		DeliveryTargets:    targets,
		NotifyOnFailure:    true,
		TimeoutSeconds:     *timeout,
		MissedGraceMinutes: 30,
	}

	var saved store.ScheduledJob
	status, raw, err := cronAPIRequest(cfg, http.MethodPost, "/api/crons/save", map[string]any{"job": job})
	if err == nil {
		var resp struct {
			OK    bool               `json:"ok"`
			Error string             `json:"error"`
			Job   store.ScheduledJob `json:"job"`
		}
		_ = json.Unmarshal(raw, &resp)
		if status != http.StatusOK || !resp.OK {
			msg := resp.Error
			if msg == "" {
				msg = string(raw)
			}
			fatal(fmt.Errorf("保存定时任务失败 (HTTP %d): %s", status, msg))
		}
		saved = resp.Job
	} else {
		// Daemon unreachable: persist directly to SQLite so next daemon startup picks it up
		if job.Enabled {
			job.NextRunAt = scheduler.NextRunTimestamp(job.CronExpr, job.Timezone)
		}
		st := openCronStoreFallback(cfg)
		defer st.Close()
		saved, err = st.UpsertScheduledJob(job)
		if err != nil {
			fatal(err)
		}
	}

	if *asJSON {
		emitJSON(map[string]any{"ok": true, "job": saved})
		return
	}
	nextStr := "-"
	if saved.NextRunAt != nil && *saved.NextRunAt > 0 {
		nextStr = time.Unix(int64(*saved.NextRunAt), 0).Format("2006-01-02 15:04")
	}
	fmt.Printf("已创建定时任务 %s（%s）\n  Bot: %s | Cron: %s (%s) | 权限: %s | 下次执行: %s\n",
		saved.JobID, saved.Name, saved.BotID, saved.CronExpr, saved.Timezone, saved.Access, nextStr)
}

func runCronEdit(args []string) {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		fatal(fmt.Errorf("usage: bot-hub cron edit <job_id> [options]"))
	}
	jobID := strings.TrimSpace(args[0])
	fs := flag.NewFlagSet("cron edit", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	botID := fs.String("bot", "", "bot id")
	name := fs.String("name", "", "job name")
	cronExpr := fs.String("cron", "", "cron expression")
	prompt := fs.String("prompt", "", "prompt")
	access := fs.String("access", "", "read or write")
	tz := fs.String("tz", "", "timezone")
	ownerDM := fs.Bool("owner-dm", false, "replace delivery targets with owner DM")
	var chats multiStringFlag
	var users multiStringFlag
	fs.Var(&chats, "chat", "replace delivery targets with group chat_id (repeatable)")
	fs.Var(&users, "user", "replace delivery targets with user open_id (repeatable)")
	sendAs := fs.String("send-as", "", "bot or user")
	delivery := fs.String("delivery", "", "notify or none")
	engine := fs.String("engine", "", "engine override")
	model := fs.String("model", "", "model override")
	effort := fs.String("effort", "", "effort override")
	timeout := fs.Int("timeout", 0, "timeout seconds")
	enableFlag := fs.Bool("enable", false, "enable job")
	disableFlag := fs.Bool("disable", false, "disable job")
	asJSON := fs.Bool("json", false, "output json")
	_ = fs.Parse(args[1:])

	cfg := loadCronConfig(*cfgPath)
	var existing *store.ScheduledJob
	status, raw, err := cronAPIRequest(cfg, http.MethodGet, "/api/crons", nil)
	if err == nil && status == http.StatusOK {
		var resp struct {
			Jobs []store.ScheduledJob `json:"jobs"`
		}
		if json.Unmarshal(raw, &resp) == nil {
			for i := range resp.Jobs {
				if resp.Jobs[i].JobID == jobID {
					cp := resp.Jobs[i]
					existing = &cp
					break
				}
			}
		}
	} else {
		st := openCronStoreFallback(cfg)
		defer st.Close()
		existing, err = st.GetScheduledJob(jobID)
		if err != nil {
			fatal(err)
		}
	}
	if existing == nil {
		fatal(fmt.Errorf("未找到定时任务：%s", jobID))
	}

	job := *existing
	if strings.TrimSpace(*botID) != "" {
		job.BotID = config.SanitizeBotID(*botID)
	}
	if strings.TrimSpace(*name) != "" {
		job.Name = strings.TrimSpace(*name)
	}
	if strings.TrimSpace(*cronExpr) != "" {
		job.CronExpr = strings.TrimSpace(*cronExpr)
	}
	if strings.TrimSpace(*tz) != "" {
		job.Timezone = strings.TrimSpace(*tz)
	}
	if strings.TrimSpace(*prompt) != "" {
		job.Prompt = strings.TrimSpace(*prompt)
	}
	if strings.TrimSpace(*access) != "" {
		if strings.EqualFold(*access, "write") {
			job.Access = "write"
		} else {
			job.Access = "read"
		}
	}
	if strings.TrimSpace(*delivery) != "" {
		if strings.EqualFold(*delivery, "none") {
			job.DeliveryMode = "none"
		} else {
			job.DeliveryMode = "notify"
		}
	}
	if *ownerDM || len(chats) > 0 || len(users) > 0 {
		job.DeliveryTargets = buildCronDeliveryTargets(*ownerDM, chats, users, *sendAs, false)
	}
	if strings.TrimSpace(*engine) != "" {
		job.AgentOverride = strings.TrimSpace(*engine)
	}
	if strings.TrimSpace(*model) != "" {
		job.ModelOverride = strings.TrimSpace(*model)
	}
	if strings.TrimSpace(*effort) != "" {
		job.EffortOverride = strings.TrimSpace(*effort)
	}
	if *timeout > 0 {
		job.TimeoutSeconds = *timeout
	}
	if *enableFlag {
		job.Enabled = true
	}
	if *disableFlag {
		job.Enabled = false
	}

	var saved store.ScheduledJob
	status, raw, err = cronAPIRequest(cfg, http.MethodPost, "/api/crons/save", map[string]any{"job": job})
	if err == nil {
		var resp struct {
			OK    bool               `json:"ok"`
			Error string             `json:"error"`
			Job   store.ScheduledJob `json:"job"`
		}
		_ = json.Unmarshal(raw, &resp)
		if status != http.StatusOK || !resp.OK {
			fatal(fmt.Errorf("更新定时任务失败 (HTTP %d): %s", status, resp.Error))
		}
		saved = resp.Job
	} else {
		if job.Enabled {
			job.NextRunAt = scheduler.NextRunTimestamp(job.CronExpr, job.Timezone)
		} else {
			job.NextRunAt = nil
		}
		st := openCronStoreFallback(cfg)
		defer st.Close()
		saved, err = st.UpsertScheduledJob(job)
		if err != nil {
			fatal(err)
		}
	}
	if *asJSON {
		emitJSON(map[string]any{"ok": true, "job": saved})
		return
	}
	fmt.Printf("已更新定时任务 %s（%s）\n", saved.JobID, saved.Name)
}

func runCronToggle(args []string, enabled bool) {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		action := "enable"
		if !enabled {
			action = "disable"
		}
		fatal(fmt.Errorf("usage: bot-hub cron %s <job_id> [--json]", action))
	}
	jobID := strings.TrimSpace(args[0])
	fs := flag.NewFlagSet("cron toggle", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	asJSON := fs.Bool("json", false, "output json")
	_ = fs.Parse(args[1:])

	cfg := loadCronConfig(*cfgPath)
	status, raw, err := cronAPIRequest(cfg, http.MethodPost, "/api/crons/toggle", map[string]any{
		"job_id":  jobID,
		"enabled": enabled,
	})
	if err != nil {
		st := openCronStoreFallback(cfg)
		defer st.Close()
		if tErr := st.ToggleScheduledJob(jobID, enabled); tErr != nil {
			fatal(tErr)
		}
	} else if status != http.StatusOK {
		fatal(fmt.Errorf("操作失败 (HTTP %d): %s", status, string(raw)))
	}
	if *asJSON {
		emitJSON(map[string]any{"ok": true, "job_id": jobID, "enabled": enabled})
		return
	}
	if enabled {
		fmt.Printf("已启用定时任务 %s\n", jobID)
	} else {
		fmt.Printf("已停用定时任务 %s\n", jobID)
	}
}

func runCronDelete(args []string) {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		fatal(fmt.Errorf("usage: bot-hub cron del <job_id> [--json]"))
	}
	jobID := strings.TrimSpace(args[0])
	fs := flag.NewFlagSet("cron del", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	asJSON := fs.Bool("json", false, "output json")
	_ = fs.Parse(args[1:])

	cfg := loadCronConfig(*cfgPath)
	status, raw, err := cronAPIRequest(cfg, http.MethodPost, "/api/crons/delete", map[string]any{"job_id": jobID})
	if err != nil {
		st := openCronStoreFallback(cfg)
		defer st.Close()
		if dErr := st.DeleteScheduledJob(jobID); dErr != nil {
			fatal(dErr)
		}
	} else if status != http.StatusOK {
		fatal(fmt.Errorf("删除失败 (HTTP %d): %s", status, string(raw)))
	}
	if *asJSON {
		emitJSON(map[string]any{"ok": true, "job_id": jobID, "deleted": true})
		return
	}
	fmt.Printf("已删除定时任务 %s\n", jobID)
}

func runCronRun(args []string) {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		fatal(fmt.Errorf("usage: bot-hub cron run <job_id> [--dry-run] [--json]"))
	}
	jobID := strings.TrimSpace(args[0])
	fs := flag.NewFlagSet("cron run", flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultConfigPath(), "config path")
	dryRun := fs.Bool("dry-run", false, "execute without delivering chat notification")
	asJSON := fs.Bool("json", false, "output json")
	_ = fs.Parse(args[1:])

	cfg := loadCronConfig(*cfgPath)
	status, raw, err := cronAPIRequest(cfg, http.MethodPost, "/api/crons/run", map[string]any{
		"job_id":           jobID,
		"dry_run_delivery": *dryRun,
	})
	if err != nil {
		fatal(fmt.Errorf("触发执行失败（请确认 bot-hub 服务正在运行）：%w", err))
	}
	var resp map[string]any
	_ = json.Unmarshal(raw, &resp)
	if status != http.StatusOK {
		errMsg, _ := resp["error"].(string)
		if errMsg == "" {
			errMsg = string(raw)
		}
		fatal(fmt.Errorf("触发执行失败 (HTTP %d): %s", status, errMsg))
	}
	if *asJSON {
		emitJSON(resp)
		return
	}
	if *dryRun {
		fmt.Printf("已触发定时任务 %s 试跑（不推送消息）\n", jobID)
	} else {
		fmt.Printf("已触发定时任务 %s 立即执行\n", jobID)
	}
}
