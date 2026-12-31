package console

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/scheduler"
	"github.com/agent-bridge/bot-hub/internal/service"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// Monitor endpoints for the BotHub real-time monitoring dashboard.

func processRSSMB() float64 {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return 0
	}
	kb, err := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
	if err != nil || kb <= 0 {
		return 0
	}
	return kb / 1024.0
}

func dirSizeAndCount(root string) (int64, int) {
	var total int64
	var files int
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d == nil {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			total += info.Size()
			files++
		}
		return nil
	})
	return total, files
}

func (s *Server) computeStorageUsage() map[string]any {
	var dbBytes int64
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if info, err := os.Stat(s.store.DBPath + suffix); err == nil {
			dbBytes += info.Size()
		}
	}
	attBytes, attCount := dirSizeAndCount(s.cfg.AttachmentsDir())
	logBytes, logCount := dirSizeAndCount(s.cfg.LogsDir())

	return map[string]any{
		"root":              s.cfg.Service.BotHubRoot,
		"db_bytes":          dbBytes,
		"attachments_bytes": attBytes,
		"attachments_count": attCount,
		"logs_bytes":        logBytes,
		"logs_count":        logCount,
		"total_bytes":       dbBytes + attBytes + logBytes,
	}
}

func botPlatformMap(bots []config.BotConfig) map[string]string {
	botPlatforms := make(map[string]string, len(bots))
	for _, b := range bots {
		botPlatforms[config.SanitizeBotID(b.BotID)] = im.NormalizePlatform(b.Platform)
	}
	return botPlatforms
}

func (s *Server) handleMonitorOverview(w http.ResponseWriter, r *http.Request) {
	window := strings.TrimSpace(r.URL.Query().Get("window"))
	if window != "7d" {
		window = "24h"
	}

	bots := s.cfg.BotsSnapshot()
	botPlatforms := botPlatformMap(bots)
	latency, _ := s.store.Sessions.Latency(window)
	stats, err := s.store.QueryMonitorStats(window, botPlatforms)
	if err != nil {
		http.Error(w, "读取消息监控失败", http.StatusInternalServerError)
		return
	}

	// Scheduled jobs live summary (also count per-bot enabled/running crons)
	jobs, _ := s.store.ListScheduledJobs("")
	enabledCrons := 0
	runningJobs := make([]map[string]any, 0)
	runningCronsByBot := map[string]int{}
	enabledCronsByBot := map[string]int{}
	totalCronsByBot := map[string]int{}
	var nextRunAt *float64
	nextJobName := ""
	nowUnix := float64(time.Now().Unix())
	for _, j := range jobs {
		bid := config.SanitizeBotID(j.BotID)
		totalCronsByBot[bid]++
		if s.scheduler.IsRunning(j.JobID) {
			runningCronsByBot[bid]++
			runningJobs = append(runningJobs, map[string]any{
				"job_id": j.JobID,
				"name":   j.Name,
				"bot_id": j.BotID,
			})
		}
		if j.Enabled {
			enabledCrons++
			enabledCronsByBot[bid]++
			nr := j.NextRunAt
			if nr == nil || *nr <= nowUnix {
				nr = scheduler.NextRunTimestamp(j.CronExpr, j.Timezone)
			}
			if nr != nil && (nextRunAt == nil || *nr < *nextRunAt) {
				v := *nr
				nextRunAt = &v
				nextJobName = j.Name
			}
		}
	}

	// Per-bot live status & metrics
	botNames := map[string]string{}
	byPlatform := map[string]map[string]int{}
	botsOut := make([]map[string]any, 0, len(bots))
	connectedCount := 0
	hasFeishuBot := false
	for _, b := range bots {
		if strings.TrimSpace(b.AppID) == "" {
			continue
		}
		bid := config.SanitizeBotID(b.BotID)
		plat := botPlatforms[bid]
		botNames[bid] = b.Name
		if plat == im.PlatformFeishu && strings.TrimSpace(b.AppSecret) != "" {
			hasFeishuBot = true
		}
		botEnabled := b.IsEnabled()
		connState, conn, connAt, connErr := "disabled", false, int64(0), ""
		if botEnabled {
			connState, conn, connAt, connErr = s.router.BotConnectionInfo(b.BotID)
		}
		if conn {
			connectedCount++
		}
		pm := byPlatform[plat]
		if pm == nil {
			pm = map[string]int{"total": 0, "connected": 0}
			byPlatform[plat] = pm
		}
		if botEnabled {
			pm["total"]++
			if conn {
				pm["connected"]++
			}
		}
		bm := stats.ByBot[bid]
		cb := stats.CronByBot[bid]
		botsOut = append(botsOut, map[string]any{
			"bot_id":            b.BotID,
			"name":              b.Name,
			"enabled":           botEnabled,
			"platform":          plat,
			"avatar":            b.Avatar,
			"app_id":            b.AppID,
			"brand":             b.Brand,
			"connected":         conn,
			"conn_state":        connState,
			"connected_at":      connAt,
			"conn_error":        connErr,
			"group_count":       len(b.Groups),
			"active_works":      stats.ActiveByBot[bid],
			"running_crons":     runningCronsByBot[bid],
			"enabled_crons":     enabledCronsByBot[bid],
			"total_crons":       totalCronsByBot[bid],
			"cron_24h_ok":       cb[0],
			"cron_24h_failed":   cb[1],
			"pending_approvals": s.store.CountPendingApprovals(b.BotID),
			"msg_count":         bm.Total,
			"success_count":     bm.Success,
			"silent_count":      bm.Statuses["silent"],
			"error_count":       bm.Statuses["failed"],
			"avg_duration_ms":   bm.AvgDurationMs,
			"max_duration_ms":   bm.MaxDurationMs,
			"last_message_at":   bm.LastMessageAt,
		})
	}

	// Enrich top_chats with friendly bot_name and platform
	topChats := make([]map[string]any, 0, len(stats.TopChats))
	for _, c := range stats.TopChats {
		bid := config.SanitizeBotID(c.BotID)
		bname := botNames[bid]
		if bname == "" {
			bname = c.BotID
		}
		plat := botPlatforms[bid]
		if plat == "" {
			if strings.HasPrefix(c.ChatID, "dt:") {
				plat = im.PlatformDingTalk
			} else {
				plat = im.PlatformFeishu
			}
		}
		topChats = append(topChats, map[string]any{
			"chat_id":   c.ChatID,
			"chat_name": s.friendlyChatName(c.BotID, c.ChatID, c.ChatName, c.ChatType),
			"chat_type": c.ChatType,
			"bot_id":    c.BotID,
			"bot_name":  bname,
			"platform":  plat,
			"total":     c.Total,
			"statuses":  c.Statuses,
		})
	}

	// Personal custody live summary (independent per-platform config & polling for Feishu and DingTalk)
	fsPC := s.store.GetPersonalConfigFor("feishu")
	dtPC := s.store.GetPersonalConfigFor("dingtalk")
	acc := s.custody.AccountStatus()
	dtCtx, dtCancel := context.WithTimeout(r.Context(), 2*time.Second)
	dtAcc := s.custody.DingTalkAccountStatus(dtCtx)
	dtCancel()
	pendingDrafts := s.store.CountPendingPersonalDrafts()

	feishuLoggedIn := acc.LoggedIn
	dingtalkLoggedIn := dtAcc.LoggedIn
	feishuActive := fsPC.Enabled && hasFeishuBot && feishuLoggedIn
	dingtalkActive := dtPC.Enabled && dingtalkLoggedIn
	anyPersonalLoggedIn := feishuLoggedIn || dingtalkLoggedIn
	personalActive := feishuActive || dingtalkActive

	personalPlatforms := []map[string]any{
		{
			"platform":              im.PlatformFeishu,
			"enabled":               feishuActive,
			"config_enabled":        fsPC.Enabled,
			"logged_in":             feishuLoggedIn,
			"installed":             true,
			"user_name":             acc.UserName,
			"open_id":               acc.OpenID,
			"expires_at":            acc.ExpiresAt,
			"poll_interval_seconds": fsPC.PollIntervalSeconds,
			"last_poll_at":          fsPC.LastPollAt,
			"last_error":            fsPC.LastError,
			"funnel":                stats.PersonalFunnelByPlatform[im.PlatformFeishu],
		},
		{
			"platform":              im.PlatformDingTalk,
			"enabled":               dingtalkActive,
			"config_enabled":        dtPC.Enabled,
			"logged_in":             dingtalkLoggedIn,
			"installed":             dtAcc.Installed,
			"user_name":             dtAcc.UserName,
			"org_name":              dtAcc.OrgName,
			"poll_interval_seconds": dtPC.PollIntervalSeconds,
			"last_poll_at":          dtPC.LastPollAt,
			"last_error":            dtPC.LastError,
			"funnel":                stats.PersonalFunnelByPlatform[im.PlatformDingTalk],
		},
	}

	alerts := make([]store.MonitorAlert, 0, len(stats.RecentErrors)+2)
	for _, a := range stats.RecentErrors {
		if a.BotID != "" {
			bid := config.SanitizeBotID(a.BotID)
			if bn := botNames[bid]; bn != "" {
				a.BotName = bn
			}
			if pl := botPlatforms[bid]; pl != "" {
				a.Platform = pl
			}
		}
		alerts = append(alerts, a)
	}
	if strings.TrimSpace(dtPC.LastError) != "" {
		alerts = append([]store.MonitorAlert{{
			Kind:      "personal",
			BotID:     dtPC.DefaultBotID,
			Platform:  im.PlatformDingTalk,
			Title:     "个人托管轮询异常",
			Detail:    dtPC.LastError,
			Timestamp: dtPC.LastPollAt,
		}}, alerts...)
	}
	if strings.TrimSpace(fsPC.LastError) != "" {
		alerts = append([]store.MonitorAlert{{
			Kind:      "personal",
			BotID:     fsPC.DefaultBotID,
			Platform:  im.PlatformFeishu,
			Title:     "个人托管轮询异常",
			Detail:    fsPC.LastError,
			Timestamp: fsPC.LastPollAt,
		}}, alerts...)
	}

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rssMB := processRSSMB()
	heapMB := float64(ms.Alloc) / (1024 * 1024)
	if rssMB <= 0 {
		rssMB = float64(ms.Sys) / (1024 * 1024)
	}
	ver := s.version
	if ver == "" {
		ver = "v0.2.35"
	}

	recentCronRuns, _ := s.store.ListScheduledJobRuns("", 6)
	if recentCronRuns == nil {
		recentCronRuns = []store.ScheduledJobRun{}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"latency":      latency,
		"concurrency":  s.router.ConcurrencySnapshot(),
		"generated_at": float64(time.Now().Unix()),
		"service": func() map[string]any {
			cc := s.cfg.ConsoleSnapshot()
			return map[string]any{
				"version":        ver,
				"started_at":     float64(s.startedAt.Unix()),
				"uptime_seconds": int64(time.Since(s.startedAt).Seconds()),
				"enabled":        s.cfg.PolicySnapshot().Enabled,
				"service_loaded": service.IsLoaded(),
				"host":           cc.Host,
				"port":           cc.Port,
				"goroutines":     runtime.NumGoroutine(),
				"mem_rss_mb":     fmt.Sprintf("%.1f", rssMB),
				"mem_alloc_mb":   fmt.Sprintf("%.1f", heapMB),
				"go_version":     runtime.Version(),
			}
		}(),
		"bots": map[string]any{
			"total":       len(botsOut),
			"connected":   connectedCount,
			"by_platform": byPlatform,
			"items":       botsOut,
		},
		"personal": map[string]any{
			"enabled":               personalActive,
			"config_enabled":        fsPC.Enabled || dtPC.Enabled,
			"logged_in":             anyPersonalLoggedIn,
			"feishu_logged_in":      feishuLoggedIn,
			"dingtalk_logged_in":    dingtalkLoggedIn,
			"dingtalk_installed":    dtAcc.Installed,
			"dingtalk_user_name":    dtAcc.UserName,
			"user_name":             acc.UserName,
			"open_id":               acc.OpenID,
			"expires_at":            acc.ExpiresAt,
			"poll_interval_seconds": fsPC.PollIntervalSeconds,
			"last_poll_at":          fsPC.LastPollAt,
			"last_error":            fsPC.LastError,
			"pending_drafts":        pendingDrafts,
			"funnel":                stats.PersonalFunnel,
			"platforms":             personalPlatforms,
		},
		"crons": map[string]any{
			"total":         len(jobs),
			"enabled":       enabledCrons,
			"running":       len(runningJobs),
			"running_jobs":  runningJobs,
			"ok_24h":        stats.Cron24hOK,
			"failed_24h":    stats.Cron24hFailed,
			"next_job_name": nextJobName,
			"next_run_at":   nextRunAt,
			"recent_runs":   recentCronRuns,
		},
		"stats": map[string]any{
			"window":           stats.Window,
			"total_messages":   stats.Total,
			"statuses":         stats.Statuses,
			"success_messages": stats.Success,
			"by_route":         stats.ByRoute,
			"by_model":         stats.ByModel,
			"top_chats":        topChats,
			"timeline":         stats.Timeline,
		},
		"storage": s.computeStorageUsage(),
		"alerts":  alerts,
	})
}

func (s *Server) handleMonitorLogs(w http.ResponseWriter, r *http.Request) {
	fileKind := strings.TrimSpace(r.URL.Query().Get("file"))
	fname := "daemon.stderr.log"
	if fileKind == "stdout" {
		fname = "daemon.stdout.log"
	}
	maxLines := 120
	if n, err := strconv.Atoi(r.URL.Query().Get("lines")); err == nil && n > 0 && n <= 400 {
		maxLines = n
	}

	fullPath := filepath.Join(s.cfg.LogsDir(), fname)
	f, err := os.Open(fullPath)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":         true,
			"file":       fname,
			"path":       fullPath,
			"lines":      []string{},
			"updated_at": 0,
			"note":       "日志文件暂未生成",
		})
		return
	}
	defer f.Close()
	info, _ := f.Stat()
	var modTs float64
	var size int64
	if info != nil {
		modTs = float64(info.ModTime().Unix())
		size = info.Size()
	}
	// Tail-read at most last 256 KiB instead of reading multi-hundred-MB log files into memory
	const maxTailBytes int64 = 256 << 10
	startOff := int64(0)
	if size > maxTailBytes {
		startOff = size - maxTailBytes
	}
	if startOff > 0 {
		_, _ = f.Seek(startOff, io.SeekStart)
	}
	data, err := io.ReadAll(io.LimitReader(f, maxTailBytes))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	text := string(data)
	if startOff > 0 {
		// Drop partial first line when seeking into the middle of a file
		if idx := strings.IndexByte(text, '\n'); idx >= 0 {
			text = text[idx+1:]
		}
	}
	rawLines := strings.Split(strings.TrimRight(text, "\r\n"), "\n")
	if len(rawLines) > maxLines {
		rawLines = rawLines[len(rawLines)-maxLines:]
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"file":       fname,
		"path":       fullPath,
		"lines":      rawLines,
		"updated_at": modTs,
	})
}
