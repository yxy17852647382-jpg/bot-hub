package store

import (
	"database/sql"
	"sort"
	"strings"
	"time"
)

// MonitorStats holds real-time SQLite aggregations for the BotHub monitoring dashboard.
type MonitorStats struct {
	ActiveByBot              map[string]int                 `json:"-"`
	Window                   string                         `json:"window"`
	TotalMessages            int                            `json:"total_messages"`
	SuccessMessages          int                            `json:"success_messages"`
	ErrorMessages            int                            `json:"error_messages"`
	AvgDurationMs            int64                          `json:"avg_duration_ms"`
	ByBot                    []BotMetricRow                 `json:"by_bot"`
	ByRoute                  []RouteMetricRow               `json:"by_route"`
	ByModel                  []ModelMetricRow               `json:"by_model"`
	TopChats                 []ChatMetricRow                `json:"top_chats"`
	PersonalFunnel           PersonalFunnelStats            `json:"personal_funnel"`
	PersonalFunnelByPlatform map[string]PersonalFunnelStats `json:"personal_funnel_by_platform"`
	Timeline                 []TimelineBucket               `json:"timeline"`
	Cron24hOK                int                            `json:"cron_24h_ok"`
	Cron24hFailed            int                            `json:"cron_24h_failed"`
	CronByBot                map[string][2]int              `json:"-"` // bot_id -> [ok, failed] in last 24h
	RecentErrors             []MonitorAlert                 `json:"recent_errors"`
}

type BotMetricRow struct {
	Success int    `json:"success"`
	BotID   string `json:"bot_id"`
	Total   int    `json:"total"`

	Errors        int      `json:"errors"`
	AvgDurationMs int64    `json:"avg_duration_ms"`
	MaxDurationMs int64    `json:"max_duration_ms"`
	LastMessageAt *float64 `json:"last_message_at,omitempty"`
}

type RouteMetricRow struct {
	Route         string `json:"route"`
	Total         int    `json:"total"`
	Errors        int    `json:"errors"`
	AvgDurationMs int64  `json:"avg_duration_ms"`
}

type ModelMetricRow struct {
	Model         string `json:"model"`
	Calls         int    `json:"calls"`
	Errors        int    `json:"errors"`
	AvgDurationMs int64  `json:"avg_duration_ms"`
	MaxDurationMs int64  `json:"max_duration_ms"`
}

type ChatMetricRow struct {
	ChatID   string `json:"chat_id"`
	ChatName string `json:"chat_name"`
	ChatType string `json:"chat_type"`
	BotID    string `json:"bot_id"`
	Total    int    `json:"total"`
	Active   int    `json:"active"`

	AvgDurationMs int64 `json:"avg_duration_ms"`
}

type PersonalFunnelStats struct {
	Processing int `json:"processing"`
	Total      int `json:"total"`
	AutoSent   int `json:"auto_sent"`
	ManualSent int `json:"manual_sent"`
	Pending    int `json:"pending"`
	Todo       int `json:"todo"`
	Ignored    int `json:"ignored"`
	Failed     int `json:"failed"`
}

type TimelineBucket struct {
	Success int    `json:"success"`
	Label   string `json:"label"`
	Total   int    `json:"total"`
	Errors  int    `json:"errors"`
}

type MonitorAlert struct {
	Kind      string  `json:"kind"` // "message" | "cron" | "personal"
	BotID     string  `json:"bot_id"`
	BotName   string  `json:"bot_name,omitempty"`
	Platform  string  `json:"platform,omitempty"`
	Title     string  `json:"title"`
	Detail    string  `json:"detail"`
	Timestamp float64 `json:"timestamp"`
	RefID     string  `json:"ref_id,omitempty"`
}

func normalizeMonitorModelLabel(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if idx := strings.LastIndex(s, "->"); idx >= 0 {
		s = strings.TrimSpace(s[idx+2:])
	}
	s = strings.TrimPrefix(s, "router:")
	if idx := strings.Index(s, " ("); idx > 0 {
		s = strings.TrimSpace(s[:idx])
	}
	s = strings.ReplaceAll(s, " · ", "/")
	rawParts := strings.Split(s, "/")
	parts := make([]string, 0, len(rawParts))
	for _, p := range rawParts {
		if t := strings.TrimSpace(p); t != "" {
			parts = append(parts, t)
		}
	}
	if len(parts) == 0 {
		return ""
	}
	switch strings.ToLower(parts[0]) {
	case "antigravity", "agy":
		parts[0] = "Antigravity"
	case "codex":
		parts[0] = "Codex"
	case "claude":
		parts[0] = "Claude"
	}
	return strings.Join(parts, " / ")
}

func (s *Store) QueryMonitorStats(window string) MonitorStats {
	now := time.Now()
	is7d := window == "7d"
	if is7d {
		window = "7d"
	} else {
		window = "24h"
	}
	sinceTime := now.Add(-24 * time.Hour)
	if is7d {
		sinceTime = now.AddDate(0, 0, -6)
		sinceTime = time.Date(sinceTime.Year(), sinceTime.Month(), sinceTime.Day(), 0, 0, 0, 0, now.Location())
	}
	since := float64(sinceTime.Unix())

	out := MonitorStats{
		ActiveByBot: map[string]int{}, Window: window,
		ByBot:    []BotMetricRow{},
		ByRoute:  []RouteMetricRow{},
		ByModel:  []ModelMetricRow{},
		TopChats: []ChatMetricRow{},
		PersonalFunnelByPlatform: map[string]PersonalFunnelStats{
			"feishu":   {},
			"dingtalk": {},
		},
		Timeline:     []TimelineBucket{},
		CronByBot:    map[string][2]int{},
		RecentErrors: []MonitorAlert{},
	}

	// 直接计数，避免从有条数上限的工作事项列表反推总数。
	if rows, err := s.db.Query("SELECT bot_id,count(*) FROM work_sessions WHERE status IN ('running','pending_approval','taken_over') OR taken_over=1 GROUP BY bot_id"); err == nil {
		for rows.Next() {
			var id string
			var n int
			if rows.Scan(&id, &n) == nil {
				out.ActiveByBot[id] = n
			}
		}
		rows.Close()
	}
	// 送达口径与对话审查一致，等待审批、接管和取消均不计成功。
	var avgDur sql.NullFloat64
	_ = s.db.QueryRow(`SELECT
		COUNT(*),
		COALESCE(SUM(CASE WHEN status='done' AND replied_at>0 THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END), 0),
		COALESCE(AVG(CASE WHEN duration_ms > 0 THEN duration_ms END), 0)
		FROM conversation_turns WHERE created_at >= ?`, since).
		Scan(&out.TotalMessages, &out.SuccessMessages, &out.ErrorMessages, &avgDur)
	if avgDur.Valid {
		out.AvgDurationMs = int64(avgDur.Float64)
	}

	// 2. Per-bot message metrics within window (including peak duration)
	if rows, err := s.db.Query(`SELECT bot_id,
		COUNT(*), COUNT(*) FILTER(WHERE status='done' AND replied_at>0),
		COALESCE(SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END), 0),
		COALESCE(AVG(CASE WHEN duration_ms > 0 THEN duration_ms END), 0),
		COALESCE(MAX(duration_ms), 0),
		MAX(created_at)
		FROM conversation_turns WHERE created_at >= ? GROUP BY bot_id`, since); err == nil {
		defer rows.Close()
		for rows.Next() {
			var r BotMetricRow
			var avg sql.NullFloat64
			var lastAt sql.NullFloat64
			if rows.Scan(&r.BotID, &r.Total, &r.Success, &r.Errors, &avg, &r.MaxDurationMs, &lastAt) == nil {
				if avg.Valid {
					r.AvgDurationMs = int64(avg.Float64)
				}
				if lastAt.Valid {
					v := lastAt.Float64
					r.LastMessageAt = &v
				}
				out.ByBot = append(out.ByBot, r)
			}
		}
	}

	// 3. Per-route metrics within window
	if rows, err := s.db.Query(`SELECT route,
		COUNT(*),
		COALESCE(SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END), 0),
		COALESCE(AVG(CASE WHEN duration_ms > 0 THEN duration_ms END), 0)
		FROM conversation_turns WHERE created_at >= ? GROUP BY route ORDER BY COUNT(*) DESC`, since); err == nil {
		defer rows.Close()
		for rows.Next() {
			var r RouteMetricRow
			var avg sql.NullFloat64
			if rows.Scan(&r.Route, &r.Total, &r.Errors, &avg) == nil {
				if avg.Valid {
					r.AvgDurationMs = int64(avg.Float64)
				}
				out.ByRoute = append(out.ByRoute, r)
			}
		}
	}

	// 4. Per-model invocation & latency ranking (conversation_turns + scheduled_job_runs)
	type modelAcc struct {
		calls  int
		errors int
		durSum int64
		durCnt int64
		maxDur int64
	}
	modelMap := map[string]*modelAcc{}
	recordModel := func(rawModel string, isErr bool, durMs int64) {
		name := normalizeMonitorModelLabel(rawModel)
		if name == "" {
			return
		}
		acc := modelMap[name]
		if acc == nil {
			acc = &modelAcc{}
			modelMap[name] = acc
		}
		acc.calls++
		if isErr {
			acc.errors++
		}
		if durMs > 0 {
			acc.durSum += durMs
			acc.durCnt++
			if durMs > acc.maxDur {
				acc.maxDur = durMs
			}
		}
	}
	if rows, err := s.db.Query(`SELECT model_label, status, duration_ms FROM conversation_turns WHERE created_at >= ? AND model_label != ''`, since); err == nil {
		defer rows.Close()
		for rows.Next() {
			var ml, st string
			var dur int64
			if rows.Scan(&ml, &st, &dur) == nil {
				recordModel(ml, st == "failed", dur)
			}
		}
	}
	if rows, err := s.db.Query(`SELECT engine, model, status, duration_ms FROM scheduled_job_runs WHERE started_at >= ?`, since); err == nil {
		defer rows.Close()
		for rows.Next() {
			var eng, mdl, st string
			var dur int64
			if rows.Scan(&eng, &mdl, &st, &dur) == nil {
				label := strings.TrimSpace(mdl)
				if eng != "" && label != "" {
					label = eng + "/" + label
				} else if eng != "" {
					label = eng
				}
				recordModel(label, st == "error" || st == "partial_error", dur)
			}
		}
	}
	for k, acc := range modelMap {
		var avg int64
		if acc.durCnt > 0 {
			avg = acc.durSum / acc.durCnt
		}
		out.ByModel = append(out.ByModel, ModelMetricRow{
			Model:         k,
			Calls:         acc.calls,
			Errors:        acc.errors,
			AvgDurationMs: avg,
			MaxDurationMs: acc.maxDur,
		})
	}
	sort.Slice(out.ByModel, func(i, j int) bool {
		if out.ByModel[i].Calls != out.ByModel[j].Calls {
			return out.ByModel[i].Calls > out.ByModel[j].Calls
		}
		return out.ByModel[i].AvgDurationMs > out.ByModel[j].AvgDurationMs
	})
	if len(out.ByModel) > 8 {
		out.ByModel = out.ByModel[:8]
	}

	// 5. Top 5 most active chats / sources within window (grouped by bot_id + chat_id)
	if rows, err := s.db.Query(`SELECT chat_id,
		MAX(CASE WHEN chat_name != '' THEN chat_name ELSE chat_id END),
		MAX(chat_type),
		bot_id,
		COUNT(*),
		COALESCE(SUM(CASE WHEN status='done' AND replied_at>0 THEN 1 ELSE 0 END), 0),
		COALESCE(AVG(CASE WHEN duration_ms > 0 THEN duration_ms END), 0)
		FROM conversation_turns WHERE created_at >= ? AND chat_id != ''
		GROUP BY bot_id, chat_id ORDER BY COUNT(*) DESC LIMIT 5`, since); err == nil {
		defer rows.Close()
		for rows.Next() {
			var c ChatMetricRow
			var avg sql.NullFloat64
			if rows.Scan(&c.ChatID, &c.ChatName, &c.ChatType, &c.BotID, &c.Total, &c.Active, &avg) == nil {
				if avg.Valid {
					c.AvgDurationMs = int64(avg.Float64)
				}
				out.TopChats = append(out.TopChats, c)
			}
		}
	}

	// 6. Personal custody conversion funnel within window (overall + per-platform)
	addFunnel := func(f *PersonalFunnelStats, st, mode string, cnt int) {
		f.Total += cnt
		switch st {
		case "sent":
			if mode == "auto_reply" {
				f.AutoSent += cnt
			} else {
				f.ManualSent += cnt
			}
		case "queued", "routing", "working", "writing", "processing", "sending":
			f.Processing += cnt
		case "pending", "approval_needed", "awaiting_write":
			f.Pending += cnt
		case "todo":
			f.Todo += cnt
		case "ignored", "superseded":
			f.Ignored += cnt
		case "failed":
			f.Failed += cnt
		}
	}
	if rows, err := s.db.Query(`SELECT CASE WHEN chat_id LIKE 'dt:%' THEN 'dingtalk' ELSE 'feishu' END, status, mode, COUNT(*) FROM personal_drafts WHERE created_at >= ? AND source_ms>0 GROUP BY 1, status, mode`, since); err == nil {
		defer rows.Close()
		for rows.Next() {
			var plat, st, mode string
			var cnt int
			if rows.Scan(&plat, &st, &mode, &cnt) == nil {
				addFunnel(&out.PersonalFunnel, st, mode, cnt)
				pf := out.PersonalFunnelByPlatform[plat]
				addFunnel(&pf, st, mode, cnt)
				out.PersonalFunnelByPlatform[plat] = pf
			}
		}
	}

	// 7. Time-series buckets keyed by exact bucket start Unix timestamp (prevents yesterday/today HH:00 collision)
	bucketMap := map[int64]*TimelineBucket{}
	var orderedKeys []int64
	if is7d {
		for i := 6; i >= 0; i-- {
			d := now.AddDate(0, 0, -i)
			start := time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, now.Location())
			k := start.Unix()
			bucketMap[k] = &TimelineBucket{Label: start.Format("01-02")}
			orderedKeys = append(orderedKeys, k)
		}
	} else {
		base := sinceTime.Truncate(time.Minute)
		for i := 0; i < 24; i++ {
			h := base.Add(time.Duration(i) * time.Hour)
			k := h.Unix()
			bucketMap[k] = &TimelineBucket{Label: h.Format("15:04")}
			orderedKeys = append(orderedKeys, k)
		}
	}
	if rows, err := s.db.Query(`SELECT created_at, status, replied_at FROM conversation_turns WHERE created_at >= ?`, since); err == nil {
		defer rows.Close()
		for rows.Next() {
			var ts float64
			var st string
			var repliedAt float64
			if rows.Scan(&ts, &st, &repliedAt) == nil {
				t := time.Unix(int64(ts), 0).In(now.Location())
				var k int64
				if is7d {
					k = time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, now.Location()).Unix()
				} else {
					k = orderedKeys[min(23, max(0, (t.Unix()-orderedKeys[0])/3600))]
				}
				if b, ok := bucketMap[k]; ok {
					b.Total++
					if st == "done" && repliedAt > 0 {
						b.Success++
					}
					if st == "failed" {
						b.Errors++
					}
				}
			}
		}
	}
	for _, k := range orderedKeys {
		out.Timeline = append(out.Timeline, *bucketMap[k])
	}

	// 8. Cron 24h ok / failed counts (overall + per-bot)
	since24h := float64(now.Add(-24 * time.Hour).Unix())
	if rows, err := s.db.Query(`SELECT bot_id,
		COALESCE(SUM(CASE WHEN status = 'ok' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN status IN ('error', 'partial_error') THEN 1 ELSE 0 END), 0)
		FROM scheduled_job_runs WHERE started_at >= ? GROUP BY bot_id`, since24h); err == nil {
		defer rows.Close()
		for rows.Next() {
			var bid string
			var okN, failN int
			if rows.Scan(&bid, &okN, &failN) == nil {
				out.Cron24hOK += okN
				out.Cron24hFailed += failN
				out.CronByBot[bid] = [2]int{okN, failN}
			}
		}
	}

	// 9. Recent alerts within selected window (failed messages + failed cron runs)
	if rows, err := s.db.Query(`SELECT record_id, bot_id, chat_name, trigger_text, reply_text, note, created_at
		FROM conversation_turns WHERE created_at >= ? AND status = 'failed' ORDER BY created_at DESC LIMIT 10`, since); err == nil {
		defer rows.Close()
		for rows.Next() {
			var rid, bid, cname, trig, rep, note string
			var ts float64
			if rows.Scan(&rid, &bid, &cname, &trig, &rep, &note, &ts) == nil {
				detail := note
				if detail == "" {
					detail = rep
				}
				if detail == "" {
					detail = trig
				}
				if len([]rune(detail)) > 140 {
					detail = string([]rune(detail)[:140]) + "…"
				}
				title := "对话执行异常"
				if cname != "" {
					title += " · " + cname
				}
				out.RecentErrors = append(out.RecentErrors, MonitorAlert{
					Kind:      "message",
					BotID:     bid,
					Title:     title,
					Detail:    detail,
					Timestamp: ts,
					RefID:     rid,
				})
			}
		}
	}

	if rows, err := s.db.Query(`SELECT run_id, job_name, bot_id, status, error_text, delivery_summary, started_at
		FROM scheduled_job_runs WHERE started_at >= ? AND status IN ('error', 'partial_error') ORDER BY started_at DESC LIMIT 10`, since); err == nil {
		defer rows.Close()
		for rows.Next() {
			var runID, jname, bid, st, errTxt, deliv string
			var ts float64
			if rows.Scan(&runID, &jname, &bid, &st, &errTxt, &deliv, &ts) == nil {
				detail := errTxt
				if detail == "" {
					detail = deliv
				}
				if len([]rune(detail)) > 140 {
					detail = string([]rune(detail)[:140]) + "…"
				}
				out.RecentErrors = append(out.RecentErrors, MonitorAlert{
					Kind:      "cron",
					BotID:     bid,
					Title:     "定时任务异常 · " + jname,
					Detail:    detail,
					Timestamp: ts,
					RefID:     runID,
				})
			}
		}
	}

	sort.Slice(out.RecentErrors, func(i, j int) bool {
		return out.RecentErrors[i].Timestamp > out.RecentErrors[j].Timestamp
	})
	if len(out.RecentErrors) > 15 {
		out.RecentErrors = out.RecentErrors[:15]
	}

	return out
}
