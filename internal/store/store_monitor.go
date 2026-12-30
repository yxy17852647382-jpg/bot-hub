package store

import (
	"sort"
	"strings"
	"time"
)

// MonitorStats holds real-time SQLite aggregations for the BotHub monitoring dashboard.
type MonitorStats struct {
	ActiveByBot map[string]int `json:"-"`
	Window      string         `json:"window"`
	messageMetrics
	ByBot                    map[string]BotMetricRow        `json:"-"`
	ByRoute                  map[string]int                 `json:"by_route"`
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

type messageCounts struct {
	Total    int            `json:"total"`
	Statuses map[string]int `json:"statuses"`
}

func (m *messageCounts) add(outcome string) {
	if m.Statuses == nil {
		m.Statuses = newStatusCounts(reviewStatuses)
	}
	m.Total++
	m.Statuses[outcome]++
}

type messageMetrics struct {
	messageCounts
	Success              int
	AvgDurationMs        int64 `json:"avg_duration_ms"`
	MaxDurationMs        int64 `json:"max_duration_ms"`
	durationSum, samples int64
}

func (m *messageMetrics) record(outcome string, sent bool, duration int64) {
	m.add(outcome)
	if sent {
		m.Success++
	}
	if duration > 0 {
		m.samples++
		m.durationSum += duration
		m.AvgDurationMs = m.durationSum / m.samples
		m.MaxDurationMs = max(m.MaxDurationMs, duration)
	}
}

type BotMetricRow struct {
	messageMetrics
	LastMessageAt float64
}

type ModelMetricRow struct {
	Model         string `json:"model"`
	Calls         int    `json:"calls"`
	Errors        int    `json:"errors"`
	AvgDurationMs int64  `json:"avg_duration_ms"`
	MaxDurationMs int64  `json:"max_duration_ms"`
}

type ChatMetricRow struct {
	messageCounts
	ChatID   string
	ChatName string
	ChatType string
	BotID    string
	lastAt   float64
}

type PersonalFunnelStats struct {
	Processing   int `json:"processing"`
	Total        int `json:"total"`
	AutoSent     int `json:"auto_sent"`
	ManualSent   int `json:"manual_sent"`
	Pending      int `json:"pending"`
	OwnerReplied int `json:"owner_replied"`
	Silent       int `json:"silent"`
	Failed       int `json:"failed"`
}

type TimelineBucket struct {
	messageCounts
	Label string `json:"label"`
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

func (f *PersonalFunnelStats) record(outcome, status, mode string, sent bool) {
	f.Total++
	switch {
	case sent && mode == "auto_reply":
		f.AutoSent++
	case sent:
		f.ManualSent++
	case status == "owner_replied":
		f.OwnerReplied++
	case outcome == "running":
		f.Processing++
	case outcome == "pending":
		f.Pending++
	case outcome == "silent":
		f.Silent++
	case outcome == "failed":
		f.Failed++
	}
}

// 一次读取窗口内去重后的审查记录，所有消息指标取同一份快照。
func (s *Store) collectMessages(out *MonitorStats, since time.Time, platforms map[string]string) error {
	n := 24
	if out.Window == "7d" {
		n = 7
	}
	starts := make([]int64, n)
	out.Timeline = make([]TimelineBucket, n)
	for i := range starts {
		start, format := since.Add(time.Duration(i)*time.Hour), "15:04"
		if out.Window == "7d" {
			start, format = since.AddDate(0, 0, i), "01-02"
		}
		starts[i] = start.Unix()
		out.Timeline[i].Label = start.Format(format)
		out.Timeline[i].Statuses = newStatusCounts(reviewStatuses)
	}

	rows, err := s.db.Query(reviewCTE(false)+`SELECT created_at,bot_id,chat_id,chat_type,
		CASE WHEN chat_type='p2p' AND sender_name<>'' THEN sender_name ELSE chat_name END,
		source,mode,route,status,outcome,replied_at,duration_ms,record_id,
		CASE WHEN outcome='failed' THEN detail ELSE '' END,
		row_number() OVER(PARTITION BY `+reviewGroup+` ORDER BY `+reviewPriority+`), max(outcome='handled' AND replied_at>0) OVER (PARTITION BY `+reviewGroup+`)
		FROM review WHERE created_at>=?`, since.Unix())
	if err != nil {
		return err
	}
	defer rows.Close()
	chats := make(map[[2]string]ChatMetricRow)
	for rows.Next() {
		var ts, repliedAt float64
		var duration int64
		var rank int
		var anySent bool
		var botID, chatID, kind, name, source, mode, route, status, outcome, id, detail string
		if err := rows.Scan(&ts, &botID, &chatID, &kind, &name, &source, &mode, &route, &status, &outcome, &repliedAt, &duration, &id, &detail, &rank, &anySent); err != nil {
			return err
		}
		// 本人已回复、转交和仅收入跟进均可算已处理，只有平台确认送达才计成功。
		sent := outcome == "handled" && repliedAt > 0
		if rank == 1 {
			out.record(outcome, anySent, duration)
			index := sort.Search(n, func(i int) bool { return starts[i] > int64(ts) }) - 1
			out.Timeline[index].add(outcome)

			b := out.ByBot[botID]
			b.record(outcome, anySent, duration)
			b.LastMessageAt = max(b.LastMessageAt, ts)
			out.ByBot[botID] = b

			out.ByRoute[route]++
			if chatID != "" {
				// 钉钉托管草稿使用带前缀的会话编号，接收事件使用平台原始编号。
				key := [2]string{botID, strings.TrimPrefix(chatID, "dt:")}
				c := chats[key]
				c.add(outcome)
				if name != "" && (c.ChatName == "" || ts >= c.lastAt) {
					c.ChatName = name
				}
				if ts >= c.lastAt {
					c.BotID, c.ChatID, c.ChatType, c.lastAt = botID, chatID, kind, ts
				}
				chats[key] = c
			}
		}
		if source == "personal" {
			plat := "feishu"
			if platforms[botID] == "dingtalk" || strings.HasPrefix(chatID, "dt:") {
				plat = "dingtalk"
			}
			out.PersonalFunnel.record(outcome, status, mode, sent)
			f := out.PersonalFunnelByPlatform[plat]
			f.record(outcome, status, mode, sent)
			out.PersonalFunnelByPlatform[plat] = f
		}
		if outcome == "failed" {
			title := "对话执行异常"
			if name != "" {
				title += " · " + name
			}
			if text := []rune(detail); len(text) > 140 {
				detail = string(text[:140]) + "…"
			}
			out.RecentErrors = append(out.RecentErrors, MonitorAlert{Kind: "message", BotID: botID, Title: title, Detail: detail, Timestamp: ts, RefID: id})
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, c := range chats {
		out.TopChats = append(out.TopChats, c)
	}
	sort.Slice(out.TopChats, func(i, j int) bool {
		a, b := out.TopChats[i], out.TopChats[j]
		if a.Total != b.Total {
			return a.Total > b.Total
		}
		if a.lastAt != b.lastAt {
			return a.lastAt > b.lastAt
		}
		return a.ChatID < b.ChatID || (a.ChatID == b.ChatID && a.BotID < b.BotID)
	})
	out.TopChats = out.TopChats[:min(5, len(out.TopChats))]
	return nil
}

func monitorSince(now time.Time, window string) time.Time {
	if window == "7d" {
		first := now.AddDate(0, 0, -6)
		return time.Date(first.Year(), first.Month(), first.Day(), 0, 0, 0, 0, now.Location())
	}
	return now.Add(-24 * time.Hour)
}

func (s *Store) QueryMonitorStats(window string, platforms map[string]string) (MonitorStats, error) {
	now := time.Now()
	sinceTime := monitorSince(now, window)
	since := float64(sinceTime.Unix())

	out := MonitorStats{
		ActiveByBot: map[string]int{}, Window: window,
		ByBot:    map[string]BotMetricRow{},
		ByRoute:  map[string]int{"casual": 0, "read": 0, "write": 0, "": 0},
		ByModel:  []ModelMetricRow{},
		TopChats: []ChatMetricRow{},
		PersonalFunnelByPlatform: map[string]PersonalFunnelStats{
			"feishu":   {},
			"dingtalk": {},
		},
		CronByBot:    map[string][2]int{},
		RecentErrors: []MonitorAlert{},
	}

	out.Statuses = newStatusCounts(reviewStatuses)

	// 直接计数，避免从有条数上限的工作事项列表反推总数。
	if rows, err := s.db.Query(workList + "SELECT bot_id,count(*) FROM works WHERE state='running' GROUP BY bot_id"); err == nil {
		for rows.Next() {
			var id string
			var n int
			if rows.Scan(&id, &n) == nil {
				out.ActiveByBot[id] = n
			}
		}
		rows.Close()
	}
	if err := s.collectMessages(&out, sinceTime, platforms); err != nil {
		return MonitorStats{}, err
	}

	// 模型统计只看有执行记录的对话和定时任务，不按接收量推算。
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
	if rows, err := s.db.Query(`SELECT model_label, status, duration_ms FROM conversation_turns WHERE created_at >= ? AND model_label != ''
		UNION ALL SELECT model_label, `+personalWorkStatus+`, 0 FROM `+personalWorkRows+`
		WHERE source_ms >= ? AND model_label != ''`, since, since*1000); err == nil {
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

	// 定时任务健康度固定取最近 24 小时。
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

	return out, nil
}
