package store

import (
	"database/sql"
	"encoding/json"
	"strings"
)

// --- Scheduled Jobs (Cron) ---

type DeliveryTarget struct {
	Kind   string `json:"kind"`              // "owner_dm" | "chat" | "user"
	ChatID string `json:"chat_id,omitempty"` // when kind == "chat"
	OpenID string `json:"open_id,omitempty"` // when kind == "user"
	Label  string `json:"label,omitempty"`
	SendAs string `json:"send_as,omitempty"` // "bot" | "user"
}

func NormalizeDeliveryTargets(in []DeliveryTarget) []DeliveryTarget {
	out := make([]DeliveryTarget, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, t := range in {
		switch t.Kind {
		case "owner_dm":
			if t.Label == "" {
				t.Label = "私聊主人"
			}
			t.ChatID = ""
			t.OpenID = ""
			t.SendAs = "bot"
			if _, ok := seen["owner_dm"]; !ok {
				seen["owner_dm"] = struct{}{}
				out = append(out, t)
			}
		case "chat":
			if t.ChatID == "" {
				continue
			}
			if t.Label == "" {
				t.Label = t.ChatID
			}
			if t.SendAs != "user" {
				t.SendAs = "bot"
			}
			t.OpenID = ""
			k := "chat:" + t.ChatID
			if _, ok := seen[k]; !ok {
				seen[k] = struct{}{}
				out = append(out, t)
			}
		case "user":
			if t.OpenID == "" {
				continue
			}
			if t.Label == "" {
				t.Label = t.OpenID
			}
			if t.SendAs != "bot" {
				t.SendAs = "user"
			}
			t.ChatID = ""
			k := "user:" + t.OpenID
			if _, ok := seen[k]; !ok {
				seen[k] = struct{}{}
				out = append(out, t)
			}
		}
	}
	return out
}

type DeliveryReceipt struct {
	Kind      string `json:"kind"`
	Target    string `json:"target"`
	Label     string `json:"label"`
	SendAs    string `json:"send_as,omitempty"`
	OK        bool   `json:"ok"`
	MessageID string `json:"message_id,omitempty"`
	Error     string `json:"error,omitempty"`
}

type ScheduledJob struct {
	JobID              string           `json:"job_id"`
	Name               string           `json:"name"`
	Enabled            bool             `json:"enabled"`
	BotID              string           `json:"bot_id"`
	BotName            string           `json:"bot_name,omitempty"`
	Running            bool             `json:"running,omitempty"`
	CronExpr           string           `json:"cron_expr"`
	Timezone           string           `json:"timezone"`
	Prompt             string           `json:"prompt"`
	Access             string           `json:"access"`
	AgentOverride      string           `json:"agent_override"`
	ModelOverride      string           `json:"model_override"`
	EffortOverride     string           `json:"effort_override"`
	FastOverride       int              `json:"fast_override"`
	DeliveryMode       string           `json:"delivery_mode"`
	DeliveryTargets    []DeliveryTarget `json:"delivery_targets"`
	NotifyOnFailure    bool             `json:"notify_on_failure"`
	TimeoutSeconds     int              `json:"timeout_seconds"`
	MissedGraceMinutes int              `json:"missed_grace_minutes"`
	LastScheduledAt    *float64         `json:"last_scheduled_at"`
	LastRunAt          *float64         `json:"last_run_at"`
	LastStatus         string           `json:"last_status"`
	LastError          string           `json:"last_error"`
	LastRunID          string           `json:"last_run_id"`
	NextRunAt          *float64         `json:"next_run_at"`
	CreatedAt          float64          `json:"created_at"`
	UpdatedAt          float64          `json:"updated_at"`
}

type ScheduledJobRun struct {
	RunID           string            `json:"run_id"`
	JobID           string            `json:"job_id"`
	JobName         string            `json:"job_name"`
	BotID           string            `json:"bot_id"`
	TriggerKind     string            `json:"trigger_kind"`
	Status          string            `json:"status"`
	Engine          string            `json:"engine"`
	Model           string            `json:"model"`
	Access          string            `json:"access"`
	SessionID       string            `json:"session_id"`
	OutputText      string            `json:"output_text"`
	ErrorText       string            `json:"error_text"`
	DeliverySummary string            `json:"delivery_summary"`
	Delivered       []DeliveryReceipt `json:"delivered"`
	StartedAt       float64           `json:"started_at"`
	FinishedAt      *float64          `json:"finished_at"`
	DurationMs      int64             `json:"duration_ms"`
}

func (s *Store) UpsertScheduledJob(j ScheduledJob) (ScheduledJob, error) {
	if j.JobID == "" {
		j.JobID = newShortID("CRON")
	}
	if j.BotID == "" {
		j.BotID = "main"
	}
	if j.Timezone == "" {
		j.Timezone = "Asia/Shanghai"
	}
	if j.Access == "" {
		j.Access = "read"
	}
	if j.DeliveryMode == "" {
		j.DeliveryMode = "targets"
	}
	if j.TimeoutSeconds <= 0 {
		j.TimeoutSeconds = 1800
	}
	if j.MissedGraceMinutes < 0 {
		j.MissedGraceMinutes = 720
	}
	j.DeliveryTargets = NormalizeDeliveryTargets(j.DeliveryTargets)
	now := nowFloat()
	if j.CreatedAt == 0 {
		j.CreatedAt = now
	}
	j.UpdatedAt = now
	en, nof := 0, 0
	if j.Enabled {
		en = 1
	}
	if j.NotifyOnFailure {
		nof = 1
	}
	tb, _ := json.Marshal(j.DeliveryTargets)
	_, err := s.db.Exec(`INSERT INTO scheduled_jobs (
		job_id, name, enabled, bot_id, cron_expr, timezone, prompt, access,
		agent_override, model_override, effort_override, fast_override,
		delivery_mode, delivery_targets_json, notify_on_failure, timeout_seconds, missed_grace_minutes,
		last_scheduled_at, last_run_at, last_status, last_error, last_run_id, next_run_at,
		created_at, updated_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(job_id) DO UPDATE SET
		name=excluded.name, enabled=excluded.enabled, bot_id=excluded.bot_id,
		cron_expr=excluded.cron_expr, timezone=excluded.timezone, prompt=excluded.prompt,
		access=excluded.access, agent_override=excluded.agent_override,
		model_override=excluded.model_override, effort_override=excluded.effort_override,
		fast_override=excluded.fast_override, delivery_mode=excluded.delivery_mode,
		delivery_targets_json=excluded.delivery_targets_json,
		notify_on_failure=excluded.notify_on_failure, timeout_seconds=excluded.timeout_seconds,
		missed_grace_minutes=excluded.missed_grace_minutes,
		next_run_at=excluded.next_run_at, updated_at=excluded.updated_at`,
		j.JobID, j.Name, en, j.BotID, j.CronExpr, j.Timezone, j.Prompt, j.Access,
		j.AgentOverride, j.ModelOverride, j.EffortOverride, j.FastOverride,
		j.DeliveryMode, string(tb), nof, j.TimeoutSeconds, j.MissedGraceMinutes,
		j.LastScheduledAt, j.LastRunAt, j.LastStatus, j.LastError, j.LastRunID, j.NextRunAt,
		j.CreatedAt, j.UpdatedAt,
	)
	if err == nil {
		s.Publish("cron_updated", j)
	}
	return j, err
}

func (s *Store) UpdateScheduledJobNextRun(jobID string, nextRunAt *float64) error {
	_, err := s.db.Exec(`UPDATE scheduled_jobs SET next_run_at = ? WHERE job_id = ?`, nextRunAt, jobID)
	return err
}

func (s *Store) ListScheduledJobs(botID string) ([]ScheduledJob, error) {
	var (
		rows *sql.Rows
		err  error
	)
	q := `SELECT job_id, name, enabled, bot_id, cron_expr, timezone, prompt, access,
		agent_override, model_override, effort_override, fast_override,
		delivery_mode, delivery_targets_json, notify_on_failure, timeout_seconds, missed_grace_minutes,
		last_scheduled_at, last_run_at, last_status, last_error, last_run_id, next_run_at,
		created_at, updated_at FROM scheduled_jobs`
	if botID != "" {
		rows, err = s.db.Query(q+` WHERE bot_id = ? ORDER BY created_at DESC`, botID)
	} else {
		rows, err = s.db.Query(q + ` ORDER BY created_at DESC`)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ScheduledJob, 0)
	for rows.Next() {
		var j ScheduledJob
		var en, nof int
		var tj string
		var ls, lr, nr sql.NullFloat64
		if err := rows.Scan(
			&j.JobID, &j.Name, &en, &j.BotID, &j.CronExpr, &j.Timezone, &j.Prompt, &j.Access,
			&j.AgentOverride, &j.ModelOverride, &j.EffortOverride, &j.FastOverride,
			&j.DeliveryMode, &tj, &nof, &j.TimeoutSeconds, &j.MissedGraceMinutes,
			&ls, &lr, &j.LastStatus, &j.LastError, &j.LastRunID, &nr,
			&j.CreatedAt, &j.UpdatedAt,
		); err != nil {
			return nil, err
		}
		j.Enabled = en != 0
		j.NotifyOnFailure = nof != 0
		if ls.Valid {
			v := ls.Float64
			j.LastScheduledAt = &v
		}
		if lr.Valid {
			v := lr.Float64
			j.LastRunAt = &v
		}
		if nr.Valid {
			v := nr.Float64
			j.NextRunAt = &v
		}
		var rawTargets []DeliveryTarget
		_ = json.Unmarshal([]byte(tj), &rawTargets)
		j.DeliveryTargets = NormalizeDeliveryTargets(rawTargets)
		out = append(out, j)
	}
	return out, nil
}

func (s *Store) GetScheduledJob(jobID string) (*ScheduledJob, error) {
	if strings.TrimSpace(jobID) == "" {
		return nil, nil
	}
	row := s.db.QueryRow(`SELECT job_id, name, enabled, bot_id, cron_expr, timezone, prompt, access,
		agent_override, model_override, effort_override, fast_override,
		delivery_mode, delivery_targets_json, notify_on_failure, timeout_seconds, missed_grace_minutes,
		last_scheduled_at, last_run_at, last_status, last_error, last_run_id, next_run_at,
		created_at, updated_at FROM scheduled_jobs WHERE job_id = ?`, jobID)
	var j ScheduledJob
	var en, nof int
	var tj string
	var ls, lr, nr sql.NullFloat64
	if err := row.Scan(
		&j.JobID, &j.Name, &en, &j.BotID, &j.CronExpr, &j.Timezone, &j.Prompt, &j.Access,
		&j.AgentOverride, &j.ModelOverride, &j.EffortOverride, &j.FastOverride,
		&j.DeliveryMode, &tj, &nof, &j.TimeoutSeconds, &j.MissedGraceMinutes,
		&ls, &lr, &j.LastStatus, &j.LastError, &j.LastRunID, &nr,
		&j.CreatedAt, &j.UpdatedAt,
	); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	j.Enabled = en != 0
	j.NotifyOnFailure = nof != 0
	if ls.Valid {
		v := ls.Float64
		j.LastScheduledAt = &v
	}
	if lr.Valid {
		v := lr.Float64
		j.LastRunAt = &v
	}
	if nr.Valid {
		v := nr.Float64
		j.NextRunAt = &v
	}
	var rawTargets []DeliveryTarget
	_ = json.Unmarshal([]byte(tj), &rawTargets)
	j.DeliveryTargets = NormalizeDeliveryTargets(rawTargets)
	return &j, nil
}

func (s *Store) DisableScheduledJobsByBot(botID string) error {
	_, err := s.db.Exec(`UPDATE scheduled_jobs SET enabled = 0, next_run_at = NULL, updated_at = ? WHERE bot_id = ?`, nowFloat(), botID)
	return err
}

func (s *Store) ToggleScheduledJob(jobID string, enabled bool) error {
	en := 0
	if enabled {
		en = 1
	}
	_, err := s.db.Exec(`UPDATE scheduled_jobs SET enabled = ?, updated_at = ? WHERE job_id = ?`, en, nowFloat(), jobID)
	return err
}

func (s *Store) DeleteScheduledJob(jobID string) error {
	_, err := s.db.Exec(`DELETE FROM scheduled_jobs WHERE job_id = ?`, jobID)
	return err
}

func (s *Store) RecordScheduledJobRun(r ScheduledJobRun) (ScheduledJobRun, error) {
	isNew := r.RunID == ""
	if isNew {
		r.RunID = newShortID("RUN")
	}
	if r.StartedAt == 0 {
		r.StartedAt = nowFloat()
	}
	if r.Delivered == nil {
		r.Delivered = []DeliveryReceipt{}
	}
	dbBytes, _ := json.Marshal(r.Delivered)
	tx, err := s.db.Begin()
	if err != nil {
		return r, err
	}
	if isNew {
		_, err = tx.Exec(`INSERT INTO scheduled_job_runs (
			run_id, job_id, job_name, bot_id, trigger_kind, status, engine, model, access,
			session_id, output_text, error_text, delivery_summary, delivered_json, started_at, finished_at, duration_ms
		) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			r.RunID, r.JobID, r.JobName, r.BotID, r.TriggerKind, r.Status, r.Engine, r.Model, r.Access,
			r.SessionID, r.OutputText, r.ErrorText, r.DeliverySummary, string(dbBytes), r.StartedAt, r.FinishedAt, r.DurationMs,
		)
	} else {
		_, err = tx.Exec(`UPDATE scheduled_job_runs SET
			status = ?, engine = ?, model = ?, access = ?, session_id = ?, output_text = ?,
			error_text = ?, delivery_summary = ?, delivered_json = ?, finished_at = ?, duration_ms = ?
			WHERE run_id = ?`,
			r.Status, r.Engine, r.Model, r.Access, r.SessionID, r.OutputText,
			r.ErrorText, r.DeliverySummary, string(dbBytes), r.FinishedAt, r.DurationMs, r.RunID,
		)
	}
	if err != nil {
		_ = tx.Rollback()
		return r, err
	}
	now := nowFloat()
	if r.Status == "running" {
		_, err = tx.Exec(`UPDATE scheduled_jobs SET last_status = 'running', last_run_id = ?, updated_at = ? WHERE job_id = ?`,
			r.RunID, now, r.JobID)
	} else {
		_, err = tx.Exec(`UPDATE scheduled_jobs SET last_run_at = ?, last_status = ?, last_error = ?, last_run_id = ?, updated_at = ? WHERE job_id = ?`,
			now, r.Status, r.ErrorText, r.RunID, now, r.JobID)
	}
	if err != nil {
		_ = tx.Rollback()
		return r, err
	}
	if err = tx.Commit(); err != nil {
		return r, err
	}
	s.Publish("cron_updated", r)
	return r, nil
}

func (s *Store) GetScheduledJobRun(runID string) (*ScheduledJobRun, error) {
	if strings.TrimSpace(runID) == "" {
		return nil, nil
	}
	row := s.db.QueryRow(`SELECT run_id, job_id, job_name, bot_id, trigger_kind, status, engine, model, access,
		session_id, output_text, error_text, delivery_summary, delivered_json, started_at, finished_at, duration_ms
		FROM scheduled_job_runs WHERE run_id = ?`, runID)
	var r ScheduledJobRun
	var fin sql.NullFloat64
	var dj string
	if err := row.Scan(
		&r.RunID, &r.JobID, &r.JobName, &r.BotID, &r.TriggerKind, &r.Status, &r.Engine, &r.Model, &r.Access,
		&r.SessionID, &r.OutputText, &r.ErrorText, &r.DeliverySummary, &dj, &r.StartedAt, &fin, &r.DurationMs,
	); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	if fin.Valid {
		v := fin.Float64
		r.FinishedAt = &v
	}
	_ = json.Unmarshal([]byte(dj), &r.Delivered)
	if r.Delivered == nil {
		r.Delivered = []DeliveryReceipt{}
	}
	return &r, nil
}

func (s *Store) ListScheduledJobRuns(jobID string, limit int) ([]ScheduledJobRun, error) {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	var (
		rows *sql.Rows
		err  error
	)
	q := `SELECT run_id, job_id, job_name, bot_id, trigger_kind, status, engine, model, access,
		session_id, output_text, error_text, delivery_summary, delivered_json, started_at, finished_at, duration_ms
		FROM scheduled_job_runs`
	if jobID != "" {
		rows, err = s.db.Query(q+` WHERE job_id = ? ORDER BY started_at DESC LIMIT ?`, jobID, limit)
	} else {
		rows, err = s.db.Query(q+` ORDER BY started_at DESC LIMIT ?`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ScheduledJobRun, 0)
	for rows.Next() {
		var r ScheduledJobRun
		var fin sql.NullFloat64
		var dj string
		if err := rows.Scan(
			&r.RunID, &r.JobID, &r.JobName, &r.BotID, &r.TriggerKind, &r.Status, &r.Engine, &r.Model, &r.Access,
			&r.SessionID, &r.OutputText, &r.ErrorText, &r.DeliverySummary, &dj, &r.StartedAt, &fin, &r.DurationMs,
		); err != nil {
			return nil, err
		}
		if fin.Valid {
			v := fin.Float64
			r.FinishedAt = &v
		}
		_ = json.Unmarshal([]byte(dj), &r.Delivered)
		if r.Delivered == nil {
			r.Delivered = []DeliveryReceipt{}
		}
		out = append(out, r)
	}
	return out, nil
}

func (s *Store) CountEnabledCrons(botID string) int {
	var cnt int
	if botID != "" {
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM scheduled_jobs WHERE bot_id = ? AND enabled = 1`, botID).Scan(&cnt)
	} else {
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM scheduled_jobs WHERE enabled = 1`).Scan(&cnt)
	}
	return cnt
}

// --- Personal Custody (Incremental Polling + Rules + Drafts) ---

type PersonalCustodyConfig struct {
	Enabled             bool    `json:"enabled"`
	PollIntervalSeconds int     `json:"poll_interval_seconds"`
	DefaultBotID        string  `json:"default_bot_id"`
	DMEnabled           bool    `json:"dm_enabled"`
	GroupAtEnabled      bool    `json:"group_at_enabled"`
	IgnoreAtAll         bool    `json:"ignore_at_all"`
	ExcludeMuted        bool    `json:"exclude_muted"`
	DefaultDMMode       string  `json:"default_dm_mode"`    // "ignore" | "draft" | "auto"
	DefaultGroupMode    string  `json:"default_group_mode"` // "ignore" | "draft" | "auto"
	DMAllowCasual       bool    `json:"dm_allow_casual"`
	GroupAllowCasual    bool    `json:"group_allow_casual"`
	EnabledAt           float64 `json:"enabled_at"`
	LastDMCursorTs      float64 `json:"last_dm_cursor_ts"`
	LastGroupCursorTs   float64 `json:"last_group_cursor_ts"`
	LastPollAt          float64 `json:"last_poll_at"`
	LastError           string  `json:"last_error"`
	UpdatedAt           float64 `json:"updated_at"`
}

type PersonalCustodyRule struct {
	ChatID       string  `json:"chat_id"`
	ChatType     string  `json:"chat_type"`
	Name         string  `json:"name"`
	TargetOpenID string  `json:"target_open_id"`
	ChatAppLink  string  `json:"chat_app_link"`
	Mode         string  `json:"mode"` // "ignore" | "draft" | "auto"
	BotID        string  `json:"bot_id"`
	AllowCasual  bool    `json:"allow_casual"`
	UpdatedAt    float64 `json:"updated_at"`
}

type PersonalDraft struct {
	DraftID              string   `json:"draft_id"`
	ChatID               string   `json:"chat_id"`
	ChatType             string   `json:"chat_type"`
	ChatName             string   `json:"chat_name"`
	SenderOpenID         string   `json:"sender_open_id"`
	SenderName           string   `json:"sender_name"`
	TopicTitle           string   `json:"topic_title"`
	TriggerMessageID     string   `json:"trigger_message_id"`
	ReplyTargetMessageID string   `json:"reply_target_message_id"`
	TriggerText          string   `json:"trigger_text"`
	ContextPreview       string   `json:"context_preview"`
	BotID                string   `json:"bot_id"`
	BotName              string   `json:"bot_name"`
	RouteKind            string   `json:"route_kind"`
	AnalysisSummary      string   `json:"analysis_summary"`
	DraftText            string   `json:"draft_text"`
	SentText             string   `json:"sent_text"`
	Status               string   `json:"status"` // "pending" | "sent" | "ignored" | "todo" | "failed"
	Mode                 string   `json:"mode"`
	ChatAppLink          string   `json:"chat_app_link"`
	CardMessageID        string   `json:"card_message_id"`
	TodoID               string   `json:"todo_id"`
	WorkID               string   `json:"work_id"`
	SupersededBy         string   `json:"superseded_by"`
	ErrorText            string   `json:"error_text"`
	IsExternal           bool     `json:"is_external"`
	CreatedAt            float64  `json:"created_at"`
	UpdatedAt            float64  `json:"updated_at"`
	DecidedAt            *float64 `json:"decided_at"`
}

func defaultPersonalConfig() PersonalCustodyConfig {
	return PersonalCustodyConfig{
		PollIntervalSeconds: 30,
		DefaultBotID:        "main",
		DMEnabled:           true,
		GroupAtEnabled:      true,
		IgnoreAtAll:         true,
		ExcludeMuted:        true,
		DefaultDMMode:       "ignore",
		DefaultGroupMode:    "ignore",
	}
}

func (s *Store) GetPersonalConfig() PersonalCustodyConfig {
	return s.GetPersonalConfigFor("feishu")
}

func (s *Store) GetPersonalConfigFor(platform string) PersonalCustodyConfig {
	if strings.EqualFold(strings.TrimSpace(platform), "dingtalk") {
		cfg := defaultPersonalConfig()
		var raw string
		err := s.db.QueryRow(`SELECT config_json FROM personal_custody_platform_configs WHERE platform = 'dingtalk'`).Scan(&raw)
		if err == nil && raw != "" {
			_ = json.Unmarshal([]byte(raw), &cfg)
		}
		if cfg.PollIntervalSeconds < 5 {
			cfg.PollIntervalSeconds = 30
		}
		return cfg
	}
	cfg := defaultPersonalConfig()
	var en, dm, ga, iaa, em, dac, gac int
	err := s.db.QueryRow(`SELECT enabled, poll_interval_seconds, default_bot_id, dm_enabled, group_at_enabled,
		ignore_at_all, exclude_muted, default_dm_mode, default_group_mode, dm_allow_casual, group_allow_casual,
		enabled_at, last_dm_cursor_ts, last_group_cursor_ts, last_poll_at, last_error, updated_at
		FROM personal_custody_config WHERE id = 1`).Scan(
		&en, &cfg.PollIntervalSeconds, &cfg.DefaultBotID, &dm, &ga,
		&iaa, &em, &cfg.DefaultDMMode, &cfg.DefaultGroupMode, &dac, &gac,
		&cfg.EnabledAt, &cfg.LastDMCursorTs, &cfg.LastGroupCursorTs, &cfg.LastPollAt, &cfg.LastError, &cfg.UpdatedAt,
	)
	if err == nil {
		cfg.Enabled = en != 0
		cfg.DMEnabled = dm != 0
		cfg.GroupAtEnabled = ga != 0
		cfg.IgnoreAtAll = iaa != 0
		cfg.ExcludeMuted = em != 0
		cfg.DMAllowCasual = dac != 0
		cfg.GroupAllowCasual = gac != 0
	}
	if cfg.PollIntervalSeconds < 5 {
		cfg.PollIntervalSeconds = 30
	}
	return cfg
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (s *Store) SavePersonalConfig(c PersonalCustodyConfig) error {
	return s.SavePersonalConfigFor("feishu", c)
}

func (s *Store) SavePersonalConfigFor(platform string, c PersonalCustodyConfig) error {
	if c.PollIntervalSeconds < 5 {
		c.PollIntervalSeconds = 30
	}
	c.UpdatedAt = nowFloat()
	if c.Enabled && c.EnabledAt == 0 {
		c.EnabledAt = c.UpdatedAt
	}
	if strings.EqualFold(strings.TrimSpace(platform), "dingtalk") {
		raw, _ := json.Marshal(c)
		_, err := s.db.Exec(`INSERT OR REPLACE INTO personal_custody_platform_configs (platform, config_json, updated_at) VALUES ('dingtalk', ?, ?)`,
			string(raw), c.UpdatedAt)
		return err
	}
	_, err := s.db.Exec(`INSERT OR REPLACE INTO personal_custody_config (
		id, enabled, poll_interval_seconds, default_bot_id, dm_enabled, group_at_enabled,
		ignore_at_all, exclude_muted, default_dm_mode, default_group_mode, dm_allow_casual, group_allow_casual,
		enabled_at, last_dm_cursor_ts, last_group_cursor_ts, last_poll_at, last_error, updated_at
	) VALUES (1,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		b2i(c.Enabled), c.PollIntervalSeconds, c.DefaultBotID, b2i(c.DMEnabled), b2i(c.GroupAtEnabled),
		b2i(c.IgnoreAtAll), b2i(c.ExcludeMuted), c.DefaultDMMode, c.DefaultGroupMode, b2i(c.DMAllowCasual), b2i(c.GroupAllowCasual),
		c.EnabledAt, c.LastDMCursorTs, c.LastGroupCursorTs, c.LastPollAt, c.LastError, c.UpdatedAt,
	)
	return err
}

func (s *Store) ListPersonalRulesFor(platform string) ([]PersonalCustodyRule, error) {
	all, err := s.ListPersonalRules()
	if err != nil {
		return nil, err
	}
	isDT := strings.EqualFold(strings.TrimSpace(platform), "dingtalk")
	out := make([]PersonalCustodyRule, 0, len(all))
	for _, r := range all {
		hasDT := strings.HasPrefix(r.ChatID, "dt:")
		if isDT == hasDT {
			out = append(out, r)
		}
	}
	return out, nil
}

// HasBotHandledMessage reports whether any bot has already processed (non-ignored, non-personal)
// the given trigger_message_id so personal custody does not emit a duplicate reply or draft.
func (s *Store) HasBotHandledMessage(triggerMessageID string) bool {
	mid := strings.TrimSpace(triggerMessageID)
	if mid == "" {
		return false
	}
	var n int
	err := s.db.QueryRow(
		`SELECT 1 FROM messages WHERE trigger_message_id=? AND route NOT IN ('ignored','personal') LIMIT 1`,
		mid,
	).Scan(&n)
	return err == nil && n == 1
}

// IsPersonalGroupCovered reports whether personal custody is enabled for group @me
// and resolves to a non-ignore mode for chatID on platform.
func (s *Store) IsPersonalGroupCovered(platform, chatID string) bool {
	isDT := strings.EqualFold(strings.TrimSpace(platform), "dingtalk")
	plat := "feishu"
	if isDT {
		plat = "dingtalk"
	}
	pc := s.GetPersonalConfigFor(plat)
	if !pc.Enabled || !pc.GroupAtEnabled {
		return false
	}
	mode := strings.TrimSpace(pc.DefaultGroupMode)
	scopedID := strings.TrimSpace(chatID)
	if isDT && scopedID != "" && !strings.HasPrefix(scopedID, "dt:") {
		scopedID = "dt:" + scopedID
	}
	if scopedID != "" {
		rules, _ := s.ListPersonalRulesFor(plat)
		for _, r := range rules {
			if r.ChatID == scopedID && strings.TrimSpace(r.Mode) != "" {
				mode = strings.TrimSpace(r.Mode)
				break
			}
		}
	}
	return mode != "" && mode != "ignore"
}

func (s *Store) ListPersonalRules() ([]PersonalCustodyRule, error) {
	rows, err := s.db.Query(`SELECT chat_id, chat_type, name, target_open_id, chat_app_link, mode, bot_id, allow_casual, updated_at
		FROM personal_custody_rules ORDER BY updated_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]PersonalCustodyRule, 0)
	for rows.Next() {
		var r PersonalCustodyRule
		var ac int
		if err := rows.Scan(&r.ChatID, &r.ChatType, &r.Name, &r.TargetOpenID, &r.ChatAppLink, &r.Mode, &r.BotID, &ac, &r.UpdatedAt); err != nil {
			return nil, err
		}
		r.AllowCasual = ac != 0
		out = append(out, r)
	}
	return out, nil
}

func (s *Store) SavePersonalRule(r PersonalCustodyRule) error {
	r.UpdatedAt = nowFloat()
	_, err := s.db.Exec(`INSERT OR REPLACE INTO personal_custody_rules
		(chat_id, chat_type, name, target_open_id, chat_app_link, mode, bot_id, allow_casual, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?)`,
		r.ChatID, r.ChatType, r.Name, r.TargetOpenID, r.ChatAppLink, r.Mode, r.BotID, b2i(r.AllowCasual), r.UpdatedAt)
	return err
}

func (s *Store) DeletePersonalRule(chatID string) error {
	_, err := s.db.Exec(`DELETE FROM personal_custody_rules WHERE chat_id = ?`, chatID)
	return err
}

// UpdatePersonalRuntimeState updates ONLY polling runtime fields (cursors, last_poll_at, last_error)
// without touching user-editable custody settings so concurrent UI saves are never overwritten.
func (s *Store) UpdatePersonalRuntimeState(platform string, lastPollAt float64, lastDM, lastGroup *float64, lastErr string) error {
	now := nowFloat()
	if strings.EqualFold(strings.TrimSpace(platform), "dingtalk") {
		cur := s.GetPersonalConfigFor("dingtalk")
		if lastPollAt > 0 {
			cur.LastPollAt = lastPollAt
		}
		if lastDM != nil {
			cur.LastDMCursorTs = *lastDM
		}
		if lastGroup != nil {
			cur.LastGroupCursorTs = *lastGroup
		}
		cur.LastError = lastErr
		cur.UpdatedAt = now
		raw, _ := json.Marshal(cur)
		_, err := s.db.Exec(`INSERT OR REPLACE INTO personal_custody_platform_configs (platform, config_json, updated_at) VALUES ('dingtalk', ?, ?)`,
			string(raw), now)
		return err
	}
	// Ensure row id=1 exists before partial update
	cur := s.GetPersonalConfigFor("feishu")
	if cur.UpdatedAt == 0 {
		_ = s.SavePersonalConfigFor("feishu", cur)
	}
	sets := []string{"last_error = ?", "updated_at = ?"}
	args := []any{lastErr, now}
	if lastPollAt > 0 {
		sets = append(sets, "last_poll_at = ?")
		args = append(args, lastPollAt)
	}
	if lastDM != nil {
		sets = append(sets, "last_dm_cursor_ts = ?")
		args = append(args, *lastDM)
	}
	if lastGroup != nil {
		sets = append(sets, "last_group_cursor_ts = ?")
		args = append(args, *lastGroup)
	}
	_, err := s.db.Exec(`UPDATE personal_custody_config SET `+strings.Join(sets, ", ")+` WHERE id = 1`, args...)
	return err
}

func (s *Store) IsPersonalMessageSeen(messageID string) bool {
	if strings.TrimSpace(messageID) == "" {
		return false
	}
	var one int
	return s.db.QueryRow(`SELECT 1 FROM personal_seen_messages WHERE message_id = ?`, messageID).Scan(&one) == nil
}

func (s *Store) MarkPersonalMessageSeen(messageID, chatID, chatType string) bool {
	res, err := s.db.Exec(`INSERT OR IGNORE INTO personal_seen_messages (message_id, chat_id, chat_type, created_at) VALUES (?,?,?,?)`,
		messageID, chatID, chatType, nowFloat())
	if err != nil {
		return false
	}
	n, _ := res.RowsAffected()
	return n > 0
}

func (s *Store) CreatePersonalDraft(d PersonalDraft) (PersonalDraft, error) {
	if d.DraftID == "" {
		d.DraftID = newShortID("D")
	}
	if d.Status == "" {
		d.Status = "pending"
	}
	now := nowFloat()
	d.CreatedAt = now
	d.UpdatedAt = now
	_, err := s.db.Exec(`INSERT INTO personal_drafts (
		draft_id, chat_id, chat_type, chat_name, sender_open_id, sender_name, topic_title,
		trigger_message_id, reply_target_message_id, trigger_text, context_preview,
		bot_id, bot_name, route_kind, analysis_summary, draft_text, sent_text,
		status, mode, chat_app_link, card_message_id, todo_id, work_id, error_text, is_external,
		created_at, updated_at, decided_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		d.DraftID, d.ChatID, d.ChatType, d.ChatName, d.SenderOpenID, d.SenderName, d.TopicTitle,
		d.TriggerMessageID, d.ReplyTargetMessageID, d.TriggerText, d.ContextPreview,
		d.BotID, d.BotName, d.RouteKind, d.AnalysisSummary, d.DraftText, d.SentText,
		d.Status, d.Mode, d.ChatAppLink, d.CardMessageID, d.TodoID, d.WorkID, d.ErrorText, b2i(d.IsExternal),
		d.CreatedAt, d.UpdatedAt, d.DecidedAt,
	)
	if err == nil {
		s.Publish("personal_draft_created", d)
	}
	return d, err
}

func (s *Store) ListPersonalDrafts(status string, limit int) ([]PersonalDraft, error) {
	return s.ListPersonalDraftsFiltered("", status, limit)
}

func (s *Store) ListPersonalDraftsFiltered(botID, status string, limit int) ([]PersonalDraft, error) {
	if limit <= 0 || limit > 200 {
		limit = 80
	}
	where := []string{"1=1"}
	args := []any{}
	if strings.TrimSpace(botID) != "" {
		where = append(where, "bot_id = ?")
		args = append(args, strings.TrimSpace(botID))
	}
	if status == "pending" {
		where = append(where, "status IN ('pending', 'approval_needed')")
	} else if status != "" && status != "all" {
		where = append(where, "status = ?")
		args = append(args, status)
	}
	args = append(args, limit)
	rows, err := s.db.Query(`SELECT draft_id, chat_id, chat_type, chat_name, sender_open_id, sender_name, topic_title,
		trigger_message_id, reply_target_message_id, trigger_text, context_preview,
		bot_id, bot_name, route_kind, analysis_summary, draft_text, sent_text,
		status, mode, chat_app_link, card_message_id, todo_id, work_id, superseded_by, error_text, is_external,
		created_at, updated_at, decided_at
		FROM personal_drafts WHERE `+strings.Join(where, " AND ")+` ORDER BY created_at DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]PersonalDraft, 0)
	for rows.Next() {
		var d PersonalDraft
		var isExt int
		var dec sql.NullFloat64
		if err := rows.Scan(
			&d.DraftID, &d.ChatID, &d.ChatType, &d.ChatName, &d.SenderOpenID, &d.SenderName, &d.TopicTitle,
			&d.TriggerMessageID, &d.ReplyTargetMessageID, &d.TriggerText, &d.ContextPreview,
			&d.BotID, &d.BotName, &d.RouteKind, &d.AnalysisSummary, &d.DraftText, &d.SentText,
			&d.Status, &d.Mode, &d.ChatAppLink, &d.CardMessageID, &d.TodoID, &d.WorkID, &d.SupersededBy, &d.ErrorText, &isExt,
			&d.CreatedAt, &d.UpdatedAt, &dec,
		); err != nil {
			return nil, err
		}
		d.IsExternal = isExt != 0
		if dec.Valid {
			v := dec.Float64
			d.DecidedAt = &v
		}
		out = append(out, d)
	}
	return out, nil
}

func (s *Store) GetPersonalDraft(draftID string) (*PersonalDraft, error) {
	if strings.TrimSpace(draftID) == "" {
		return nil, nil
	}
	row := s.db.QueryRow(`SELECT draft_id, chat_id, chat_type, chat_name, sender_open_id, sender_name, topic_title,
		trigger_message_id, reply_target_message_id, trigger_text, context_preview,
		bot_id, bot_name, route_kind, analysis_summary, draft_text, sent_text,
		status, mode, chat_app_link, card_message_id, todo_id, work_id, superseded_by, error_text, is_external,
		created_at, updated_at, decided_at
		FROM personal_drafts WHERE draft_id = ?`, draftID)
	var d PersonalDraft
	var isExt int
	var dec sql.NullFloat64
	if err := row.Scan(
		&d.DraftID, &d.ChatID, &d.ChatType, &d.ChatName, &d.SenderOpenID, &d.SenderName, &d.TopicTitle,
		&d.TriggerMessageID, &d.ReplyTargetMessageID, &d.TriggerText, &d.ContextPreview,
		&d.BotID, &d.BotName, &d.RouteKind, &d.AnalysisSummary, &d.DraftText, &d.SentText,
		&d.Status, &d.Mode, &d.ChatAppLink, &d.CardMessageID, &d.TodoID, &d.WorkID, &d.SupersededBy, &d.ErrorText, &isExt,
		&d.CreatedAt, &d.UpdatedAt, &dec,
	); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	d.IsExternal = isExt != 0
	if dec.Valid {
		v := dec.Float64
		d.DecidedAt = &v
	}
	return &d, nil
}

// ClaimPersonalDraft atomically transitions a pending draft into targetStatus (e.g. "sending"/"processing"/"ignored")
// so concurrent clicks or card callbacks never double-send or duplicate todos.
func (s *Store) ClaimPersonalDraft(draftID, targetStatus string) (*PersonalDraft, bool, error) {
	now := nowFloat()
	res, err := s.db.Exec(`UPDATE personal_drafts SET status = ?, updated_at = ?
		WHERE draft_id = ? AND status IN ('pending', 'approval_needed')`,
		targetStatus, now, draftID)
	if err != nil {
		return nil, false, err
	}
	n, _ := res.RowsAffected()
	d, err := s.GetPersonalDraft(draftID)
	return d, n > 0, err
}

func (s *Store) UpdatePersonalDraftStatus(draftID, status, sentText, todoID, errText string) error {
	now := nowFloat()
	_, err := s.db.Exec(`UPDATE personal_drafts SET status = ?, sent_text = CASE WHEN ? != '' THEN ? ELSE sent_text END,
		todo_id = CASE WHEN ? != '' THEN ? ELSE todo_id END, error_text = ?, updated_at = ?, decided_at = ?
		WHERE draft_id = ?`,
		status, sentText, sentText, todoID, todoID, errText, now, now, draftID)
	if err == nil {
		s.Publish("personal_draft_updated", map[string]any{"draft_id": draftID, "status": status})
	}
	return err
}

func (s *Store) MarkPersonalDraftExternal(draftID string) error {
	now := nowFloat()
	_, err := s.db.Exec(`UPDATE personal_drafts SET is_external = 1, status = 'pending', error_text = '', updated_at = ?, decided_at = NULL WHERE draft_id = ?`,
		now, draftID)
	if err == nil {
		s.Publish("personal_draft_updated", map[string]any{"draft_id": draftID, "status": "pending", "is_external": true})
	}
	return err
}

// SupersedePendingDraftsForChat closes older pending drafts for the same chat when a newer
// aggregated draft replaces them (newDraftID != "") or when the owner has already replied manually.
func (s *Store) SupersedePendingDraftsForChat(chatID, newDraftID, reason string) int {
	cid := strings.TrimSpace(chatID)
	if cid == "" {
		return 0
	}
	rows, err := s.db.Query(`SELECT draft_id FROM personal_drafts WHERE chat_id = ? AND status IN ('pending', 'approval_needed') AND draft_id != ?`, cid, newDraftID)
	if err != nil {
		return 0
	}
	var oldIDs []string
	for rows.Next() {
		var id string
		if rows.Scan(&id) == nil && id != "" {
			oldIDs = append(oldIDs, id)
		}
	}
	rows.Close()
	if len(oldIDs) == 0 {
		return 0
	}
	now := nowFloat()
	targetStatus := "ignored"
	if newDraftID != "" {
		targetStatus = "superseded"
	}
	updated := 0
	for _, id := range oldIDs {
		res, uErr := s.db.Exec(`UPDATE personal_drafts SET status = ?, superseded_by = ?, error_text = CASE WHEN ? != '' THEN ? ELSE error_text END, updated_at = ?, decided_at = ?
			WHERE draft_id = ? AND status IN ('pending', 'approval_needed')`,
			targetStatus, newDraftID, reason, reason, now, now, id)
		if uErr == nil {
			if n, _ := res.RowsAffected(); n > 0 {
				updated++
				s.UpdateMessageStatusByApprovalID(id, "done")
				s.Publish("personal_draft_updated", map[string]any{"draft_id": id, "status": targetStatus, "superseded_by": newDraftID})
			}
		}
	}
	return updated
}

func (s *Store) CountPendingPersonalDrafts() int {
	var cnt int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM personal_drafts WHERE status IN ('pending', 'approval_needed')`).Scan(&cnt)
	return cnt
}
