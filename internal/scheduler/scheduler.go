package scheduler

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/router"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// PersonalSender sends Feishu messages as the logged-in personal Feishu account (pure Go OAuth).
type PersonalSender interface {
	SendPersonalMessage(ctx context.Context, chatID, targetOpenID, text string) (string, error)
}

type Scheduler struct {
	cfg      *config.Config
	store    *store.Store
	exec     *executor.DirectExecutor
	router   *router.Router
	personal PersonalSender

	mu      sync.Mutex
	cron    *cron.Cron
	entries map[string]cron.EntryID
	running map[string]context.CancelFunc
}

func New(cfg *config.Config, st *store.Store, exec *executor.DirectExecutor, rt *router.Router) *Scheduler {
	return &Scheduler{
		cfg:     cfg,
		store:   st,
		exec:    exec,
		router:  rt,
		cron:    cron.New(),
		entries: make(map[string]cron.EntryID),
		running: make(map[string]context.CancelFunc),
	}
}

func (s *Scheduler) SetPersonalSender(p PersonalSender) {
	s.personal = p
}

func (s *Scheduler) Start() error {
	if err := s.Reload(); err != nil {
		return err
	}
	s.cron.Start()
	return nil
}

func (s *Scheduler) Stop() {
	if s.cron != nil {
		s.cron.Stop()
	}
	s.mu.Lock()
	for id, cancel := range s.running {
		cancel()
		delete(s.running, id)
	}
	s.mu.Unlock()
}

func (s *Scheduler) IsRunning(jobID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.running[jobID]
	return ok
}

func (s *Scheduler) CancelJob(jobID string) bool {
	s.mu.Lock()
	cancel, ok := s.running[jobID]
	s.mu.Unlock()
	if ok && cancel != nil {
		cancel()
		return true
	}
	return false
}

func (s *Scheduler) Reload() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, eid := range s.entries {
		s.cron.Remove(eid)
		delete(s.entries, id)
	}
	jobs, err := s.store.ListScheduledJobs("")
	if err != nil {
		return err
	}
	for _, job := range jobs {
		if !job.Enabled || strings.TrimSpace(job.CronExpr) == "" {
			_ = s.store.UpdateScheduledJobNextRun(job.JobID, nil)
			continue
		}
		j := job
		spec := buildCronSpec(j.CronExpr, j.Timezone)
		eid, err := s.cron.AddFunc(spec, func() {
			_, _ = s.RunJob(context.Background(), j.JobID, "schedule", false)
		})
		if err == nil {
			s.entries[j.JobID] = eid
			next := NextRunTimestamp(j.CronExpr, j.Timezone)
			_ = s.store.UpdateScheduledJobNextRun(j.JobID, next)
		}
	}
	return nil
}

func (s *Scheduler) RunJob(ctx context.Context, jobID, triggerKind string, dryRunDelivery bool) (*store.ScheduledJobRun, error) {
	job, err := s.store.GetScheduledJob(jobID)
	if err != nil || job == nil {
		return nil, fmt.Errorf("未找到定时任务 %s", jobID)
	}
	if dryRunDelivery {
		triggerKind = "dry_run"
	}

	s.mu.Lock()
	if _, already := s.running[job.JobID]; already {
		s.mu.Unlock()
		return nil, fmt.Errorf("任务「%s」正在运行中", job.Name)
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.running[job.JobID] = cancel
	s.mu.Unlock()
	defer func() {
		cancel()
		s.mu.Lock()
		delete(s.running, job.JobID)
		s.mu.Unlock()
		if job.Enabled {
			_ = s.store.UpdateScheduledJobNextRun(job.JobID, NextRunTimestamp(job.CronExpr, job.Timezone))
		}
	}()

	bot, _ := s.cfg.BotByID(job.BotID)
	eng := strings.TrimSpace(job.AgentOverride)
	if eng == "" {
		if job.Access == "write" {
			eng = bot.WriteAgent
		} else {
			eng = bot.ReadAgent
		}
	}
	mdl := strings.TrimSpace(job.ModelOverride)
	if mdl == "" {
		if job.Access == "write" {
			mdl = bot.WriteModel
		} else {
			mdl = bot.ReadModel
		}
	}
	eff := strings.TrimSpace(job.EffortOverride)
	if eff == "" {
		if job.Access == "write" {
			eff = bot.WriteEffort
		} else {
			eff = bot.ReadEffort
		}
	}
	fast := bot.ReadFast
	if job.Access == "write" {
		fast = bot.WriteFast
	}
	if job.FastOverride == 1 {
		fast = true
	} else if job.FastOverride == 0 {
		fast = false
	}

	t0 := time.Now()
	runRec, _ := s.store.RecordScheduledJobRun(store.ScheduledJobRun{
		JobID:       job.JobID,
		JobName:     job.Name,
		BotID:       bot.BotID,
		TriggerKind: triggerKind,
		Status:      "running",
		Engine:      eng,
		Model:       mdl,
		Access:      job.Access,
	})

	timeout := time.Duration(job.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Minute
	}
	res := s.exec.Run(runCtx, executor.RunRequest{
		BotID:    bot.BotID,
		Engine:   eng,
		Model:    mdl,
		Effort:   eff,
		Fast:     fast,
		Access:   job.Access,
		IsOwner:  true,
		WorkRoot: bot.WorkspaceRoot,
		Prompt:   job.Prompt,
		Timeout:  timeout,
	})

	fin := float64(time.Now().Unix())
	runRec.FinishedAt = &fin
	runRec.DurationMs = time.Since(t0).Milliseconds()
	runRec.SessionID = res.SessionID

	if runCtx.Err() == context.Canceled {
		runRec.Status = "cancelled"
		runRec.ErrorText = "已手动停止"
		runRec.DeliverySummary = "已取消，未推送"
	} else if !res.OK {
		runRec.Status = "error"
		runRec.ErrorText = res.ErrorText
		runRec.DeliverySummary = "执行失败，未推送"
		if job.NotifyOnFailure && !dryRunDelivery {
			ownerID := bot.OwnerOpenID
			if ownerID == "" && bot.Platform != "dingtalk" {
				ownerID = s.cfg.Owner.OpenID
			}
			if ownerID != "" {
				if client := s.router.BotClient(bot.BotID); client != nil {
					_, _ = client.SendText(context.Background(), "open_id", ownerID, fmt.Sprintf("[定时任务失败] %s\n原因：%s", job.Name, res.ErrorText))
				}
			}
		}
	} else {
		runRec.OutputText = res.ReplyText
		switch {
		case dryRunDelivery:
			runRec.Status = "ok"
			runRec.DeliverySummary = "试跑完成（未推送飞书）"
		case job.DeliveryMode == "none" || job.DeliveryMode == "record_only":
			runRec.Status = "ok"
			runRec.DeliverySummary = "仅记录，不推送"
		default:
			summary, receipts, okCnt, failCnt := s.deliver(context.Background(), bot, *job, res.ReplyText)
			runRec.DeliverySummary = summary
			runRec.Delivered = receipts
			if failCnt > 0 && okCnt == 0 {
				runRec.Status = "error"
				runRec.ErrorText = "飞书推送失败：" + summary
			} else if failCnt > 0 {
				runRec.Status = "partial_error"
			} else {
				runRec.Status = "ok"
			}
		}
	}
	saved, err := s.store.RecordScheduledJobRun(runRec)
	return &saved, err
}

func (s *Scheduler) deliver(ctx context.Context, bot config.BotConfig, job store.ScheduledJob, text string) (string, []store.DeliveryReceipt, int, int) {
	if strings.TrimSpace(text) == "" {
		return "空输出，跳过推送", nil, 0, 0
	}
	targets := store.NormalizeDeliveryTargets(job.DeliveryTargets)
	if len(targets) == 0 {
		return "未配置推送目标，已跳过", nil, 0, 0
	}
	client := s.router.BotClient(bot.BotID)
	receipts := make([]store.DeliveryReceipt, 0, len(targets))
	okCnt, failCnt := 0, 0

	for _, tgt := range targets {
		rec := store.DeliveryReceipt{
			Kind:   tgt.Kind,
			Label:  tgt.Label,
			SendAs: tgt.SendAs,
		}
		switch tgt.Kind {
		case "owner_dm":
			ownerID := bot.OwnerOpenID
			if ownerID == "" && bot.Platform != "dingtalk" {
				ownerID = s.cfg.Owner.OpenID
			}
			rec.Target = ownerID
			if rec.Label == "" {
				rec.Label = "私聊主人"
			}
			if client == nil {
				rec.Error = fmt.Sprintf("机器人 %s 未建立 IM 长连接", bot.Name)
			} else if ownerID == "" {
				if bot.Platform == "dingtalk" {
					rec.Error = "尚未绑定钉钉主人，请先在钉钉私聊机器人发送任意一条消息自动绑定"
				} else {
					rec.Error = "未配置主人 open_id"
				}
			} else if mid, err := client.SendText(ctx, "open_id", ownerID, text); err != nil {
				rec.Error = err.Error()
			} else {
				rec.OK = true
				rec.MessageID = mid
			}

		case "chat":
			rec.Target = tgt.ChatID
			if rec.Label == "" {
				rec.Label = tgt.ChatID
			}
			if tgt.SendAs == "user" {
				if s.personal == nil {
					rec.Error = "个人飞书账号未授权登录"
				} else if mid, err := s.personal.SendPersonalMessage(ctx, tgt.ChatID, "", text); err != nil {
					rec.Error = err.Error()
				} else {
					rec.OK = true
					rec.MessageID = mid
				}
			} else {
				if client == nil {
					rec.Error = fmt.Sprintf("机器人 %s 未建立飞书连接", bot.Name)
				} else if mid, err := client.SendText(ctx, "chat_id", tgt.ChatID, text); err != nil {
					rec.Error = err.Error()
				} else {
					rec.OK = true
					rec.MessageID = mid
				}
			}

		case "user":
			rec.Target = tgt.OpenID
			if rec.Label == "" {
				rec.Label = tgt.OpenID
			}
			if tgt.SendAs == "bot" {
				if client == nil {
					rec.Error = fmt.Sprintf("机器人 %s 未建立飞书连接", bot.Name)
				} else if mid, err := client.SendText(ctx, "open_id", tgt.OpenID, text); err != nil {
					rec.Error = err.Error()
				} else {
					rec.OK = true
					rec.MessageID = mid
				}
			} else {
				if s.personal == nil {
					rec.Error = "个人飞书账号未授权登录"
				} else if mid, err := s.personal.SendPersonalMessage(ctx, "", tgt.OpenID, text); err != nil {
					rec.Error = err.Error()
				} else {
					rec.OK = true
					rec.MessageID = mid
				}
			}
		}

		if rec.OK {
			okCnt++
		} else {
			failCnt++
		}
		receipts = append(receipts, rec)
	}

	var parts []string
	for _, r := range receipts {
		mark := "✓"
		if !r.OK {
			mark = "✗"
		}
		suffix := ""
		if r.SendAs == "user" {
			suffix = "(本人发)"
		}
		parts = append(parts, r.Label+suffix+mark)
	}
	summary := fmt.Sprintf("已推送 %d/%d 个目标（%s）", okCnt, len(receipts), strings.Join(parts, " / "))
	return summary, receipts, okCnt, failCnt
}

func buildCronSpec(expr, timezone string) string {
	spec := strings.TrimSpace(expr)
	tz := strings.TrimSpace(timezone)
	if tz == "" {
		tz = "Asia/Shanghai"
	}
	if !strings.HasPrefix(spec, "CRON_TZ=") && !strings.HasPrefix(spec, "TZ=") {
		spec = fmt.Sprintf("CRON_TZ=%s %s", tz, spec)
	}
	return spec
}

func NextRunTimestamp(expr, timezone string) *float64 {
	if strings.TrimSpace(expr) == "" {
		return nil
	}
	sched, err := cron.ParseStandard(buildCronSpec(expr, timezone))
	if err != nil {
		return nil
	}
	next := sched.Next(time.Now())
	if next.IsZero() {
		return nil
	}
	ts := float64(next.Unix())
	return &ts
}

func PreviewCron(expr, timezone string, count int) ([]string, error) {
	if count <= 0 || count > 10 {
		count = 5
	}
	sched, err := cron.ParseStandard(buildCronSpec(expr, timezone))
	if err != nil {
		return nil, err
	}
	var out []string
	t := time.Now()
	for i := 0; i < count; i++ {
		t = sched.Next(t)
		out = append(out, t.Format("2006-01-02 15:04:05 MST"))
	}
	return out, nil
}
