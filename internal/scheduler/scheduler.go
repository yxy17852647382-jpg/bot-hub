package scheduler

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/router"
	"github.com/agent-bridge/bot-hub/internal/store"
)

type Scheduler struct {
	cfg    *config.Config
	store  *store.Store
	exec   *executor.DirectExecutor
	router *router.Router

	mu      sync.Mutex
	cron    *cron.Cron
	entries map[string]cron.EntryID
}

func New(cfg *config.Config, st *store.Store, exec *executor.DirectExecutor, rt *router.Router) *Scheduler {
	return &Scheduler{
		cfg:     cfg,
		store:   st,
		exec:    exec,
		router:  rt,
		cron:    cron.New(),
		entries: make(map[string]cron.EntryID),
	}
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
			continue
		}
		j := job
		spec := j.CronExpr
		if j.Timezone != "" && !strings.HasPrefix(spec, "CRON_TZ=") {
			spec = fmt.Sprintf("CRON_TZ=%s %s", j.Timezone, spec)
		}
		eid, err := s.cron.AddFunc(spec, func() {
			_, _ = s.RunJob(context.Background(), j.JobID, "schedule")
		})
		if err == nil {
			s.entries[j.JobID] = eid
		}
	}
	return nil
}

func (s *Scheduler) RunJob(ctx context.Context, jobID, triggerKind string) (*store.ScheduledJobRun, error) {
	job, err := s.store.GetScheduledJob(jobID)
	if err != nil || job == nil {
		return nil, fmt.Errorf("未找到定时任务 %s", jobID)
	}
	bot, _ := s.cfg.BotByID(job.BotID)
	eng := job.AgentOverride
	if eng == "" {
		if job.Access == "write" {
			eng = bot.WriteAgent
		} else {
			eng = bot.ReadAgent
		}
	}
	mdl := job.ModelOverride
	if mdl == "" {
		if job.Access == "write" {
			mdl = bot.WriteModel
		} else {
			mdl = bot.ReadModel
		}
	}
	eff := job.EffortOverride
	if eff == "" {
		eff = bot.ReadEffort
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

	res := s.exec.Run(ctx, executor.RunRequest{
		BotID:    bot.BotID,
		Engine:   eng,
		Model:    mdl,
		Effort:   eff,
		Access:   job.Access,
		IsOwner:  true,
		WorkRoot: bot.WorkspaceRoot,
		Prompt:   job.Prompt,
		Timeout:  time.Duration(job.TimeoutSeconds) * time.Second,
	})

	fin := float64(time.Now().Unix())
	runRec.FinishedAt = &fin
	runRec.DurationMs = time.Since(t0).Milliseconds()
	runRec.SessionID = res.SessionID

	if !res.OK {
		runRec.Status = "failed"
		runRec.ErrorText = res.ErrorText
		if job.NotifyOnFailure && bot.OwnerOpenID != "" {
			if client := s.router.BotClient(bot.BotID); client != nil {
				_, _ = client.SendText(ctx, "open_id", bot.OwnerOpenID, fmt.Sprintf("[定时任务失败] %s\n原因：%s", job.Name, res.ErrorText))
			}
		}
	} else {
		runRec.Status = "succeeded"
		runRec.OutputText = res.ReplyText
		if job.DeliveryMode != "record_only" {
			runRec.DeliverySummary = s.deliver(ctx, bot, *job, res.ReplyText)
		}
	}
	saved, err := s.store.RecordScheduledJobRun(runRec)
	return &saved, err
}

func (s *Scheduler) deliver(ctx context.Context, bot config.BotConfig, job store.ScheduledJob, text string) string {
	if strings.TrimSpace(text) == "" {
		return "空输出，跳过推送"
	}
	client := s.router.BotClient(bot.BotID)
	var summary []string
	for _, tgt := range job.DeliveryTargets {
		switch tgt.Type {
		case "owner_dm":
			if client != nil && bot.OwnerOpenID != "" {
				if _, err := client.SendText(ctx, "open_id", bot.OwnerOpenID, text); err == nil {
					summary = append(summary, "私聊主人✓")
				} else {
					summary = append(summary, "私聊主人✗")
				}
			}
		case "group":
			if tgt.ChatID == "" {
				continue
			}
			label := tgt.ChatName
			if label == "" {
				label = tgt.ChatID
			}
			if tgt.SenderMode == "personal" {
				bin := s.cfg.Binaries.LarkCLI
				if bin == "" {
					bin = config.DetectBinary("lark-cli")
				}
				if bin != "" {
					if err := exec.CommandContext(ctx, bin, "im", "+messages-send", "--as", "user", "--chat-id", tgt.ChatID, "--text", text).Run(); err == nil {
						summary = append(summary, label+"(本人发)✓")
						continue
					}
				}
				summary = append(summary, label+"(本人发)✗")
			} else if client != nil {
				if _, err := client.SendText(ctx, "chat_id", tgt.ChatID, text); err == nil {
					summary = append(summary, label+"✓")
				} else {
					summary = append(summary, label+"✗")
				}
			}
		}
	}
	return strings.Join(summary, " / ")
}

func PreviewCron(expr, timezone string, count int) ([]string, error) {
	if count <= 0 || count > 10 {
		count = 5
	}
	spec := strings.TrimSpace(expr)
	if timezone != "" && !strings.HasPrefix(spec, "CRON_TZ=") {
		spec = fmt.Sprintf("CRON_TZ=%s %s", timezone, spec)
	}
	sched, err := cron.ParseStandard(spec)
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
