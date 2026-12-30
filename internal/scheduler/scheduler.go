package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/router"
	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// 定时任务沿用绑定机器人的平台，按目标指定的身份投递。
type PersonalSender interface {
	SendPersonalMessage(ctx context.Context, platform, chatID, targetOpenID, text string) (string, error)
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
	stopped bool
	jobs    sync.WaitGroup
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
	if err := s.store.RecoverScheduledRuns(); err != nil {
		return err
	}
	if err := s.Reload(); err != nil {
		return err
	}
	s.cron.Start()
	return nil
}

func (s *Scheduler) Stop() {
	s.mu.Lock()
	s.stopped = true
	for _, cancel := range s.running {
		cancel()
	}
	s.mu.Unlock()
	ctx := s.cron.Stop()
	done := make(chan struct{})
	go func() { s.jobs.Wait(); <-ctx.Done(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
	}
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

// CancelBotRunning cancels all currently running scheduled jobs bound to botID.
func (s *Scheduler) CancelBotRunning(botID string) int {
	id := config.SanitizeBotID(botID)
	jobs, err := s.store.ListScheduledJobs(id)
	if err != nil {
		return 0
	}
	cancelled := 0
	for _, j := range jobs {
		if s.CancelJob(j.JobID) {
			cancelled++
		}
	}
	return cancelled
}

var ErrAlreadyRunning = errors.New("该定时任务正在执行中")

// 独立模型只改变执行引擎，读写仍取决于绑定机器人的当前开关。
func (s *Scheduler) jobBot(job *store.ScheduledJob) (config.BotConfig, error) {
	b, ok := s.cfg.BotByID(job.BotID)
	if !ok || b.BotID != job.BotID || !b.IsEnabled() {
		return b, fmt.Errorf("定时任务绑定的机器人不存在或已停用")
	}
	if !(job.Access == "read" && b.EnableRead || job.Access == "write" && b.EnableWrite) {
		return b, fmt.Errorf("绑定机器人未开启本任务所需的读写能力")
	}
	return b, nil
}

func (s *Scheduler) Reload() error {
	jobs, err := s.store.ListScheduledJobs("")
	if err != nil {
		return err
	}
	// Pre-validate all enabled cron expressions before modifying live schedule
	type validEntry struct {
		job  store.ScheduledJob
		spec string
	}
	valid := make([]validEntry, 0, len(jobs))
	for _, job := range jobs {
		if _, err := s.jobBot(&job); err != nil || !job.Enabled || strings.TrimSpace(job.CronExpr) == "" {
			_ = s.store.UpdateScheduledJobNextRun(job.JobID, nil)
			continue
		}
		if _, err := PreviewCron(job.CronExpr, job.Timezone, 1); err != nil {
			continue
		}
		valid = append(valid, validEntry{job: job, spec: buildCronSpec(job.CronExpr, job.Timezone)})
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for id, eid := range s.entries {
		s.cron.Remove(eid)
		delete(s.entries, id)
	}
	var firstErr error
	for _, v := range valid {
		j := v.job
		eid, err := s.cron.AddFunc(v.spec, func() {
			_, _ = s.RunJob(context.Background(), j.JobID, "schedule", false)
		})
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		s.entries[j.JobID] = eid
		next := NextRunTimestamp(j.CronExpr, j.Timezone)
		_ = s.store.UpdateScheduledJobNextRun(j.JobID, next)
	}
	return firstErr
}

func (s *Scheduler) RunJob(ctx context.Context, jobID, triggerKind string, dryRunDelivery bool) (*store.ScheduledJobRun, error) {
	run, err := s.prepare(ctx, jobID, triggerKind, dryRunDelivery)
	if err != nil {
		return nil, err
	}
	return run()
}

// API 只有在校验任务并占用运行名额后才可回报已启动。
func (s *Scheduler) StartManual(jobID string, dry bool) error {
	run, err := s.prepare(context.Background(), jobID, "manual", dry)
	if err != nil {
		return err
	}
	go func() {
		if _, err := run(); err != nil {
			log.Printf("定时任务 %s 运行失败：%v", jobID, err)
		}
	}()
	return nil
}

func (s *Scheduler) prepare(ctx context.Context, jobID, triggerKind string, dry bool) (func() (*store.ScheduledJobRun, error), error) {
	job, err := s.store.GetScheduledJob(jobID)
	if err != nil {
		return nil, err
	}
	if job == nil {
		return nil, fmt.Errorf("未找到定时任务 %s", jobID)
	}
	if triggerKind == "schedule" && !job.Enabled {
		return nil, fmt.Errorf("定时任务已停用")
	}
	bot, err := s.jobBot(job)
	if err != nil {
		return nil, err
	}
	if dry {
		triggerKind = "dry_run"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return nil, errors.New("调度器正在关闭")
	}
	if _, already := s.running[job.JobID]; already {
		return nil, ErrAlreadyRunning
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.running[job.JobID] = cancel
	s.jobs.Add(1)
	return func() (*store.ScheduledJobRun, error) {
		defer s.jobs.Done()
		defer func() {
			cancel()
			s.mu.Lock()
			defer s.mu.Unlock()
			delete(s.running, job.JobID)
			if current, err := s.store.GetScheduledJob(job.JobID); err == nil && current != nil && current.Enabled {
				if _, err = s.jobBot(current); err == nil {
					_ = s.store.UpdateScheduledJobNextRun(current.JobID, NextRunTimestamp(current.CronExpr, current.Timezone))
				}
			}
		}()
		return s.execute(runCtx, bot, job, triggerKind, dry)
	}, nil
}

func (s *Scheduler) execute(runCtx context.Context, bot config.BotConfig, job *store.ScheduledJob, triggerKind string, dryRunDelivery bool) (*store.ScheduledJobRun, error) {
	// 排队或执行期间可能被停用、改绑、修改提示词或更换投递目标。
	current := func() bool {
		j, err := s.store.GetScheduledJob(job.JobID)
		if err != nil || j == nil || j.BotID != job.BotID || j.Enabled != job.Enabled || j.Access != job.Access || j.Prompt != job.Prompt ||
			j.DeliveryMode != job.DeliveryMode || !slices.Equal(j.DeliveryTargets, job.DeliveryTargets) {
			return false
		}
		b, e := s.jobBot(j)
		return e == nil && b.AppID == bot.AppID && b.Platform == bot.Platform && b.WorkspaceRoot == bot.WorkspaceRoot && b.OwnerOpenID == bot.OwnerOpenID
	}
	var eng, mdl, eff string
	var fast bool
	if strings.TrimSpace(job.AgentOverride) != "" {
		// Standalone model configuration for this cron job (completely decoupled from bot chat read/write lanes)
		eng = config.NormalizeEngine(job.AgentOverride, config.EngineCodex)
		mdl = strings.TrimSpace(job.ModelOverride)
		if mdl == "" {
			mdl = config.DefaultModelForEngine(eng)
		}
		if eng != config.EngineAntigravity {
			eff = strings.TrimSpace(job.EffortOverride)
			fast = job.FastOverride == 1
		}
	} else {
		// Follow bound bot's read/write lane
		eng, mdl, eff, fast = bot.ReadAgent, bot.ReadModel, bot.ReadEffort, bot.ReadFast
		if job.Access == "write" {
			eng, mdl, eff, fast = bot.WriteAgent, bot.WriteModel, bot.WriteEffort, bot.WriteFast
		}
		if strings.TrimSpace(job.ModelOverride) != "" {
			mdl = strings.TrimSpace(job.ModelOverride)
		}
		if strings.TrimSpace(job.EffortOverride) != "" {
			eff = strings.TrimSpace(job.EffortOverride)
		}
		if job.FastOverride == 1 {
			fast = true
		} else if job.FastOverride == 0 {
			fast = false
		}
	}

	t0 := time.Now()
	runRec, err := s.store.RecordScheduledJobRun(store.ScheduledJobRun{
		JobID:       job.JobID,
		JobName:     job.Name,
		BotID:       bot.BotID,
		TriggerKind: triggerKind,
		Status:      "running",
		Engine:      eng,
		Model:       mdl,
		Access:      job.Access,
	})
	if err != nil {
		return nil, fmt.Errorf("写入任务运行记录失败: %w", err)
	}

	timeout := time.Duration(job.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Minute
	}
	execCtx, execCancel := context.WithTimeout(runCtx, timeout)
	defer execCancel()

	// Share read/write concurrency slots with Router so write jobs never collide with chat writes
	releaseLane, laneErr := s.router.AcquireLane(execCtx, job.Access)
	var res executor.RunResult
	if laneErr != nil {
		res = executor.RunResult{OK: false, Engine: eng, Model: mdl, ErrorText: "等待执行通道取消或超时"}
	} else {
		if !current() {
			res.ErrorText = "排队期间任务或权限已变更，未执行"
		} else {
			res = s.exec.Run(execCtx, executor.RunRequest{
				BotID:     bot.BotID,
				Engine:    eng,
				Model:     mdl,
				Effort:    eff,
				Fast:      fast,
				Access:    job.Access,
				IsOwner:   true,
				WorkRoot:  bot.WorkspaceRoot,
				Stateless: true,
				Prompt:    job.Prompt,
				Timeout:   timeout,
			})
		}
		releaseLane()
	}

	runRec.SessionID = res.SessionID

	if runCtx.Err() == context.Canceled {
		runRec.Status = "cancelled"
		runRec.ErrorText = "已手动停止"
		runRec.DeliverySummary = "已取消，未推送"
	} else if !current() {
		runRec.Status = "cancelled"
		runRec.ErrorText = "任务或授权范围已变化，请核对本次执行状态"
		runRec.DeliverySummary = "未推送"
	} else if !res.OK {
		runRec.Status = "error"
		runRec.ErrorText = res.ErrorText
		runRec.DeliverySummary = "执行失败，未推送"
		if job.NotifyOnFailure && !dryRunDelivery {
			ownerID := bot.OwnerOpenID
			if ownerID != "" {
				if client := s.router.BotClient(bot.BotID); client != nil {
					_, _ = client.SendText(runCtx, "open_id", ownerID, fmt.Sprintf("[定时任务失败] %s\n原因：%s", job.Name, res.ErrorText))
				}
			}
		}
	} else {
		runRec.OutputText = res.ReplyText
		switch {
		case dryRunDelivery:
			runRec.Status = "ok"
			runRec.DeliverySummary = "试跑完成（未推送）"
		case job.DeliveryMode == "none":
			runRec.Status = "ok"
			runRec.DeliverySummary = "仅记录，不推送"
		default:
			summary, receipts, okCnt, failCnt := s.deliver(runCtx, bot, *job, res.ReplyText)
			runRec.DeliverySummary = summary
			runRec.Delivered = receipts
			if runCtx.Err() == context.Canceled {
				runRec.Status = "cancelled"
				runRec.ErrorText = "投递阶段已手动停止"
			} else if failCnt > 0 && okCnt == 0 {
				runRec.Status = "error"
				runRec.ErrorText = "推送失败：" + summary
			} else if failCnt > 0 {
				runRec.Status = "partial_error"
			} else {
				runRec.Status = "ok"
			}
		}
	}
	fin := float64(time.Now().Unix())
	runRec.FinishedAt = &fin
	runRec.DurationMs = time.Since(t0).Milliseconds()
	saved, err := s.store.RecordScheduledJobRun(runRec)
	if err != nil {
		return &saved, err
	}
	if err := s.recordJobSession(bot, *job, saved, dryRunDelivery); err != nil {
		log.Printf("记录定时任务 %s 会话失败，保留已执行结果：%v", job.JobID, err)
	}
	return &saved, nil
}

// 定时任务按独立 cron 身份记录运行与送达事实，不注入普通聊天，也不重跑。
func (s *Scheduler) recordJobSession(bot config.BotConfig, job store.ScheduledJob, run store.ScheduledJobRun, dryRun bool) error {
	scope := session.Scope{Source: "cron:" + im.NormalizePlatform(bot.Platform), BotID: bot.BotID, ChatID: cronChatID(bot, job), Actor: job.JobID}
	conv, err := s.store.Sessions.Ensure(scope, job.Name)
	if err != nil {
		return err
	}
	delivered, decision := false, run.Status
	for _, r := range run.Delivered {
		delivered = delivered || r.OK
	}
	switch {
	case dryRun:
		decision = "dry_run"
	case run.Status == "ok" && isSilentCronOutput(run.OutputText):
		decision = "silent"
	case job.DeliveryMode == "none" && run.Status == "ok":
		decision = "record_only"
	}
	var lines []string
	if out := strings.TrimSpace(run.OutputText); out != "" {
		lines = append(lines, out)
	}
	if run.ErrorText != "" {
		lines = append(lines, "错误："+run.ErrorText)
	}
	if run.DeliverySummary != "" {
		lines = append(lines, "送达："+run.DeliverySummary)
	}
	ts, msgID := float64(time.Now().Unix()), run.RunID
	if run.FinishedAt != nil && *run.FinishedAt > 0 {
		ts = *run.FinishedAt
	}
	if msgID == "" {
		msgID = fmt.Sprintf("cron:%s:%.0f", job.JobID, ts)
	}
	return s.store.Sessions.Record(scope, conv.ID, session.Entry{
		MessageID: msgID, WorkID: run.SessionID, Request: fmt.Sprintf("[%s] %s", run.TriggerKind, job.Name),
		Reply: s.router.RedactReviewText(strings.Join(lines, "\n")), Decision: decision, Delivered: delivered, CreatedAt: ts,
	})
}

func cronChatID(bot config.BotConfig, job store.ScheduledJob) string {
	var parts []string
	if job.DeliveryMode != "none" {
		for _, t := range store.NormalizeDeliveryTargets(job.DeliveryTargets) {
			if t.Kind == "chat" && strings.TrimSpace(t.ChatID) != "" {
				parts = append(parts, strings.TrimSpace(t.ChatID))
			} else if t.Kind == "user" && strings.TrimSpace(t.OpenID) != "" {
				parts = append(parts, "user:"+strings.TrimSpace(t.OpenID))
			} else if t.Kind == "owner_dm" {
				oid := strings.TrimSpace(bot.OwnerOpenID)
				if oid != "" {
					parts = append(parts, "owner:"+oid)
				}
			}
		}
	}
	if len(parts) == 0 {
		return "cron:" + job.JobID
	}
	return strings.Join(parts, ",")
}

func isSilentCronOutput(text string) bool {
	s := strings.TrimSpace(text)
	if s == "" {
		return true
	}
	up := strings.ToUpper(s)
	return up == "[NO_NOTIFY]" || up == "NO_NOTIFY" || up == "[SILENT]"
}

func (s *Scheduler) deliver(ctx context.Context, bot config.BotConfig, job store.ScheduledJob, text string) (string, []store.DeliveryReceipt, int, int) {
	if isSilentCronOutput(text) {
		return "条件未触发，跳过推送", nil, 0, 0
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
		idType, recID := "open_id", tgt.OpenID
		switch tgt.Kind {
		case "owner_dm":
			recID = bot.OwnerOpenID
		case "chat":
			idType, recID = "chat_id", tgt.ChatID
		}
		rec.Target = recID
		var err error
		switch {
		case strings.TrimSpace(recID) == "":
			rec.Error = "未配置有效的收件人"
		case bot.Platform == im.PlatformWeixin && tgt.Kind != "owner_dm":
			rec.Error = "微信仅支持已绑定本人的私聊"
		case tgt.SendAs == "user":
			if s.personal == nil {
				rec.Error = "个人发送通道未启用"
			} else {
				rec.MessageID, err = s.personal.SendPersonalMessage(ctx, bot.Platform, tgt.ChatID, tgt.OpenID, text)
			}
		case client == nil || client.Platform() != im.NormalizePlatform(bot.Platform):
			rec.Error = fmt.Sprintf("机器人 %s 连接不可用", bot.Name)
		default:
			rec.MessageID, err = client.SendText(ctx, idType, recID, text)
		}
		if err != nil {
			rec.Error = err.Error()
		}
		rec.OK = rec.Error == ""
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
	if strings.HasPrefix(spec, "CRON_TZ=") || strings.HasPrefix(spec, "TZ=") {
		if !strings.Contains(spec, " ") {
			return ""
		}
	} else if tz != "" && spec != "" {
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
	if cronSpec, ok := sched.(*cron.SpecSchedule); ok && cronSpec.Location != nil {
		t = t.In(cronSpec.Location)
	}
	for i := 0; i < count; i++ {
		t = sched.Next(t)
		out = append(out, t.Format("2006-01-02 15:04:05 MST"))
	}
	return out, nil
}
