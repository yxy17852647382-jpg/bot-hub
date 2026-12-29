package router

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
	"github.com/agent-bridge/bot-hub/internal/takeover"
)

func (r *Router) executeWorkTurn(
	ctx context.Context,
	bot config.BotConfig,
	client im.Client,
	msg feishu.IncomingMessage,
	cleanText, quotedText, chatContext string,
	consumeContext func(),
	attachments []feishu.Attachment,
	senderName, chatName string,
	isOwner bool,
	access string,
	title string,
	existing *store.WorkItem,
	routeNote string,
	approvalID string,
) {
	t0 := time.Now()
	if access != "write" {
		access = "read"
	}

	// Create or reuse WorkItem before acquiring global lane semaphore so per-item queueing doesn't starve other chats
	var item *store.WorkItem
	if existing != nil {
		item = existing
	} else {
		threadKey := msg.RootID
		if threadKey == "" {
			threadKey = msg.MessageID
		}
		eng := bot.ReadAgent
		if access == "write" {
			eng = bot.WriteAgent
		}
		created, err := r.store.CreateWorkItem(store.WorkItem{
			BotID:           bot.BotID,
			Title:           title,
			Workspace:       "work",
			ProjectPath:     bot.WorkspaceRoot,
			Access:          access,
			Engine:          eng,
			SourceChatID:    msg.ChatID,
			SourceChatName:  chatName,
			SourceThreadKey: threadKey,
			RequesterOpenID: msg.SenderOpenID,
			VisibilityScope: map[bool]string{true: "owner_only", false: "work_internal"}[msg.ChatType == "p2p"],
			Summary:         "正在后台执行…",
			Status:          "running",
		})
		if err != nil {
			return
		}
		item = &created
	}

	lock := r.workLock(item.WorkID)
	lock.Lock()
	defer lock.Unlock()

	// Refresh latest WorkItem (may have been taken over, closed, or overridden while waiting)
	if latest, err := r.store.GetWorkItem(item.WorkID); err == nil && latest != nil {
		item = latest
	}
	if item.TakenOver || item.Status == "closed" {
		return
	}

	// Establish a single unified turn deadline shared across semaphore wait, run, and stale-session retry
	turnTimeout := time.Duration(r.cfg.Policy.WorkTimeoutSeconds) * time.Second
	if turnTimeout <= 0 {
		turnTimeout = 30 * time.Minute
	}
	turnCtx, turnCancel := context.WithTimeout(ctx, turnTimeout)
	defer turnCancel()
	unregRun := r.registerRunningWork(bot.BotID, msg.ChatID, item.WorkID, turnCancel)
	defer unregRun()

	// Acquire global read/write semaphore only right before invoking CLI (respects cancellation & timeout)
	releaseLane, laneErr := r.AcquireLane(turnCtx, access)
	if laneErr != nil {
		return
	}
	defer releaseLane()

	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}

	eng, mdl, eff, fast := resolveSessionModel(bot, access, rc)
	workDir := bot.WorkspaceRoot
	if workDir == "" {
		workDir = bot.ConsultProject
	}

	// If workspace changed since last run on this engine, start a fresh native session carrying recent turns delta
	prevWorkspace, _ := rc["last_workspace"].(string)
	if prevWorkspace != "" && prevWorkspace != workDir {
		delete(rc, "engine_sessions")
	}

	// Isolate sessions by (engine + access + isOwner) so non-owners never inherit owner-only history
	// and read/write boundaries never leak raw tool outputs across modes.
	engSessKey := fmt.Sprintf("%s:%s:owner=%t", eng, access, isOwner)
	imgPaths := im.ImagePaths(attachments)

	remainingTimeout := func() time.Duration {
		if dl, ok := turnCtx.Deadline(); ok {
			rem := time.Until(dl)
			if rem > 5*time.Second {
				return rem
			}
			return 5 * time.Second
		}
		return turnTimeout
	}

	// 统一走内存常驻临时会话（不落盘到本机 Codex/Claude 等客户端历史）：
	// 常驻进程存活时直接复用内存多轮上下文；重启或空闲回收后自动通过前置对话摘要平滑续接。
	workScopeKey := "chat:" + msg.ChatID + ":work:" + item.WorkID
	runReq := executor.RunRequest{
		BotID:      bot.BotID,
		ChatID:     msg.ChatID,
		ChatType:   msg.ChatType,
		Engine:     eng,
		Model:      mdl,
		Effort:     eff,
		Fast:       fast,
		Access:     access,
		IsOwner:    isOwner,
		WorkDir:    workDir,
		WorkRoot:   bot.WorkspaceRoot,
		Images:     imgPaths,
		SessionKey: workScopeKey,
		Timeout:    remainingTimeout(),
	}
	hasLiveSession := r.exec.HasLiveWorkSession(runReq)
	deltaPrefix := resolveDeltaPrefix(rc, engSessKey, hasLiveSession)
	runReq.Prompt = buildWorkPrompt(bot.Name, access, approvalID, isOwner, cleanText, quotedText, chatContext, attachments, senderName, deltaPrefix)
	if consumeContext != nil {
		consumeContext()
	}

	res := r.exec.Run(turnCtx, runReq)
	staleRetried := false
	// If an active in-memory session unexpectedly expired mid-flight, retry once on a fresh session with full delta.
	if !res.OK && hasLiveSession && turnCtx.Err() == nil && executor.IsStaleSessionError(res.ErrorText) {
		staleRetried = true
		r.exec.CloseScopePrefix(bot.BotID, workScopeKey)
		freshDelta := resolveDeltaPrefix(rc, engSessKey, false)
		runReq.NativeSession = ""
		runReq.Prompt = buildWorkPrompt(bot.Name, access, approvalID, isOwner, cleanText, quotedText, chatContext, attachments, senderName, freshDelta)
		runReq.Timeout = remainingTimeout()
		res = r.exec.Run(turnCtx, runReq)
	}

	replyText := strings.TrimSpace(res.ReplyText)
	status := "done"
	msgStatus := "done"
	if turnCtx.Err() == context.Canceled {
		status = "cancelled"
		msgStatus = "cancelled"
		if replyText == "" {
			replyText = "任务已手动停止。"
		}
	} else if !res.OK {
		status = "failed"
		msgStatus = "failed"
		if replyText == "" {
			replyText = "执行遇到异常：" + res.ErrorText
		}
	}

	sentMID, sendErr := r.replyHelper(ctx, client, msg, replyText, msg.ChatType != "p2p")
	if sendErr != nil && msgStatus == "done" {
		msgStatus = "failed"
	}

	// Only advance conversation history, handoff_return_note, and engine sync seq when turn succeeded
	if res.OK {
		r.store.AppendChatMemory(bot.BotID, msg.ChatID, "assistant", bot.Name, replyText)
		nextSeq := extractNextTurnSeq(rc)
		turns := extractTurns(rc)
		turns = append(turns, map[string]any{
			"seq":          float64(nextSeq),
			"sender_name":  senderName,
			"trigger_text": cleanText,
			"reply_text":   replyText,
			"engine":       eng,
			"access":       access,
			"ts":           float64(time.Now().Unix()),
		})
		if len(turns) > 60 {
			turns = turns[len(turns)-60:]
		}
		rc["turns"] = turns
		rc["turn_seq"] = float64(nextSeq)
		rc["full_reply"] = replyText
		rc["last_workspace"] = workDir
		delete(rc, "handoff_return_note")
		engSessions, _ := rc["engine_sessions"].(map[string]any)
		if engSessions == nil {
			engSessions = map[string]any{}
		}
		engSessions[engSessKey] = map[string]any{
			"session_id":    res.SessionID,
			"last_turn_seq": float64(nextSeq),
		}
		rc["engine_sessions"] = engSessions
	} else if staleRetried {
		// Clear confirmed stale native session so next turn won't retry the broken ID again
		if engSessions, ok := rc["engine_sessions"].(map[string]any); ok {
			delete(engSessions, engSessKey)
			rc["engine_sessions"] = engSessions
		}
	}

	sum := replyText
	if len([]rune(sum)) > 200 {
		sum = string([]rune(sum)[:200]) + "…"
	}
	sessID := res.SessionID
	if sessID == "" {
		sessID = item.SessionID
	}
	patch := store.WorkItemPatch{
		Status:        &status,
		Summary:       &sum,
		SessionID:     &sessID,
		Engine:        &eng,
		SentMessageID: &sentMID,
		RawContext:    rc,
	}
	// 非本人仅触发只读跟进时，保留原写入事项的存储权限，避免主人后续在同话题回复时被静默降级为只读
	if item.Access != "write" || isOwner || !bot.EnableWrite {
		patch.Access = &access
	}
	updatedItem, _ := r.store.UpdateWorkItem(item.WorkID, patch)
	backend := "local"
	if updatedItem != nil && updatedItem.Backend != "" {
		backend = updatedItem.Backend
	} else if item.Backend != "" {
		backend = item.Backend
	}
	if approvalID != "" {
		_ = r.store.UpdateApprovalResult(approvalID, item.WorkID, sum)
	}

	workModelLabel := formatModelLabel(eng, mdl, eff, fast)
	execExtra := ""
	if !res.OK && strings.TrimSpace(res.ErrorText) != "" {
		execExtra = "异常：" + strings.TrimSpace(res.ErrorText)
	} else if sendErr != nil {
		execExtra = "消息回发失败：" + sendErr.Error()
	}
	execNote := formatExecutionNote(access, workModelLabel, routeNote, execExtra)

	_ = r.store.SaveMessage(store.MessageRecord{
		BotID:            bot.BotID,
		ChatID:           msg.ChatID,
		ChatName:         chatName,
		ChatType:         msg.ChatType,
		SenderOpenID:     msg.SenderOpenID,
		SenderName:       senderName,
		IsOwner:          isOwner,
		TriggerMessageID: msg.MessageID,
		TriggerText:      cleanText,
		Route:            access,
		Status:           msgStatus,
		ReplyText:        replyText,
		Note:             execNote,
		ModelLabel:       workModelLabel,
		WorkID:           item.WorkID,
		Backend:          backend,
		SessionID:        sessID,
		ApprovalID:       approvalID,
		DurationMs:       time.Since(t0).Milliseconds(),
	})
}

// UpdateWorkSessionModel updates the engine/model override for a single work item.
func (r *Router) UpdateWorkSessionModel(workID, engine, model, effort string) (*store.WorkItem, error) {
	lock := r.workLock(workID)
	lock.Lock()
	defer lock.Unlock()

	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return nil, fmt.Errorf("未找到事项 %s", workID)
	}
	eng := config.NormalizeEngine(engine, item.Engine)
	mdl := strings.TrimSpace(model)
	if mdl == "" {
		mdl = config.DefaultModelForEngine(eng)
	}
	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}
	rc["session_override"] = map[string]any{
		"engine":     eng,
		"model":      mdl,
		"effort":     effort,
		"updated_at": float64(time.Now().Unix()),
	}
	return r.store.UpdateWorkItem(workID, store.WorkItemPatch{
		Engine:     &eng,
		RawContext: rc,
	})
}

// OrcaAvailable reports whether the optional Orca CLI is installed on this machine.
func (r *Router) OrcaAvailable() bool {
	return r.orca != nil && r.orca.Available()
}

// BuildHandoffContext returns the portable handoff prompt so any user can continue a work item
// in Cursor, Claude Code, Codex, Antigravity, or Terminal without requiring Orca.
func (r *Router) BuildHandoffContext(workID string) (string, string, error) {
	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return "", "", fmt.Errorf("未找到事项 %s", workID)
	}
	bot, ok := r.cfg.BotByID(item.BotID)
	workRoot := item.ProjectPath
	if ok && bot.WorkspaceRoot != "" {
		workRoot = bot.WorkspaceRoot
	}
	prompt := buildFastTakeoverPrompt(item, workRoot)
	return prompt, workRoot, nil
}

// TakeoverInOrca on-demand opens Orca in the bot's workspace root and launches an Orca Chat with full context.
func (r *Router) TakeoverInOrca(ctx context.Context, workID, engine, model, effort string) (map[string]any, error) {
	lock := r.workLock(workID)
	lock.Lock()
	defer lock.Unlock()

	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return nil, fmt.Errorf("未找到事项 %s", workID)
	}
	bot, ok := r.cfg.BotByID(item.BotID)
	if !ok {
		return nil, fmt.Errorf("事项关联的机器人 %q 已不存在", item.BotID)
	}
	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}
	if existingSID, _ := rc["takeover_orca_session_id"].(string); (item.TakenOver || item.Status == "taken_over") && strings.TrimSpace(existingSID) != "" {
		targetDir := bot.WorkspaceRoot
		if targetDir == "" {
			targetDir = bot.ConsultProject
		}
		resp := map[string]any{
			"ok":              true,
			"reused":          true,
			"work_id":         workID,
			"orca_session_id": strings.TrimSpace(existingSID),
			"workspace_dir":   targetDir,
			"work_item":       item,
		}
		if focusErr := r.orca.FocusSession(ctx, strings.TrimSpace(existingSID)); focusErr != nil {
			resp["focus_warning"] = focusErr.Error()
		}
		return resp, nil
	}
	effEng, effMdl, effEff, _ := resolveSessionModel(bot, "write", rc)
	if strings.TrimSpace(engine) != "" {
		newEng := config.NormalizeEngine(engine, effEng)
		if newEng != effEng && strings.TrimSpace(model) == "" {
			effMdl = config.DefaultModelForEngine(newEng)
		}
		effEng = newEng
	}
	if strings.TrimSpace(model) != "" {
		effMdl = strings.TrimSpace(model)
	}
	if strings.TrimSpace(effort) != "" {
		effEff = strings.TrimSpace(effort)
	}

	if err := r.orca.EnsureOpen(ctx); err != nil {
		return nil, err
	}

	targetDir := bot.WorkspaceRoot
	if targetDir == "" {
		targetDir = bot.ConsultProject
	}
	handoffPrompt := buildFastTakeoverPrompt(item, targetDir)
	orcaSID, err := r.orca.LaunchChat(ctx, takeover.LaunchParams{
		WorktreeDir: targetDir,
		Engine:      effEng,
		Model:       effMdl,
		Effort:      effEff,
		Title:       fmt.Sprintf("[接管·%s] %s", item.WorkID, item.Title),
		Prompt:      handoffPrompt,
		Focus:       true,
	})
	if err != nil {
		return nil, err
	}

	rc["takeover_orca_session_id"] = orcaSID
	rc["taken_over_at"] = float64(time.Now().Unix())
	rc["session_override"] = map[string]any{
		"engine": effEng,
		"model":  effMdl,
		"effort": effEff,
	}
	taken := true
	st := "taken_over"
	updated, err := r.store.UpdateWorkItem(workID, store.WorkItemPatch{
		Status:     &st,
		TakenOver:  &taken,
		Engine:     &effEng,
		RawContext: rc,
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"ok":              true,
		"work_id":         workID,
		"orca_session_id": orcaSID,
		"workspace_dir":   targetDir,
		"work_item":       updated,
	}, nil
}

// ReleaseTakeover automatically reads recent Orca discussion via `orca agent read`,
// saves it into `handoff_return_note`, and clears `taken_over` via ForceReleaseTakeover.
func (r *Router) ReleaseTakeover(ctx context.Context, workID string) (map[string]any, error) {
	lock := r.workLock(workID)
	lock.Lock()
	defer lock.Unlock()

	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return nil, fmt.Errorf("未找到事项 %s", workID)
	}
	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}
	orcaSID, _ := rc["takeover_orca_session_id"].(string)
	pulled := ""
	if orcaSID != "" {
		pulled = r.orca.ReadSessionSummary(ctx, orcaSID, 12)
	}
	if pulled != "" {
		nextSeq := extractNextTurnSeq(rc)
		rc["handoff_return_note"] = "【来自 Orca 接管期间的对话记录】\n" + pulled
		turns := extractTurns(rc)
		turns = append(turns, map[string]any{
			"seq":          float64(nextSeq),
			"sender_name":  "Owner",
			"trigger_text": "在 Orca 中接管处理并交回",
			"reply_text":   pulled,
			"ts":           float64(time.Now().Unix()),
		})
		if len(turns) > 60 {
			turns = turns[len(turns)-60:]
		}
		rc["turns"] = turns
		rc["turn_seq"] = float64(nextSeq)
	}
	delete(rc, "takeover_orca_session_id")
	delete(rc, "taken_over_at")

	st := "done"
	sum := "已由主人交回继续托管"
	if pulled != "" {
		sum = "已自动同步 Orca 讨论结论并交回继续托管"
	}
	updated, err := r.store.UpdateWorkItem(workID, store.WorkItemPatch{
		Status:               &st,
		Summary:              &sum,
		ForceReleaseTakeover: true,
		RawContext:           rc,
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"ok":               true,
		"work_id":          workID,
		"synced_from_orca": pulled != "",
		"work_item":        updated,
	}, nil
}

func resolveSessionModel(bot config.BotConfig, access string, rc map[string]any) (engine, model, effort string, fast bool) {
	if access == "write" {
		engine, model, effort, fast = bot.WriteAgent, bot.WriteModel, bot.WriteEffort, bot.WriteFast
	} else {
		engine, model, effort, fast = bot.ReadAgent, bot.ReadModel, bot.ReadEffort, bot.ReadFast
	}
	if ovr, ok := rc["session_override"].(map[string]any); ok {
		if e, _ := ovr["engine"].(string); e != "" {
			newEng := config.NormalizeEngine(e, engine)
			if newEng != engine {
				model = config.DefaultModelForEngine(newEng)
			}
			engine = newEng
		}
		if m, _ := ovr["model"].(string); m != "" {
			model = m
		}
		if ef, _ := ovr["effort"].(string); ef != "" {
			effort = ef
		}
	}
	if model == "" {
		model = config.DefaultModelForEngine(engine)
	}
	return engine, model, effort, fast
}

func extractNextTurnSeq(rc map[string]any) int {
	cur := 0
	if n, ok := rc["turn_seq"].(float64); ok && int(n) > cur {
		cur = int(n)
	}
	for i, t := range extractTurns(rc) {
		seq := i + 1
		if s, ok := t["seq"].(float64); ok && int(s) > 0 {
			seq = int(s)
		}
		if seq > cur {
			cur = seq
		}
	}
	return cur + 1
}

func truncateRunes(s string, maxLen int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= maxLen {
		return string(r)
	}
	return string(r[:maxLen]) + "…"
}

// appendCasualTurnToWorkItem records an interleaved casual exchange into the active WorkItem's
// turn log without mutating the WorkItem's status, access, summary, or engine, so subsequent
// read/write turns receive seamless incremental context.
func (r *Router) appendCasualTurnToWorkItem(workID, senderName, cleanText, replyText, engine string) {
	if strings.TrimSpace(workID) == "" || strings.TrimSpace(replyText) == "" {
		return
	}
	lock := r.workLock(workID)
	lock.Lock()
	defer lock.Unlock()

	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil || item.TakenOver || item.Status == "closed" {
		return
	}
	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}
	nextSeq := extractNextTurnSeq(rc)
	turns := extractTurns(rc)
	turns = append(turns, map[string]any{
		"seq":          float64(nextSeq),
		"sender_name":  senderName,
		"trigger_text": cleanText,
		"reply_text":   replyText,
		"engine":       engine,
		"access":       "casual",
		"ts":           float64(time.Now().Unix()),
	})
	if len(turns) > 60 {
		turns = turns[len(turns)-60:]
	}
	rc["turns"] = turns
	rc["turn_seq"] = float64(nextSeq)
	_, _ = r.store.UpdateWorkItem(workID, store.WorkItemPatch{
		RawContext: rc,
	})
}

func resolveDeltaPrefix(rc map[string]any, eng string, hasLiveSession bool) string {
	turns := extractTurns(rc)
	lastSyncedSeq := 0
	if hasLiveSession {
		if es, ok := rc["engine_sessions"].(map[string]any); ok {
			if entry, ok := es[eng].(map[string]any); ok {
				if n, ok := entry["last_turn_seq"].(float64); ok {
					lastSyncedSeq = int(n)
				} else if n, ok := entry["last_turn_count"].(float64); ok {
					lastSyncedSeq = int(n)
				}
			}
		}
	}
	var pending []map[string]any
	for i, t := range turns {
		seq := i + 1
		if s, ok := t["seq"].(float64); ok && int(s) > 0 {
			seq = int(s)
		}
		if seq > lastSyncedSeq {
			pending = append(pending, t)
		}
	}
	if len(pending) > 8 {
		pending = pending[len(pending)-8:]
	}
	var parts []string
	if len(pending) > 0 {
		const maxDeltaTotalRunes = 12000
		// Keep newest turns with high fidelity (up to 4000 runes for reply) so read->write
		// and cross-model handoffs preserve file paths, root causes, and implementation plans.
		var kept []string
		used := 0
		for i := len(pending) - 1; i >= 0; i-- {
			t := pending[i]
			q, _ := t["trigger_text"].(string)
			a, _ := t["reply_text"].(string)
			sender, _ := t["sender_name"].(string)
			if strings.TrimSpace(sender) == "" {
				sender = "用户"
			}
			turnAccess, _ := t["access"].(string)
			modeLabel := map[string]string{
				"read":   "只读排查",
				"write":  "写入修改",
				"casual": "闲聊",
			}[turnAccess]
			header := sender
			if modeLabel != "" {
				header = sender + " · " + modeLabel
			}
			qCap, aCap := 500, 1500
			if len(pending)-1-i < 2 {
				qCap, aCap = 1000, 4000
			}
			entry := fmt.Sprintf("- [%s] 提问：%s\n  回复：%s", header, truncateRunes(q, qCap), truncateRunes(a, aCap))
			entryRunes := len([]rune(entry)) + 1
			if used > 0 && used+entryRunes > maxDeltaTotalRunes {
				break
			}
			kept = append(kept, entry)
			used += entryRunes
		}
		for i, j := 0, len(kept)-1; i < j; i, j = i+1, j-1 {
			kept[i], kept[j] = kept[j], kept[i]
		}
		parts = append(parts, "【前置对话同步】\n"+strings.Join(kept, "\n"))
	}
	if handoff, ok := rc["handoff_return_note"].(string); ok && strings.TrimSpace(handoff) != "" {
		parts = append(parts, truncateRunes(handoff, 4000))
	}
	return strings.Join(parts, "\n\n")
}

func buildWorkPrompt(botName, access, approvalID string, isOwner bool, cleanText, quotedText, chatContext string, attachments []feishu.Attachment, senderName, deltaPrefix string) string {
	var sb strings.Builder
	if name := strings.TrimSpace(botName); name != "" {
		sb.WriteString(fmt.Sprintf("【当前机器人身份】你现在正以助手「%s」的身份在聊天中回复，请始终以「%s」自称，不要自称底层模型或 CLI 工具名称（如 Antigravity / Codex / Claude）。\n\n", name, name))
	}
	if isOwner {
		sb.WriteString("【宿主能力】你运行在 bot-hub 宿主中（当前会话已注入 BOT_HUB_BOT_ID / BOT_HUB_CHAT_ID / BOT_HUB_CHAT_TYPE）。当用户要求创建、修改、查询、试跑或删除定时任务、周期巡检或定时提醒时，必须优先使用内置命令 `bot-hub cron`（运行 `bot-hub cron --help` 查看完整参数；条件提醒无新增时输出 `[NO_NOTIFY]` 即可静默不推送），禁止私自创建 macOS launchd / crontab。\n\n")
	}
	if access != "write" {
		sb.WriteString("【当前为只读排查模式】仅允许读取代码、分析逻辑与执行只读排查命令；严禁新建、修改或删除工作区文件，严禁执行 git commit/push 或任何写入变更。\n\n")
	} else if strings.TrimSpace(approvalID) != "" {
		sb.WriteString(fmt.Sprintf("【写入审批已通过】本写入请求已由主人通过审批单 %s 正式批准，请直接在工作区按要求执行并回复结果，无需再要求二次确认授权。\n\n", strings.TrimSpace(approvalID)))
	}
	if deltaPrefix != "" {
		sb.WriteString(deltaPrefix)
		if access == "write" {
			sb.WriteString("\n（以上前置对话可能包含前序只读排查阶段已定位的文件、根因与方案，请直接承接并快速核验后执行修改，避免重复大范围摸排。）")
		}
		sb.WriteString("\n\n")
	}
	if strings.TrimSpace(chatContext) != "" {
		sb.WriteString(strings.TrimSpace(chatContext))
		sb.WriteString("\n\n")
	}
	if strings.TrimSpace(quotedText) != "" {
		sb.WriteString("【被引用消息】\n")
		sb.WriteString(strings.TrimSpace(quotedText))
		sb.WriteString("\n\n")
	}
	if attBlock := im.FormatAttachmentsPrompt(attachments); attBlock != "" {
		sb.WriteString(attBlock)
		sb.WriteString("\n\n")
	}
	sb.WriteString(fmt.Sprintf("来自 %s 的请求：\n%s", senderName, cleanText))
	return sb.String()
}

func buildFastTakeoverPrompt(item *store.WorkItem, workRoot string) string {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("请接管继续处理事项 `%s`：%s\n\n### 事项上下文\n", item.WorkID, item.Title))
	sb.WriteString(fmt.Sprintf("- **来源会话**：%s\n", item.SourceChatName))
	if workRoot != "" {
		sb.WriteString(fmt.Sprintf("- **工作区目录**：`%s`\n", workRoot))
	}
	turns := extractTurns(item.RawContext)
	if len(turns) > 0 {
		sb.WriteString("\n### 历史对话与已有结论\n")
		start := 0
		if len(turns) > 8 {
			start = len(turns) - 8
		}
		for i, t := range turns[start:] {
			q, _ := t["trigger_text"].(string)
			a, _ := t["reply_text"].(string)
			sb.WriteString(fmt.Sprintf("**第 %d 轮提问**：%s\n**回复结论**：%s\n\n", i+1, q, a))
		}
	}
	sb.WriteString("【仅本轮确认】无需调用工具或读取文件，请用 1–2 句话简短确认已收到上述背景，随后等待我的下一步指令。")
	return sb.String()
}

func extractTurns(rc map[string]any) []map[string]any {
	if rc == nil {
		return nil
	}
	raw, ok := rc["turns"].([]any)
	if !ok {
		if direct, ok2 := rc["turns"].([]map[string]any); ok2 {
			return direct
		}
		return nil
	}
	out := make([]map[string]any, 0, len(raw))
	for _, it := range raw {
		if m, ok := it.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}
