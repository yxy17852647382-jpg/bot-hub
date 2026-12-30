package router

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/agent"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/agent-bridge/bot-hub/internal/store"
	"github.com/agent-bridge/bot-hub/internal/takeover"
)

func workScopePrefix(chatID, workID string) string {
	return "chat:" + chatID + ":work:" + workID + ":"
}

func (r *Router) closeWorkScopes(botID, chatID, workID string) {
	if botID == "" || chatID == "" || workID == "" {
		return
	}
	_ = r.store.Sessions.Invalidate("", workID)
	r.exec.CloseScopePrefix(botID, workScopePrefix(chatID, workID))
}

// 审批只能恢复原请求。重新读取数据库里的批准单，执行者仍是原申请人。
func (r *Router) validApproval(id string, bot config.BotConfig, msg im.IncomingMessage, item *store.WorkItem, first bool) bool {
	a, err := r.store.GetApproval(id)
	if err != nil || a == nil || a.Status != "approved" || a.ActionType != "work_write" ||
		a.BotID != msg.BotID || a.ChatID != msg.ChatID || a.RequesterOpenID != msg.SenderOpenID ||
		a.TriggerMessageID != msg.MessageID || a.Payload["approved_app"] != bot.AppID || a.Payload["approved_owner"] != bot.OwnerOpenID ||
		(a.Payload["deliver_files"] == true) != msg.DeliverFiles || a.Payload["work_target"] != msg.WorkTarget || a.Payload["approved_root"] != bot.WorkspaceRoot || a.Payload["clean_text"] != msg.Text || a.Payload["conversation_id"] != msg.ConversationID || (a.ExpiresAt > 0 && a.ExpiresAt <= float64(time.Now().Unix())) {
		return false
	}
	bound, _ := a.Payload["existing_work_id"].(string)
	if first {
		return bound == "" && item.WorkID == store.WriteWorkID(id)
	}
	version, ok := a.Payload["existing_work_updated_at"].(float64)
	return ok && bound == item.WorkID && a.WorkID == item.WorkID && version == item.UpdatedAt
}

func (r *Router) executeWorkTurn(
	ctx context.Context,
	turn *activeTurn,
	bot config.BotConfig,
	client im.Client,
	msg im.IncomingMessage,
	cleanText, quotedText, chatContext string,
	attachments []im.Attachment,
	senderName, chatName string,
	isOwner bool,
	access string,
	title string,
	existing *store.WorkItem,
	routeNote string,
	approvalID string,
) {
	t0 := time.Now()
	if access != "write" && access != "read" {
		return
	}

	if turn == nil {
		var measure func()
		ctx, measure = r.store.Sessions.Measure(ctx, msg.ConversationID, time.Now())
		defer measure()
		var finish func()
		ctx, turn, finish = r.beginTurn(ctx, msg)
		defer finish()
		if existing != nil {
			r.bindWork(turn, existing.WorkID)
		}
		if ok, _ := r.waitTurnWithState(ctx, turn); !ok {
			r.store.CancelPendingWrite(approvalID)
			return
		}
	}
	if ctx.Err() != nil {
		r.store.CancelPendingWrite(approvalID)
		return
	}

	var targetWorkID string
	var createdNew bool
	if existing != nil {
		targetWorkID = existing.WorkID
	} else {
		threadKey := conversationThread(msg)
		if threadKey == "" {
			threadKey = msg.MessageID
		}
		eng := bot.ReadAgent
		if access == "write" {
			eng = bot.WriteAgent
		}
		if approvalID != "" {
			targetWorkID = store.WriteWorkID(approvalID)
		}
		created, err := r.store.CreateWorkItem(store.WorkItem{
			WorkID:          targetWorkID,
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
			r.store.CancelPendingWrite(approvalID)
			return
		}
		targetWorkID = created.WorkID
		createdNew = true
	}

	r.bindWork(turn, targetWorkID)
	lock := r.workLock(targetWorkID)
	lock.Lock()
	defer lock.Unlock()

	abortLocked := func() {
		if createdNew {
			closed := "closed"
			_, _ = r.store.UpdateWorkItem(targetWorkID, store.WorkItemPatch{Status: &closed})
		}
		r.store.CancelPendingWrite(approvalID)
	}

	turnTimeout := r.workTimeout()
	turnCtx, turnCancel := context.WithTimeout(ctx, turnTimeout)
	defer turnCancel()

	item, err := r.store.GetWorkItem(targetWorkID)
	if err != nil || item == nil || item.TakenOver || item.Status == "closed" || item.BotID != bot.BotID || item.SourceChatID != msg.ChatID ||
		item.RequesterOpenID != msg.SenderOpenID || msg.SenderOpenID == "" || r.isRecalled(msg.MessageID) || turnCtx.Err() != nil {
		abortLocked()
		return
	}
	current, ok := r.cfg.BotByID(bot.BotID)
	if !ok || !current.IsEnabled() || current.Platform != bot.Platform || current.AppID != bot.AppID || current.OwnerOpenID != bot.OwnerOpenID ||
		current.WorkspaceRoot != bot.WorkspaceRoot || (access == "read" && !current.EnableRead) ||
		(isOwner && current.OwnerOpenID != msg.SenderOpenID) {
		abortLocked()
		return
	}
	bot = r.withModels(current, botScope(current, msg), msg.ConversationID)
	if access == "write" {
		allowed := isOwner
		if approvalID != "" {
			allowed = r.validApproval(approvalID, bot, msg, item, createdNew)
		}
		if !bot.EnableWrite || !allowed || (existing != nil && item.UpdatedAt != existing.UpdatedAt) {
			abortLocked()
			return
		}
	}

	if msg.ConversationID == "" || r.BindConversation(turnCtx, bot, msg, item) != nil {
		abortLocked()
		return
	}
	if approvalID == "" {
		phase := "running"
		if access == "write" {
			phase = "writing"
		}
		if !r.stage(msg, item.WorkID, phase) {
			abortLocked()
			return
		}
	}
	recordID := approvalID
	if recordID == "" {
		recordID = store.NewRecordID()
	}
	thread := conversationThread(msg)
	if msg.ChatType != "p2p" && thread == "" {
		thread = item.SourceThreadKey
	}
	// 保持实际发送人原始身份，非本人获批执行同样不得提升为 isOwner=true。
	record := store.MessageRecord{
		RecordID: recordID, CreatedAt: messageTime(msg), BotID: bot.BotID,
		ChatID: msg.ChatID, ChatType: msg.ChatType, ChatName: chatName,
		SenderOpenID: msg.SenderOpenID, SenderName: senderName, IsOwner: isOwner,
		TriggerMessageID: msg.MessageID, TriggerText: r.RedactReviewText(cleanText), ThreadKey: thread,
		Route: access, WorkID: item.WorkID, ApprovalID: approvalID,
		Status: "running", Backend: "local",
	}
	if err := r.saveTurn(record, attachments); err != nil {
		failed := "failed"
		summary := "保存本轮请求失败，未执行操作"
		_, _ = r.store.UpdateWorkItem(item.WorkID, store.WorkItemPatch{Status: &failed, Summary: &summary})
		return
	}
	if existing != nil {
		running := "running"
		_, _ = r.store.UpdateWorkItem(item.WorkID, store.WorkItemPatch{Status: &running})
	}

	nextAccess := item.Access
	if item.Access != "write" || isOwner || !bot.EnableWrite || access == "write" {
		nextAccess = access
	}
	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}

	in := agent.Input{
		Main: &agent.MainSession{Store: r.store.Sessions, Scope: botScope(bot, msg), ID: msg.ConversationID, MessageID: msg.MessageID},
		Text: cleanText, ChatID: msg.ChatID, ChatName: chatName, SenderID: msg.SenderOpenID, SenderName: senderName,
		IsOwner: isOwner, SenderIsBot: im.IsBotSender(msg.SenderType, msg.SenderOpenID), IsP2P: msg.ChatType == "p2p",
		IsMentioned: isBotMentioned(msg, bot), GroupRole: bot.GroupFor(msg.ChatID).Role,
		RecentContext: chatContext, QuotedText: quotedText, Attachments: attachments, ActiveWorkTitle: item.Title, ActiveWorkID: item.WorkID,
	}
	var output *os.Root
	if msg.DeliverFiles {
		if dir, e := os.MkdirTemp(r.cfg.RuntimeDir(), "delivery-"); e == nil {
			defer os.RemoveAll(dir)
			if output, e = os.OpenRoot(dir); e == nil {
				defer output.Close()
				in.OutputDir = dir
			}
		}
	}
	work := r.newWork(bot, msg, in, access, approvalID, item)
	work.turn = turn
	// 只读分工在原话题发出后，受托人由自己的服务处理。等待期间不持有本机会话或并发名额。
	var group *store.GroupWork
	if len(msg.Assignments) > 0 {
		group, err = r.requestGroup(turnCtx, bot, msg, record)
		if err != nil {
			log.Printf("群内派单未确认，未重发：%v", err)
			r.store.CancelGroupWork(item.WorkID, "派单未确认，未重复发送")
			record.Status, record.Note = "failed", "派单未确认，未重复发送"
			_ = r.saveTurn(record, attachments)
			failed := "failed"
			summary := "协作派单未确认，请核对原话题"
			_, _ = r.store.UpdateWorkItem(item.WorkID, store.WorkItemPatch{Status: &failed, Summary: &summary})
			return
		}
		if msg.WorkTarget == "" {
			r.scheduleGroup(group)
			return
		}
		work.in.Text = "仅核对分给自己的部分，不代发消息。" + msg.WorkTarget
	}
	res, workNote := r.dispatch(turnCtx, bot, work)
	if group != nil {
		if r.baseCtx.Err() != nil {
			return
		}
		if turnCtx.Err() == context.Canceled || r.isRecalled(msg.MessageID) {
			r.store.CancelGroupWork(item.WorkID, "原协作已取消")
			return
		}
		group.Own = "本地复核未完成，需核实。"
		if res.OK {
			group.Own = truncateRunes(r.RedactReviewText(res.ReplyText), 3000)
		}
		if err := r.store.SaveGroupWork(group); err != nil {
			log.Printf("记录本方复核结果失败：%v", err)
		}
		r.scheduleGroup(group)
		return
	}

	replyText := strings.TrimSpace(res.ReplyText)
	execStatus := "done"
	commitExtra := ""
	if turnCtx.Err() == context.DeadlineExceeded {
		execStatus = "failed"
		replyText = "本轮超时，未能确认最终结果。"
		commitExtra = "本轮超时，执行结果待核实"
	} else if turnCtx.Err() == context.Canceled || r.isRecalled(msg.MessageID) {
		execStatus = "cancelled"
		replyText = "任务已手动停止。"
		commitExtra = "本轮已停止"
	} else if !res.OK {
		execStatus = "failed"
		commitExtra = strings.TrimSpace(res.ErrorText)
		if replyText == "" {
			replyText = "执行遇到异常：" + res.ErrorText
		}
	}

	if msg.DeliverFiles {
		replyText = withoutDeliveryPath(replyText, in.OutputDir)
		commitExtra = withoutDeliveryPath(commitExtra, in.OutputDir)
	}
	if execStatus != "done" {
		r.closeWorkScopes(bot.BotID, item.SourceChatID, item.WorkID)
	} else if access == "write" {
		// 仅保留已核验的绑定，写进程及权限不跨轮次存活。
		r.exec.CloseScopePrefix(bot.BotID, workScopePrefix(item.SourceChatID, item.WorkID))
	}
	if execStatus == "done" {
		record.CompletedAt = float64(time.Now().UnixNano()) / 1e9
		delete(rc, "handoff_return_note")
	}
	sum := truncateRunes(replyText, 200)
	sessID := res.SessionID
	if sessID == "" {
		sessID = item.SessionID
	}
	backend := item.Backend
	if backend == "" {
		backend = "local"
	}
	workModelLabel := formatModelLabel(work.base.Engine, work.base.Model, work.base.Effort, work.base.Fast)
	if workNote != "" {
		routeNote += " · " + workNote
	}

	record.Status = execStatus
	record.ReplyText = replyText
	record.Note = formatExecutionNote(access, workModelLabel, routeNote, commitExtra)
	record.ModelLabel = workModelLabel
	record.Backend = backend
	record.SessionID = sessID
	record.DurationMs = time.Since(t0).Milliseconds()

	// 先在单一事务内提交工作结果与事项状态；提交失败阻断外发。
	record.MainConversation = msg.ConversationID
	record.MemoryEntry = session.Entry{MessageID: msg.MessageID, WorkID: item.WorkID, Request: record.TriggerText, Reply: r.RedactReviewText(replyText), Decision: msg.MemoryDecision, CreatedAt: record.CreatedAt}
	if err := r.store.CommitWorkExecution(record, store.WorkItem{
		Status:     execStatus,
		Access:     nextAccess,
		Summary:    sum,
		SessionID:  sessID,
		Engine:     work.base.Engine,
		RawContext: rc,
	}); err != nil {
		r.closeWorkScopes(bot.BotID, item.SourceChatID, item.WorkID)
		log.Printf("保存事项 %s 的执行结果失败，未发送，需核对实际状态：%v", item.WorkID, err)
		return
	}

	if execStatus == "cancelled" || ctx.Err() != nil || r.isRecalled(msg.MessageID) {
		return
	}

	if approvalID == "" && !r.stage(msg, item.WorkID, "delivering") {
		return
	}

	// 已提交的工作仅单次尝试送达并独立更新送达状态，不重跑工作、不改动事项 updated_at 版本。
	defer session.Track(ctx, "send")()
	if execStatus == "done" && msg.DeliverFiles {
		note, ok := r.deliverFiles(ctx, bot, client, msg, output)
		if note == "" {
			// 未生成成品时，保留模型向用户提出的澄清问题。
			note = "未生成可回传的文件。"
			replyText = strings.TrimSpace(replyText + "\n" + note)
		} else if !ok || replyText == "" {
			replyText = note
		}
		routeNote += " · " + note
		if !ok {
			record.Status = "failed"
			if access == "write" {
				replyText += " 请先确认写入结果，勿重复执行。"
			}
		}
		record.ReplyText = replyText
		record.MemoryEntry.Reply = r.RedactReviewText(replyText)
		if ctx.Err() != nil || r.isRecalled(msg.MessageID) {
			return
		}
	}
	sentMID, sendErr := r.replyHelper(ctx, client, msg, replyText, msg.ChatType != "p2p")
	record.SentMessageID, record.RepliedAt = sentMID, deliveryTime(sendErr)
	if sendErr != nil && execStatus == "done" {
		record.Status = "failed"
		commitExtra = "执行已完成，但回复发送失败"
		if access == "write" {
			commitExtra = "写入已完成，但回复发送失败，请勿重复执行"
		}
	}
	record.Note = formatExecutionNote(access, workModelLabel, routeNote, commitExtra)
	if err := r.store.UpdateWorkTurnDelivery(record); err != nil {
		log.Printf("事项 %s 投递状态未确认，不重跑工作：%v", item.WorkID, err)
	}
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
		"access":     item.Access,
		"engine":     eng,
		"model":      mdl,
		"effort":     effort,
		"updated_at": float64(time.Now().Unix()),
	}
	r.closeWorkScopes(item.BotID, item.SourceChatID, item.WorkID)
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
	return r.buildFastTakeoverPrompt(item, workRoot), workRoot, nil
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
	if item.Status == "closed" {
		return nil, fmt.Errorf("话题已关闭，无法接管")
	}
	if groups, e := r.store.GroupWorks("", "", workID); e != nil || len(groups) > 0 {
		return nil, fmt.Errorf("请先停止等待群内协作结果，再接管该工作")
	}
	bot, ok := r.cfg.BotByID(item.BotID)
	if !ok {
		return nil, fmt.Errorf("事项关联的机器人 %q 已不存在", item.BotID)
	}
	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}
	if existingSID, _ := rc["takeover_orca_session_id"].(string); item.TakenOver && strings.TrimSpace(existingSID) != "" {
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

	r.closeWorkScopes(item.BotID, item.SourceChatID, item.WorkID)

	effEng, effMdl, effEff, _ := resolveSessionModel(bot, item.Access, rc)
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
	orcaSID, err := r.orca.LaunchChat(ctx, takeover.LaunchParams{
		WorktreeDir: targetDir,
		Engine:      effEng,
		Model:       effMdl,
		Effort:      effEff,
		Title:       fmt.Sprintf("[接管·%s] %s", item.WorkID, item.Title),
		Prompt:      r.buildFastTakeoverPrompt(item, targetDir),
		Focus:       true,
	})
	if err != nil {
		return nil, err
	}

	rc["takeover_orca_session_id"] = orcaSID
	rc["taken_over_at"] = float64(time.Now().Unix())
	taken := true
	st := "taken_over"
	updated, err := r.store.UpdateWorkItem(workID, store.WorkItemPatch{
		Status:     &st,
		TakenOver:  &taken,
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

// 后台和交回前共用同一同步路径。每个事项在工作锁内复核当前关联，不读取其他个人会话。
func (r *Router) syncOrca(ctx context.Context, item *store.WorkItem) (bool, error) {
	id, _ := item.RawContext["takeover_orca_session_id"].(string)
	if !item.TakenOver || id == "" || !r.OrcaAvailable() {
		return false, fmt.Errorf("未找到可读的 Orca 接管会话")
	}
	page, err := r.orca.ReadSession(ctx, id)
	if err != nil {
		return false, err
	}
	for i, text := range page.Lines {
		page.Lines[i] = r.RedactReviewText(text)
	}
	return page.Working, r.store.AppendHandoff(item.WorkID, id, page.Lines, page.Limited, page.Shortened)
}

func (r *Router) SyncTakeovers(ctx context.Context) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		ids, err := r.store.ActiveTakeovers()
		if err != nil {
			log.Printf("无法读取接管列表：%v", err)
		}
		for _, id := range ids {
			if ctx.Err() != nil {
				return
			}
			lock := r.workLock(id)
			if !lock.TryLock() {
				continue
			}
			if item, err := r.store.GetWorkItem(id); err == nil && item != nil && item.TakenOver {
				if _, e := r.syncOrca(ctx, item); e != nil && ctx.Err() == nil {
					log.Printf("同步接管事项 %s 失败：%v", id, e)
				}
			}
			lock.Unlock()
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (r *Router) ReleaseTakeover(ctx context.Context, workID string) (map[string]any, error) {
	lock := r.workLock(workID)
	lock.Lock()
	defer lock.Unlock()

	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return nil, fmt.Errorf("未找到事项 %s", workID)
	}
	if item.Status == "closed" {
		return nil, fmt.Errorf("话题已关闭，无法交回托管")
	}
	if !item.TakenOver {
		return nil, fmt.Errorf("事项未由 Orca 接管")
	}

	r.closeWorkScopes(item.BotID, item.SourceChatID, item.WorkID)

	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}
	orcaSID, _ := rc["takeover_orca_session_id"].(string)
	working, err := r.syncOrca(ctx, item)
	if err != nil {
		return nil, fmt.Errorf("仍由 Orca 接管，%w", err)
	}
	if working {
		return nil, fmt.Errorf("Orca 仍在处理或等待确认，暂未交回")
	}
	pulled, partial, err := r.store.HandoffNote(workID, orcaSID)
	if err != nil {
		return nil, err
	}
	rc["handoff_return_note"] = pulled
	delete(rc, "takeover_orca_session_id")
	delete(rc, "taken_over_at")

	st := "done"
	sum := "已同步 Orca 处理记录，交回机器人"
	if partial {
		sum = "已交回机器人，Orca 记录有缺口或截断，请核实"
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
		"synced_from_orca": true,
		"sync_partial":     partial,
		"work_item":        updated,
	}, nil
}

func resolveSessionModel(bot config.BotConfig, access string, rc map[string]any) (engine, model, effort string, fast bool) {
	if access == "write" {
		engine, model, effort, fast = bot.WriteAgent, bot.WriteModel, bot.WriteEffort, bot.WriteFast
	} else {
		engine, model, effort, fast = bot.ReadAgent, bot.ReadModel, bot.ReadEffort, bot.ReadFast
	}
	if ovr, ok := rc["session_override"].(map[string]any); ok && ovr["access"] == access {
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

func truncateRunes(s string, maxLen int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= maxLen {
		return string(r)
	}
	return string(r[:maxLen]) + "…"
}

func (r *Router) buildFastTakeoverPrompt(item *store.WorkItem, workRoot string) string {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("请接管继续处理事项 `%s`：%s\n\n### 事项上下文\n", item.WorkID, item.Title))
	sb.WriteString(fmt.Sprintf("- **来源会话**：%s\n", item.SourceChatName))
	if workRoot != "" {
		sb.WriteString(fmt.Sprintf("- **工作区目录**：`%s`\n", workRoot))
	}
	if history := r.handoffHistory(item); history != "" {
		sb.WriteString("\n### 历史对话与已有结论\n" + history + "\n")
	}
	if h, _ := item.RawContext["handoff_return_note"].(string); h != "" {
		sb.WriteString("\n" + h + "\n")
	}
	sb.WriteString("【仅本轮确认】无需调用工具或读取文件，请用 1–2 句话简短确认已收到上述背景，随后等待我的下一步指令。")
	return sb.String()
}

func (r *Router) recordTakenOver(bot config.BotConfig, msg im.IncomingMessage, in agent.Input, cleanText string, attachments []im.Attachment, existing *store.WorkItem) {
	existingRoute := "read"
	if existing.Access == "write" {
		existingRoute = "write"
	}
	_ = r.saveTurn(store.MessageRecord{
		BotID:            bot.BotID,
		ChatID:           msg.ChatID,
		ChatName:         in.ChatName,
		ChatType:         msg.ChatType,
		SenderOpenID:     msg.SenderOpenID,
		SenderName:       in.SenderName,
		IsOwner:          in.IsOwner,
		TriggerMessageID: msg.MessageID,
		TriggerText:      r.RedactReviewText(cleanText),
		Route:            existingRoute,
		CreatedAt:        messageTime(msg),
		ThreadKey:        conversationThread(msg),
		Status:           "taken_over",
		Backend:          "orca",
		WorkID:           existing.WorkID,
		Note:             formatExecutionNote(existingRoute, "", "事项已转 Orca 接管，暂停群内自动回复", ""),
	}, attachments)
}
