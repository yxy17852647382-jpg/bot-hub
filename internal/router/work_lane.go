package router

import (
	"context"
	"log"
	"os"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/agent"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/agent-bridge/bot-hub/internal/store"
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

	// 等待时仍是未开始的入站请求，拿到名额后再创建事项和标记执行。
	// 只派单并等待其他机器人时不占本地执行名额。
	var release func()
	if len(msg.Assignments) == 0 || msg.WorkTarget != "" {
		var err error
		release, err = r.exec.Slots.Acquire(ctx, access, "")
		if err != nil {
			if err == session.ErrQueueFull && !im.IsBotSender(msg.SenderType, msg.SenderOpenID) && (msg.ChatType == "p2p" || isBotMentioned(msg, bot)) {
				_, _ = r.replyHelper(ctx, client, msg, err.Error(), msg.ChatType != "p2p")
			}
			r.store.CancelPendingWrite(approvalID)
			return
		}
		defer func() {
			if release != nil {
				release()
			}
		}()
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

	item, err := r.store.GetWorkItem(targetWorkID)
	if err != nil || item == nil || item.TakenOver || item.Status == "closed" || item.BotID != bot.BotID || item.SourceChatID != msg.ChatID ||
		(!createdNew && !r.scopedWork(msg, item)) || msg.SenderOpenID == "" || r.isRecalled(msg.MessageID) || ctx.Err() != nil {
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
	if !r.cfg.PolicySnapshot().Enabled || r.groupGate(current, msg, current.GroupFor(msg.ChatID).Role) != "" ||
		(existing != nil && item.ProjectPath != "" && item.ProjectPath != current.WorkspaceRoot) {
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

	if msg.ConversationID == "" || r.BindConversation(ctx, bot, msg, item) != nil {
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
	// 只读分工在原话题发出后，受托人由自己的服务处理。等待期间不持有本机会话或并发名额。
	var group *store.GroupWork
	if len(msg.Assignments) > 0 {
		group, err = r.requestGroup(ctx, bot, msg, record)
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
	var binding session.Binding
	work.binding = &binding
	res, workNote := r.dispatch(ctx, bot, work)
	release()
	release = nil
	if group != nil {
		if r.baseCtx.Err() != nil {
			return
		}
		if ctx.Err() == context.Canceled || r.isRecalled(msg.MessageID) {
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
	if res.TimedOut || ctx.Err() == context.DeadlineExceeded {
		execStatus = "failed"
		replyText = "读取排查超时，本轮未完成。"
		if access == "write" {
			replyText = "本轮写入超时，请先核实实际修改结果，勿重复操作。"
		}
		commitExtra = "本轮超时，执行结果待核实"
	} else if ctx.Err() == context.Canceled || r.isRecalled(msg.MessageID) {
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

	record.WorkResult = r.RedactReviewText(withoutDeliveryPath(res.Outcome, in.OutputDir))
	if record.WorkResult == "" {
		record.WorkResult = r.RedactReviewText(replyText)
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
	if _, permitted := r.canDeliver(bot, client, msg); !permitted {
		return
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
		return
	}
	if binding.NativeID != "" && record.Status == "done" && ctx.Err() == nil && !r.isRecalled(msg.MessageID) {
		if err := r.store.Sessions.SaveBinding(binding); err != nil {
			log.Printf("保存原生绑定失败：%v", err)
		}
	}
	if record.Status == "done" && approvalID == "" {
		r.deliverMeme(ctx, bot, client, msg, work.base, replyText, res.MemeSearch)
	}
}

func truncateRunes(s string, maxLen int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= maxLen {
		return string(r)
	}
	return string(r[:maxLen]) + "…"
}
