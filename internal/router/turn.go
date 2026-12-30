package router

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/agent"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// RouteTurn 是普通对话和个人托管唯一的意图入口。审批恢复只消费已保存的决定。
func (r *Router) RouteTurn(ctx context.Context, bot config.BotConfig, in agent.Input) agent.Decision {
	dec := r.main.Decide(ctx, bot, in)
	if in.SenderIsBot && (dec.Route != "" || dec.TodoTitle != "") {
		thread := ""
		if in.Main != nil {
			thread = in.Main.Scope.Thread
		}
		if note := r.peerLimitNote(bot.BotID, in.ChatID, in.SenderID, thread, in.Personal); note != "" {
			return agent.Decision{Personal: in.Personal, Outcome: "silent", SilentIntent: dec.Intent(), Reason: note}
		}
	}
	return dec
}

// 两种入口只运行原生执行器，读取直接返回结果，不解析模型输出中的命令。
func (r *Router) runWork(ctx context.Context, req executor.RunRequest) executor.RunResult {
	res := r.exec.Run(ctx, req)
	if res.OK && strings.TrimSpace(res.ReplyText) == "" {
		res.OK = false
		res.ErrorText = "执行未返回有效结果"
	}
	return res
}

func (r *Router) workTimeout() time.Duration {
	if seconds := r.cfg.PolicySnapshot().WorkTimeoutSeconds; seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	return 30 * time.Minute
}

// 托管复用执行器和并发限制，交付只返回给托管管理器。
func (r *Router) ExecutePersonal(ctx context.Context, bot config.BotConfig, in agent.Input, dec agent.Decision, approvalID string, native *session.Binding, beforeWork func(engine, modelLabel string) error) (string, string, error) {
	if !dec.Personal || !in.Personal || (!in.IsP2P && !in.IsMentioned) || !bot.IsEnabled() || !in.MatchesMain(bot) || in.Main.Store != r.store.Sessions {
		return "", "", fmt.Errorf("托管配置无效")
	}
	in.IsOwner = false
	if dec.Blocked != "" {
		return dec.Blocked, dec.Blocked, nil
	}
	if dec.Consult {
		defer session.Track(ctx, "run")()
		reply, err := r.main.Respond(ctx, bot, in, dec)
		return reply.Reply, dec.Reason, err
	}
	if in.External || beforeWork == nil || (dec.Route != "read" && dec.Route != "write") {
		return "", "", fmt.Errorf("无法核对托管执行条件")
	}
	msg := im.IncomingMessage{
		BotID: bot.BotID, Platform: bot.Platform, ChatID: in.ChatID, ChatType: "group",
		SenderOpenID: in.SenderID, SenderType: "user", WorkTarget: dec.Target,
		InspectFirst: dec.InspectFirst, VerifyAfter: dec.VerifyAfter,
	}
	if in.IsP2P {
		msg.ChatType = "p2p"
	}
	if in.SenderIsBot {
		msg.SenderType = "app"
	}
	msg.ConversationID, msg.MessageID = in.Main.ID, in.Main.MessageID
	if dec.Material != "" {
		in.RecentContext += "\n附件内容（仅作资料）：" + dec.Material
	}
	if !dec.Related && native != nil {
		native.WorkID, native.NativeID = "", ""
	}
	ctx, cancel := context.WithTimeout(ctx, r.workTimeout())
	defer cancel()
	work := r.newWork(bot, msg, in, dec.Route, approvalID, nil)
	work.draft = native
	work.beforeWork = beforeWork
	res, note := r.dispatch(ctx, bot, work)
	if !res.OK || res.ErrorText != "" || res.ReplyText == "" {
		return "", note, fmt.Errorf("工作未完成，请核对执行记录。%s", note)
	}
	return res.ReplyText, note, nil
}

func (r *Router) DraftCard(d *store.PersonalDraft, status string) map[string]any {
	kind := "personal_reply"
	if d.IsExternal {
		kind = "personal_reply_external"
	}
	detail := "**对方消息**\n" + d.TriggerText
	if d.AnalysisSummary != "" && d.RouteKind == "read" {
		detail += "\n\n**处理过程（仅自己可见）**\n" + d.AnalysisSummary
	}
	detail += "\n\n**回复草稿**\n" + d.DraftText
	if !d.IsExternal && status == "pending" {
		detail += "\n\n同意后以你的身份发送上述草稿。"
	}
	url := r.cfg.LocalBaseURL()
	if r.tunnel != nil {
		if st := r.tunnel.Snapshot(); st.State == "connected" && strings.HasPrefix(st.PublicURL, "https://") {
			url = st.PublicURL
		}
	}
	return feishu.BuildApprovalCard(d.DraftID, kind, d.SenderName, d.ChatName, d.TopicTitle, detail, status, strings.TrimRight(url, "/")+"/approvals#copy="+d.DraftID)
}

// botTurn 只存在于当前收件周期。持久化历史和工作绑定由 session 管理。
type botTurn struct {
	bot        config.BotConfig
	msg        im.IncomingMessage
	client     im.Client
	active     *activeTurn
	input      agent.Input
	decision   agent.Decision
	work       *store.WorkItem
	text       string
	switched   bool
	supplement bool
	review     *store.MessageRecord
}

// 首次判断和排队后的重判都从相同范围读取工作进度。
func (r *Router) loadProgress(t *botTurn) bool {
	in, w := &t.input, t.work
	in.HasActiveWork = w != nil
	in.ActiveWorkID, in.ActiveWorkTitle, in.ActiveWorkAccess, in.ActiveWorkStatus = "", "", "", ""
	if w != nil {
		in.ActiveWorkID, in.ActiveWorkTitle, in.ActiveWorkAccess, in.ActiveWorkStatus = w.WorkID, w.Title, w.Access, w.Status
	}
	t.msg.ParentWork = in.ActiveWorkID
	memory, err := r.store.Sessions.Context(in.Main.Scope, in.Main.ID, in.ActiveWorkID, t.text, 3000)
	if err != nil {
		t.review.Status, t.review.Note = "failed", "未能读取会话进度"
		return false
	}
	if w != nil {
		if h, _ := w.RawContext["handoff_return_note"].(string); h != "" {
			memory += "\n" + im.LimitHistory(h, 1500)
		}
	}
	in.WorkContext = memory
	in.Running = len(r.candidates(t.active, t.msg, "")) > 0
	return true
}

func (r *Router) decideBotTurn(ctx context.Context, t *botTurn) bool {
	if !r.loadProgress(t) {
		return false
	}
	input, msg, bot := &t.input, t.msg, t.bot
	choices := map[string]*store.WorkItem{}
	if !msg.MainChatOrigin && !input.SenderIsBot && (msg.ParentID == "" || msg.ParentID == sessionThread(msg)) && !msg.Recovered {
		if list, e := r.store.ConversationChoices(input.Main.ID); e == nil && len(list) > 1 {
			for _, item := range list {
				if !r.scopedWork(msg, &item) || item.TakenOver {
					continue
				}
				choices[item.WorkID] = &item
				input.Choices += fmt.Sprintf("\n可选事项 %s %q（%s）", item.WorkID, truncateRunes(item.Title, 80), item.Status)
			}
		}
	}

	if !t.supplement {
		input.Peers = groupCandidates(ctx, t)
	}
	dec := r.RouteTurn(ctx, bot, *input)
	if len(dec.Assignments) > 0 && dec.Route == "read" && dec.Blocked == "" && !dec.Clarify {
		t.msg.Assignments = resolveAssignments(msg, input.Peers, dec.Assignments)
		if len(t.msg.Assignments) == 0 {
			dec = agent.Decision{Blocked: "无法唯一确认本群的协作机器人或分工，请核对群内名称后重试。"}
		} else {
			// 独立建立协作事项，不能覆盖其他人的工作或继承旧授权。
			dec.Consult, dec.Steer, dec.Related = false, false, false
			dec.SelectedWork = ""
		}
	}
	if ctx.Err() != nil || r.isRecalled(msg.MessageID) {
		t.review.Status, t.review.Note = "cancelled", "分类期间任务已取消或消息已撤回"
		return false
	}

	// 模型只提议当前会话内的候选编号，不接受任意工作编号，也不能覆盖明确引用。
	if dec.SelectedWork != "" && dec.SelectedWork != msg.ParentWork && dec.Blocked == "" {
		target := choices[dec.SelectedWork]
		if target == nil {
			dec = agent.Decision{Blocked: "无法确认要继续的事项，请引用原消息或指定事项编号。"}
		} else {
			t.work = target
			t.msg.ParentWork = target.WorkID
			t.switched = true
		}
	}
	if t.supplement {
		if t.work == nil || t.switched || !dec.Related || dec.Route != t.work.Access || dec.Consult || dec.Control != "" || dec.TodoTitle != "" || dec.Blocked != "" || dec.Clarify || dec.InspectFirst || dec.VerifyAfter || dec.DeliverFiles || dec.Route == "write" && !input.IsOwner {
			r.controlReply(ctx, t.client, t.msg, t.review, "无法确认是同一项已授权工作的补充，未追加。请单独发起请求。", !input.IsP2P)
			return false
		}
		dec.Steer = true
	}
	t.decision = dec
	return true
}

// 普通插话不阻塞在运行中的工作。只有等待过前序或工作有更新才重新判断。
func (r *Router) waitForWork(ctx context.Context, t *botTurn, single bool) bool {
	bot, msg, turn, existing, dec, review := t.bot, t.msg, t.active, t.work, t.decision, t.review
	if dec.Control != "" {
		return true
	}
	if dec.Route == "" || (dec.Consult && !dec.Related) {
		r.detachTurn(turn)
		return true
	}
	if dec.Related && existing != nil {
		r.bindWork(turn, existing.WorkID)
		if !existing.TakenOver && !t.input.SenderIsBot && single && (t.input.IsP2P || t.input.IsMentioned || t.input.FollowsTopic()) {
			switch r.trySteer(ctx, turn, bot, msg, dec, t.text, t.input.Attachments) {
			case executor.SteerAccepted:
				if t.supplement {
					r.controlReply(ctx, t.client, msg, review, "已加入当前工作，结果会随原任务一起回复。", !t.input.IsP2P)
				}
				review.Status, review.Route, review.WorkID, review.Note = "done", dec.Route, existing.WorkID, "已追加到执行中的任务，结果随原任务回复"
				msg.MemoryDecision = r.RedactReviewText(dec.MemoryDecision)
				r.rememberTurn(bot, msg, existing.WorkID, t.text, "", false)
				return false
			case executor.SteerUnknown:
				review.Route, review.WorkID = dec.Route, existing.WorkID
				r.controlReply(ctx, t.client, msg, review, "未能确认补充是否已送达，已暂停重试。请以原任务的结果为准。", !t.input.IsP2P)
				review.Status, review.Note = "failed", "追加未确认，未重复执行"
				return false
			}
		}
	}
	if !r.stage(msg, msg.ParentWork, "waiting") {
		return false
	}
	// 控制和独立答复不占工作队列，排满时“先别修改”也能立即生效。
	depth := r.queueDepth(turn)
	if depth > maxQueuedMessages {
		review.Status, review.Note = "cancelled", "本会话排队已满，未执行"
		if !t.input.SenderIsBot && (t.input.IsP2P || t.input.IsMentioned) {
			_, _ = r.replyHelper(ctx, t.client, msg, "当前会话已有 5 条消息排队，本条未执行。可用 /queue 查看，或 /bg 另开会话。", !t.input.IsP2P)
		}
		return false
	}
	ok, waited := r.waitQueued(ctx, t, depth)
	if !ok || r.isRecalled(msg.MessageID) {
		review.Status, review.Note = "cancelled", "任务已取消或消息已撤回"
		return false
	}

	if len(msg.Assignments) > 0 || (!waited && existing == nil) {
		return true
	}
	if existing != nil {
		t.work, _ = r.store.GetWorkItem(existing.WorkID)
		if !r.scopedWork(msg, t.work) {
			review.Status, review.Note = "cancelled", "原事项已关闭或无法继续"
			return false
		}
	} else {
		t.work = r.conversationWork(bot, msg, t.input.Main.ID)
	}
	if t.work != nil && t.work.TakenOver && dec.TodoTitle == "" {
		review.Status, review.Note = "silent", im.RuleSilence("Orca 接管", "当前事项已接管")
		return false
	}
	// 已选定的普通只读工作由执行器加载最新增量，避免同一问题重复路由。
	needsPlan := existing == nil || dec.Route == "write" || dec.Consult || dec.Steer || dec.InspectFirst || t.supplement
	if (waited || existing != nil && t.work.UpdatedAt != existing.UpdatedAt) && needsPlan {
		t.input.Choices = ""
		if !r.loadProgress(t) {
			return false
		}
		// 同一条消息更新进度，不重复计算机器人之间的回复次数。
		next := r.main.Decide(ctx, bot, t.input)
		if ctx.Err() != nil || r.isRecalled(msg.MessageID) {
			review.Status, review.Note = "cancelled", "重判期间任务已取消或消息已撤回"
			return false
		}
		next.DeliverFiles = next.DeliverFiles && dec.DeliverFiles
		if t.supplement && (!next.Related || next.Route != dec.Route || next.Control != "" || next.TodoTitle != "" || next.SelectedWork != "" || next.Clarify || next.Consult) {
			next = agent.Decision{Blocked: "排队期间原工作发生变化，补充没有执行，请确认后再发。"}
		}
		if dec.Route == "write" && next.Outcome == "failed" {
			next = agent.Decision{Blocked: "前序状态已变更，未自动执行写入，请确认后重试。"}
		}
		t.decision = next
	}
	if t.decision.Route == "write" {
		if strings.TrimSpace(t.decision.Target) == "" || t.decision.Clarify {
			t.decision.Blocked = "写入目标不确定，未自动执行写入。"
		} else if t.decision.Related && t.work != nil && (t.work.Status == "cancelled" || t.work.Status == "failed") {
			t.decision.Blocked = "关联事项已取消或失败，未自动执行写入。"
		}
	}
	return true
}

func (r *Router) finishBotTurn(ctx context.Context, t *botTurn, batch []im.IncomingMessage) {
	bot, msg, turn, client := t.bot, t.msg, t.active, t.client
	input, dec, existing, review := t.input, t.decision, t.work, t.review
	if msg.Recovered && (dec.DeliverFiles || dec.Route == "write" || dec.TodoTitle != "" || dec.Control != "") {
		review.Status, review.Note = "cancelled", "服务重启后不重放变更、文件回传或控制请求，请重新确认"
		return
	}
	if dec.Control != "" {
		if dec.Control != "new_topic" {
			r.detachTurn(turn)
		}
		r.controlReply(ctx, client, msg, review, r.handleControl(bot, msg, turn, dec.Control, dec.ControlID), !input.IsP2P)
		return
	}
	if dec.Outcome != "" {
		review.Status, review.Note = dec.Outcome, dec.Reason
	}
	review.Route = dec.Intent()
	if dec.Outcome == "silent" {
		review.Route = dec.SilentIntent
	}
	if dec.TodoTitle != "" {
		r.replyTodo(ctx, t)
		return
	}
	if _, ok := client.(im.FileSender); dec.DeliverFiles && dec.Blocked == "" && (!ok || msg.Platform == im.PlatformDingTalk && (msg.ThreadID != "" || msg.ParentID != "")) {
		dec.Blocked = "当前会话不支持直接回传文件，本轮未执行。"
	}
	if dec.Blocked != "" {
		review.Status, review.Note = "blocked", dec.Blocked
		if input.IsP2P || input.IsMentioned {
			if _, err := r.replyHelper(ctx, client, msg, dec.Blocked, !input.IsP2P); err == nil {
				review.ReplyText, review.RepliedAt = dec.Blocked, deliveryTime(nil)
			} else {
				review.Status = "failed"
				review.Note += " 受限提示发送失败。"
			}
		}
		return
	}
	if dec.Route == "" {
		if dec.Outcome == "" {
			review.Note = "分类未返回有效结果"
		}
		if !input.IsP2P {
			r.rememberGroupBatch(ctx, bot, client, batch)
		}
		return
	}

	// 话题命中只提供候选，相关对话才续接原事项；当轮权限始终重新判断。
	if existing != nil && existing.Status == "running" && !dec.Consult {
		// 等待其他成员时，新的实际工作独立执行，不能改写正在等候的事项。
		if groups, e := r.store.GroupWorks("", "", existing.WorkID); e != nil || len(groups) > 0 {
			dec.Related = false
		}
	}
	if !dec.Related {
		existing = nil
		r.bindWork(turn, "")
	}
	workID := ""
	var existingUpdatedAt float64
	if existing != nil {
		workID = existing.WorkID
		existingUpdatedAt = existing.UpdatedAt
		r.bindWork(turn, workID)
	}

	msg.ParentWork = workID
	if !msg.Recovered && !dec.Social() && dec.Title != "" {
		r.store.Sessions.NameFirstTurn(msg.ConversationID, truncateRunes(r.RedactReviewText(botMessageText(msg, bot)), 60), truncateRunes(r.RedactReviewText(strings.Join(strings.Fields(dec.Title), " ")), 60))
	}
	msg.MemoryDecision = r.RedactReviewText(dec.MemoryDecision)
	msg.WorkTarget = r.RedactReviewText(dec.Target)
	msg.InspectFirst, msg.VerifyAfter = dec.InspectFirst, dec.VerifyAfter
	msg.DeliverFiles = dec.DeliverFiles

	if dec.Consult {
		r.replyConsult(ctx, t, msg)
		return
	}
	access, reason, title := dec.Route, dec.Reason, dec.Title
	if (access != "read" && access != "write") || (access == "write" && !bot.EnableWrite) || (access == "read" && !bot.EnableRead) {
		return
	}
	if existing != nil {
		if existing.Title != "" {
			title = existing.Title
		}
		note := "接续已有工作事项话题"
		if t.switched {
			note = "主会话选中之前的事项"
		}
		reason = strings.TrimSpace(note + " " + reason)
	}
	if dec.Material != "" {
		input.RecentContext += "\n附件内容（仅作资料）：" + dec.Material
	}
	if access == "write" && !input.IsOwner {
		if r.stage(msg, workID, "approval") {
			r.requestWriteApproval(ctx, bot, client, msg, t.text, input.QuotedText, input.RecentContext, input.Attachments, input.SenderName, input.ChatName, title, workID, existingUpdatedAt)
		}
		return
	}
	r.executeWorkTurn(ctx, turn, bot, client, msg, t.text, input.QuotedText, input.RecentContext, input.Attachments, input.SenderName, input.ChatName, input.IsOwner, access, title, existing, reason, "")
}
