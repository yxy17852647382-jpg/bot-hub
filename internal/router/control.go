package router

import (
	"context"
	"fmt"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"slices"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/agent"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// 按收信顺序登记。分类并行；进度、停止和无关闲聊免等待，工作按事项/同发起人及有效引用绑定前序。
type activeTurn struct {
	supplements []string
	conv        string
	steer       executor.Steer
	progress    *im.Progress
	steerAccess string

	bot, chat, thread, sender, message, parent, work string
	batch                                            []string
	detached                                         bool
	cancel                                           context.CancelFunc
	done                                             chan struct{}
}

func (r *Router) beginTurn(ctx context.Context, msg im.IncomingMessage, batchIDs ...string) (context.Context, *activeTurn, func()) {
	ctx, cancel := context.WithCancel(ctx)
	t := &activeTurn{
		bot:     msg.BotID,
		chat:    msg.ChatID,
		thread:  conversationThread(msg),
		sender:  msg.SenderOpenID,
		message: msg.MessageID,
		parent:  msg.ParentID,
		batch:   batchIDs,
		cancel:  cancel,
		done:    make(chan struct{}),
	}
	r.runMu.Lock()
	r.turns = append(r.turns, t)
	r.runMu.Unlock()
	return ctx, t, func() {
		cancel()
		r.runMu.Lock()
		r.turns = slices.DeleteFunc(r.turns, func(other *activeTurn) bool { return other == t })
		close(t.done)
		r.runMu.Unlock()
	}
}

func (r *Router) waitTurnWithState(ctx context.Context, t *activeTurn) (ok, waited bool) {
	if t == nil {
		return ctx.Err() == nil, false
	}
	for {
		r.runMu.Lock()
		var prev *activeTurn
		for _, other := range r.turns {
			if other == t {
				break
			}
			if !other.detached && other.bot == t.bot && other.chat == t.chat && turnDependsOn(t, other) {
				prev = other
			}
		}
		r.runMu.Unlock()
		if prev == nil {
			return ctx.Err() == nil, waited
		}
		waited = true
		select {
		case <-ctx.Done():
			return false, waited
		case <-prev.done:
		}
	}
}

func turnDependsOn(t, other *activeTurn) bool {
	if t.conv != "" && other.conv != "" && t.conv != other.conv {
		return false
	}
	if t.sender != other.sender {
		return false
	}
	if t.work != "" && other.work != "" {
		return t.work == other.work
	}
	if t.parent != "" && (t.parent == other.message || t.parent == other.parent) {
		return true
	}
	if t.thread != "" && t.thread == other.thread {
		return true
	}
	return t.thread == "" && other.thread == "" && t.sender != "" && t.sender == other.sender
}

func (r *Router) detachTurn(t *activeTurn) {
	if t == nil {
		return
	}
	r.runMu.Lock()
	t.detached = true
	r.runMu.Unlock()
}

func (r *Router) bindWork(t *activeTurn, id string) {
	if t == nil {
		return
	}
	r.runMu.Lock()
	t.work = id
	r.runMu.Unlock()
}

func (r *Router) cancelTurnByMessage(botID, chatID, messageID string) {
	if messageID == "" {
		return
	}
	r.runMu.Lock()
	defer r.runMu.Unlock()
	for _, t := range r.turns {
		if t.bot != botID || t.chat != chatID {
			continue
		}
		if t.message == messageID || slices.Contains(t.batch, messageID) {
			t.cancel()
		}
	}
}

func explicitControl(text string) (action, id string) {
	trimmed := strings.TrimRight(strings.TrimSpace(text), "。！!.")
	fields := strings.Fields(trimmed)
	if len(fields) == 0 {
		return "", ""
	}
	cmd := strings.ToLower(fields[0])
	arg := strings.TrimSpace(trimmed[len(fields[0]):])
	switch cmd {
	case "/bind", "/search", "/model", "/sessions", "/history", "/open", "/archive", "/compact", "/bg", "/fg":
		return strings.TrimPrefix(cmd, "/"), arg
	}
	if cmd == "/switch" {
		arg := strings.TrimSpace(trimmed[len(fields[0]):])
		if arg == "" {
			return "", ""
		}
		return "switch", arg
	}
	if len(fields) > 2 {
		return "", ""
	}
	if len(fields) == 2 {
		id = fields[1]
		if !strings.HasPrefix(id, "W-") {
			return "", ""
		}
	}
	switch cmd {
	case "/stop":
		return "stop", id
	case "/new":
		return "new_topic", id
	case "/status":
		return "status", id
	case "/list":
		if id != "" {
			return "", ""
		}
		return "list", ""
	}
	return "", ""
}

// 筛选当前控制请求之前已登记的在途轮：严格限制当前发送人与同话题/引用或同一事项范围。
func (r *Router) candidates(t *activeTurn, msg im.IncomingMessage, workID string) []activeTurn {
	r.runMu.Lock()
	defer r.runMu.Unlock()
	thread := messageThread(msg)
	var found []activeTurn
	for _, other := range r.turns {
		if other == t {
			break
		}
		if t.conv != "" && other.conv != "" && other.conv != t.conv {
			continue
		}
		if other.detached || other.bot != t.bot || other.chat != t.chat || other.sender != t.sender {
			continue
		}
		if workID != "" {
			sameQueue := other.work == "" &&
				((thread != "" && (other.thread == thread || other.message == thread || other.message == msg.ParentID)) ||
					(thread == "" && other.thread == ""))
			if other.work != workID && !sameQueue {
				continue
			}
		} else if thread != "" {
			if other.thread != thread && other.message != thread && other.message != msg.ParentID {
				continue
			}
		} else if msg.ChatType != "p2p" && other.thread != "" {
			continue
		}
		found = append(found, *other)
	}
	return found
}

func (r *Router) handleControl(bot config.BotConfig, msg im.IncomingMessage, turn *activeTurn, action, explicitID string) string {
	const unclear = "请引用需要操作的消息，或在原话题附上事项编号（如 W-...）。"
	if msg.SenderOpenID == "" || im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
		return "仅限本人或任务发起人控制当前任务。"
	}
	if action == "switch" && strings.HasPrefix(explicitID, "S-") {
		action = "fg"
	}
	switch action {
	case "bind":
		return r.relayBinding(bot, msg, explicitID)
	case "model":
		return r.modelCommand(bot, msg, explicitID)
	case "search":
		if explicitID == "" {
			return "使用 /search 关键词搜索当前范围内的已送达会话。"
		}
		hits, err := r.store.Sessions.Search(botScope(bot, msg), explicitID)
		if err != nil || len(hits) == 0 {
			return "当前范围没有匹配的可见会话。"
		}
		var lines []string
		for _, c := range hits {
			lines = append(lines, c.ID+" · "+truncateRunes(c.Title, 120))
		}
		return strings.Join(lines, "\n") + "\n通过 /fg S-编号 切回。"
	case "bg":
		opts := strings.Fields(explicitID)
		if len(opts) > 0 {
			switch opts[0] {
			case "list":
				return r.background(bot, msg, "")
			case "show", "stop":
				if len(opts) != 2 || !strings.HasPrefix(opts[1], "W-") {
					return "请指定完整工作编号。"
				}
				if opts[0] == "show" {
					return r.background(bot, msg, opts[1])
				}
				return r.handleControl(bot, msg, turn, "stop", opts[1])
			case "approve", "reject":
				if msg.ChatType != "p2p" || msg.SenderOpenID != bot.OwnerOpenID || len(opts) != 2 || !strings.HasPrefix(opts[1], "A-") {
					return "仅主人私聊可按完整审批单号处理后台审批。"
				}
				note, _ := r.HandleCardAction(r.baseCtx, im.CardAction{BotID: bot.BotID, OperatorOpenID: msg.SenderOpenID, ActionValue: map[string]any{"op": "approval_decide", "action_id": opts[1], "decision": opts[0]}})
				return note
			}
		}
		return r.conversationCommand(bot, msg, action, explicitID)
	case "sessions", "open", "history", "archive", "compact", "fg":
		return r.conversationCommand(bot, msg, action, explicitID)
	}
	if action == "list" || action == "switch" {
		return r.sessionCommand(bot, msg, action, explicitID)
	}

	dm := msg.ChatType == "p2p"
	wholeDM := dm && explicitID == "" && messageThread(msg) == ""

	var item *store.WorkItem
	workID := explicitID
	if explicitID != "" {
		// 首次写入待审批时只有原单，工作记录要等批准后才建立。
		if action == "stop" && strings.HasPrefix(explicitID, "W-A-") {
			sc := botScope(bot, msg)
			rows, err := r.store.Background(sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor, explicitID)
			if err != nil {
				return unclear
			}
			for _, row := range rows {
				if row.Approval != "" && store.WriteWorkID(row.Approval) == explicitID {
					if _, ok, _ := r.store.DecideApproval(row.Approval, "cancelled", sc.Actor, "请求已停止，未执行写入", ""); ok {
						r.store.CancelPendingWrite(row.Approval)
						return "已停止待审批任务。"
					}
					return "审批状态已变化，请重新查看任务。"
				}
			}
		}
		item, _ = r.store.GetWorkItem(explicitID)
		if item == nil || item.BotID != bot.BotID || !r.scopedWork(msg, item) || (action != "status" && item.Status == "closed") {
			return unclear
		}
	} else if !(wholeDM && action == "new_topic") {
		item = r.sessionWork(bot, msg)

		if item != nil {
			workID = item.WorkID
		}
	}

	if item != nil && action != "status" && item.TakenOver {
		return "该事项已转 Orca 人工接管，无法在会话中直接停止或重置。"
	}

	targets := r.candidates(turn, msg, workID)
	if item == nil && len(targets) > 0 {
		for _, tg := range targets {
			if tg.work != "" {
				if wi, _ := r.store.GetWorkItem(tg.work); wi != nil && r.scopedWork(msg, wi) {
					if action != "status" && wi.TakenOver {
						return "该事项已转 Orca 人工接管，无法在会话中直接停止或重置。"
					}
					item = wi
					workID = wi.WorkID
				}
				break
			}
		}
	}

	if action == "status" {
		if item == nil && len(targets) == 0 {
			return "当前没有进行中或关联的事项；如需查询特定事项，请引用对应消息或附上事项编号。"
		}
		return buildBriefWorkStatus(item, len(targets))
	}

	ctrlThread := turn.thread
	if item != nil && item.SourceThreadKey != "" {
		ctrlThread = item.SourceThreadKey
	}

	if action == "stop" {
		cancelledApprovals, ambiguous := r.store.CancelPendingWorkApprovals(bot.BotID, msg.ChatID, msg.SenderOpenID, ctrlThread, workID, false)
		if ambiguous {
			return unclear
		}
		cancelledPending := r.cancelPendingForControl(msg, item)
		if len(targets) == 0 {
			if cancelledPending || cancelledApprovals > 0 {
				return "已停止待处理的任务。"
			}
			return "当前没有可停止的匹配任务。"
		}
		for _, tg := range targets {
			tg.cancel()
		}
		return "已请求停止，已执行的操作不会自动回滚。"
	}

	if action != "new_topic" {
		return unclear
	}

	// 私聊无显式编号且无引用时（wholeDM），清空整个私聊会话；群聊只重置已定位的话题/事项。
	thread := ctrlThread
	if wholeDM {
		thread = ""
		workID = ""
	} else {
		if !dm && thread == "" && len(targets) > 0 {
			thread = targets[0].message
		}
		if !dm && thread == "" && workID == "" {
			return unclear
		}
	}

	cancelledApprovals, ambiguous := r.store.CancelPendingWorkApprovals(bot.BotID, msg.ChatID, msg.SenderOpenID, thread, workID, wholeDM)
	if ambiguous {
		return unclear
	}
	if !wholeDM && !dm && item == nil && len(targets) == 0 && cancelledApprovals == 0 {
		return unclear
	}

	if err := r.store.Sessions.Reset(botScope(bot, msg)); err != nil {
		return "无法确认当前会话状态，请稍后再试。"
	}
	if err := r.store.ResetTopic(bot.BotID, msg.ChatID, thread, workID, wholeDM); err != nil {
		return "关闭原话题失败，请稍后重试。"
	}
	r.cancelPendingForControl(msg, item)
	for _, tg := range targets {
		tg.cancel()
	}
	if wholeDM {
		r.exec.CloseScopePrefix(bot.BotID, "chat:"+msg.ChatID+":")
	} else if workID != "" {
		r.closeWorkScopes(bot.BotID, msg.ChatID, workID)
	}
	r.ctxBuf.Reset(contextBucketKey(bot.BotID, msg.ChatID, thread))
	return "已开启新话题，后续对话将使用全新上下文。"
}

// 进度只返回真实简短状态，不输出 workContext 整段工作内部内容、原始对话或未公开资料。
func buildBriefWorkStatus(item *store.WorkItem, runningCount int) string {
	if item == nil {
		return fmt.Sprintf("当前有 %d 个任务正在执行或排队中。", runningCount)
	}
	state := "进行中"
	switch {
	case item.TakenOver:
		state = "人工接管中（Orca）"
	case runningCount > 0:
		if runningCount > 1 {
			state = fmt.Sprintf("执行中（含排队共 %d 项）", runningCount)
		} else {
			state = "执行中"
		}
	case item.Status == "closed":
		state = "已结束"
	case item.Status == "failed":
		state = "最近一轮执行异常"
	case item.Status == "pending_approval":
		state = "等待写入审批"
	default:
		state = "空闲（最近进度已提交）"
	}
	mode := "只读"
	if item.Access == "write" {
		mode = "写入"
	}
	title := strings.TrimSpace(item.Title)
	if title == "" {
		title = "未命名事项"
	}
	return fmt.Sprintf("事项 `%s`（%s）· %s · %s", item.WorkID, title, mode, state)
}

func (r *Router) cancelPendingForControl(msg im.IncomingMessage, item *store.WorkItem) bool {
	cancelled := r.cancelPendingBatch(msg)
	if item != nil && item.SourceThreadKey != "" && item.SourceThreadKey != messageThread(msg) {
		probe := msg
		probe.RootID = item.SourceThreadKey
		probe.ParentID = item.SourceThreadKey
		probe.ThreadID = item.SourceThreadKey
		if msg.SenderOpenID != item.RequesterOpenID && item.RequesterOpenID != "" {
			if r.cancelPendingBatch(probe) {
				cancelled = true
			}
			probe.SenderOpenID = item.RequesterOpenID
		}
		if r.cancelPendingBatch(probe) {
			cancelled = true
		}
	}
	return cancelled
}

func (r *Router) cancelPendingBatch(msg im.IncomingMessage) bool {
	pending := r.debouncer.takePending(msg)
	for _, m := range pending {
		r.finishReview(store.MessageRecord{Source: "bot", BotID: m.BotID, TriggerMessageID: m.MessageID, Status: "cancelled", Note: "发送人已在执行前取消"})
	}
	return len(pending) > 0
}

func (r *Router) stopBotTurns(botID string) int {
	r.runMu.Lock()
	defer r.runMu.Unlock()
	n := 0
	for _, t := range r.turns {
		if botID == "" || t.bot == botID {
			t.cancel()
			n++
		}
	}
	return n
}

// 只有明确关联、同一个发送人和同一权限的补充才能并入原轮。审批不随补充扩权。
func (r *Router) trySteer(ctx context.Context, t *activeTurn, bot config.BotConfig, msg im.IncomingMessage, d agent.Decision, text string, atts []im.Attachment) executor.SteerStatus {
	if !d.Steer || !d.Related || d.Blocked != "" || d.Clarify || d.Control != "" || d.TodoTitle != "" ||
		(d.Route != "read" && d.Route != "write") || d.InspectFirst || d.VerifyAfter ||
		msg.Recovered || msg.ParentWork == "" || msg.SenderOpenID == "" || strings.TrimSpace(text) == "" ||
		(d.Route == "write" && msg.SenderOpenID != bot.OwnerOpenID) {
		return executor.SteerRejected
	}
	matches := r.candidates(t, msg, msg.ParentWork)
	if len(matches) != 1 {
		return executor.SteerRejected
	}
	running := matches[0]
	if running.steer == nil || running.conv != msg.ConversationID || running.work != msg.ParentWork || running.steerAccess != d.Route {
		return executor.SteerRejected
	}
	if !r.stage(msg, msg.ParentWork, "running") {
		return executor.SteerUnknown
	}
	bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if more := im.FormatAttachmentsPrompt(atts); more != "" {
		text += "\n" + more
	}
	status := running.steer(bounded, "本轮发起人补充，仍按原任务及权限边界执行，不增加外发或其他授权。\n"+text, im.ImagePaths(atts))
	if status != executor.SteerRejected {
		r.runMu.Lock()
		for _, active := range r.turns {
			if active.done == running.done {
				if status == executor.SteerAccepted {
					active.supplements = append(active.supplements, text)
				}
				active.batch = append(active.batch, t.batch...)
				active.batch = append(active.batch, msg.MessageID)
				if ctx.Err() != nil {
					active.cancel()
				}
				break
			}
		}
		r.runMu.Unlock()
	}
	return status
}
