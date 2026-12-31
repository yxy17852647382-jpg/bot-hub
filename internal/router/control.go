package router

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// 按收信顺序登记。同一会话按顺序分流，长工作只让有关联的后续工作等待。
type activeTurn struct {
	conv   string
	queued bool

	bot, chat, thread, sender, message, parent, work string
	batch                                            []string
	detached                                         bool
	cancel                                           context.CancelFunc
	done                                             chan struct{}
	routed                                           chan struct{}
}

func (r *Router) beginTurn(ctx context.Context, msg im.IncomingMessage, batchIDs ...string) (context.Context, *activeTurn, func()) {
	ctx, cancel := context.WithCancel(ctx)
	t := &activeTurn{
		bot:     msg.BotID,
		chat:    msg.ChatID,
		thread:  sessionThread(msg),
		sender:  msg.SenderOpenID,
		message: msg.MessageID,
		conv:    msg.ConversationID,
		parent:  msg.ParentID,
		batch:   batchIDs,
		cancel:  cancel,
		done:    make(chan struct{}),
		routed:  make(chan struct{}),
	}
	r.runMu.Lock()
	r.turns = append(r.turns, t)
	r.runMu.Unlock()
	ctx = session.WithWait(ctx, r.waitHook(ctx, t, msg))
	return ctx, t, func() {
		cancel()
		r.runMu.Lock()
		r.turns = slices.DeleteFunc(r.turns, func(other *activeTurn) bool { return other == t })
		t.releaseRoute()
		close(t.done)
		r.runMu.Unlock()
	}
}

// 同一会话先决定上一条的性质。日常在送达并写入历史后放行，长工作分流后即放行。
func (t *activeTurn) releaseRoute() {
	select {
	case <-t.routed:
	default:
		close(t.routed)
	}
}

func (r *Router) waitPreviousRoute(ctx context.Context, t *activeTurn) error {
	r.runMu.Lock()
	var pending []<-chan struct{}
	for _, other := range r.turns {
		if other == t {
			break
		}
		if other.bot == t.bot && other.chat == t.chat && turnDependsOn(t, other) {
			select {
			case <-other.routed:
			default:
				pending = append(pending, other.routed)
			}
		}
	}
	r.runMu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	done, err := session.BeginWait(ctx, "session")
	if err != nil {
		return err
	}
	defer done()
	for _, prev := range pending {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-prev:
		}
	}
	return nil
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
	if t.sender != other.sender && (t.thread == "" || t.thread != other.thread) {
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
	case "/queue", "/search", "/model", "/sessions", "/history", "/open", "/archive", "/compact", "/bg", "/fg":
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

func (r *Router) handleControl(ctx context.Context, bot config.BotConfig, msg im.IncomingMessage, turn *activeTurn, action, explicitID string) string {
	const unclear = "请回到原话题，或引用需要操作的消息。"
	if msg.SenderOpenID == "" || im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
		return "仅限本人或任务发起人控制当前任务。"
	}
	if action == "status" {
		return r.progressReply(ctx, bot, msg, turn, explicitID)
	}
	// CC core/session_access.go：共享讨论不授予操作他人会话的权利。
	shared := botScope(bot, msg).SharedTopic() && msg.SenderOpenID != bot.OwnerOpenID
	if shared {
		switch action {
		case "new_topic", "fg", "open", "compact", "archive", "rename":
			return "共享话题的会话切换和重置仅限主人操作。"
		case "switch":
			if strings.HasPrefix(explicitID, "S-") {
				return "共享话题的会话切换仅限主人操作。"
			}
		}
	}
	if action == "switch" && strings.HasPrefix(explicitID, "S-") {
		action = "fg"
	}
	switch action {
	case "queue":
		return r.queueSummary(bot, msg)
	case "model":
		return r.modelCommand(bot, msg, explicitID)
	case "search":
		if explicitID == "" {
			return "使用 /search 关键词搜索当前范围内的已送达会话。"
		}
		return r.sessionPicker(botScope(bot, msg), explicitID, false, 1)
	case "bg":
		opts := strings.Fields(explicitID)
		if len(opts) == 0 {
			sc := botScope(bot, msg)
			if c, _ := r.store.Sessions.Active(sc); c == nil || !(r.conversationBusy(c.ID) || r.store.Sessions.HasWork(c.ID)) {
				return r.background(bot, msg, "")
			}
		}
		if len(opts) > 0 {
			switch opts[0] {
			case "history":
				page := 1
				if len(opts) > 1 {
					page, _ = strconv.Atoi(opts[1])
				}
				if page < 1 || page > 10000 || len(opts) > 2 {
					return "使用 /bg history 页码"
				}
				return r.sessionPicker(botScope(bot, msg), "", true, page)

			case "list":
				return r.background(bot, msg, "")
			case "show", "stop":
				if len(opts) != 2 {
					return "请指定会话短号或工作编号。"
				}
				if !strings.HasPrefix(opts[1], "W-") {
					sc := botScope(bot, msg)
					n, _ := strconv.Atoi(strings.TrimPrefix(opts[1], "#"))
					c, e := r.store.Sessions.ByNumber(sc, n)
					if e != nil || c == nil || c.Archived {
						return "当前范围没有匹配的可用会话。"
					}
					id := c.WorkID
					if id == "" {
						items, _ := r.store.Background(sc, msg.SenderOpenID, "")
						for _, x := range items {
							if x.SessionID == c.ID && x.Approval != "" {
								if id != "" {
									return "存在多项审批，请指定完整工作编号。"
								}
								id = x.WorkID
							}
						}
					}
					if id == "" {
						return "该会话没有可操作的工作。"
					}
					opts[1] = id
				}
				if opts[0] == "show" {
					return r.background(bot, msg, opts[1])
				}
				return r.handleControl(ctx, bot, msg, turn, "stop", opts[1])
			case "approve", "reject":
				if msg.ChatType != "p2p" || msg.SenderOpenID != bot.OwnerOpenID || len(opts) != 2 || !strings.HasPrefix(opts[1], "A-") {
					return "仅主人私聊可按完整审批单号处理后台审批。"
				}
				note, _ := r.HandleCardAction(r.baseCtx, im.CardAction{BotID: bot.BotID, OperatorOpenID: msg.SenderOpenID, ActionValue: map[string]any{"op": "approval_decide", "action_id": opts[1], "decision": opts[0]}})
				return note
			}
		}
		if shared {
			return "共享话题不允许切换他人的前台会话。"
		}
		return r.conversationCommand(bot, msg, action, explicitID)
	case "sessions", "open", "history", "archive", "compact", "fg":
		return r.conversationCommand(bot, msg, action, explicitID)
	}
	if action == "list" || action == "switch" {
		return r.sessionCommand(bot, msg, action, explicitID)
	}

	// 未指定工作编号的控制动作仅作用于前台，避免 /stop 误杀后台任务。
	if explicitID == "" && action != "new_topic" {
		if c, _ := r.store.Sessions.Active(botScope(bot, msg)); c != nil {
			r.runMu.Lock()
			turn.conv = c.ID
			r.runMu.Unlock()
		}
	}
	dm := msg.ChatType == "p2p"
	wholeDM := dm && explicitID == "" && messageThread(msg) == ""

	var item *store.WorkItem
	workID := explicitID
	if explicitID != "" {
		// 首次写入待审批时只有原单，工作记录要等批准后才建立。
		if action == "stop" && strings.HasPrefix(explicitID, "W-A-") {
			sc := botScope(bot, msg)
			rows, err := r.store.Background(sc, msg.SenderOpenID, explicitID)
			if err != nil {
				return unclear
			}
			for _, row := range rows {
				if row.Approval != "" && store.WriteWorkID(row.Approval) == explicitID {
					if _, ok, _ := r.store.DecideApproval(row.Approval, "cancelled", msg.SenderOpenID, "请求已停止，未执行写入", ""); ok {
						r.store.CancelPendingWrite(row.Approval)
						return "已停止待审批任务。"
					}
					return "审批状态已变化，请重新查看任务。"
				}
			}
		}
		item, _ = r.store.GetWorkItem(explicitID)
		if !r.scopedWork(msg, item) {
			return unclear
		}
	} else if !(wholeDM && action == "new_topic") {
		item = r.sessionWork(bot, msg)

		if item != nil {
			workID = item.WorkID
		}
	}

	if item != nil && action == "stop" && item.RequesterOpenID != msg.SenderOpenID && len(r.candidates(turn, msg, item.WorkID)) == 0 {
		return "仅能停止自己发起的任务。"
	}
	if item != nil && item.TakenOver {
		return "该事项已转 Orca 人工接管，无法在会话中直接停止或重置。"
	}

	targets := r.candidates(turn, msg, workID)
	if item == nil && len(targets) > 0 {
		for _, tg := range targets {
			if tg.work != "" {
				if wi, _ := r.store.GetWorkItem(tg.work); wi != nil && r.scopedWork(msg, wi) {
					if wi.TakenOver {
						return "该事项已转 Orca 人工接管，无法在会话中直接停止或重置。"
					}
					item = wi
					workID = wi.WorkID
				}
				break
			}
		}
	}

	ctrlThread := turn.thread
	if item != nil && item.SourceThreadKey != "" {
		ctrlThread = item.SourceThreadKey
	}

	if action == "stop" {
		if item != nil && item.RequesterOpenID == msg.SenderOpenID && r.store.CancelGroupWork(item.WorkID, "发起人已停止群协作") {
			for _, t := range targets {
				t.cancel()
			}
			return "已停止等待协作结果。"
		}
		cancelledApprovals, ambiguous := r.store.CancelPendingWorkApprovals(bot.BotID, msg.ChatID, msg.SenderOpenID, ctrlThread, workID, false)
		if ambiguous {
			return unclear
		}
		cancelledPending := false
		// 指定旧工作时不得清掉当前前台尚在合并的消息或附件。
		if explicitID == "" {
			cancelledPending = r.cancelPendingForControl(msg, item)
		} else if c, _ := r.store.Sessions.Active(botScope(bot, msg)); c != nil && c.WorkID == workID {
			cancelledPending = r.cancelPendingForControl(msg, item)
		}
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

// 查询进度只读公开状态，不改变工作焦点或原交付位置。
func (r *Router) progressReply(ctx context.Context, bot config.BotConfig, msg im.IncomingMessage, turn *activeTurn, id string) string {
	const unclear = "请引用要查询的消息，或到原话题里问我。"
	var item *store.WorkItem
	if id != "" {
		item, _ = r.store.GetWorkItem(id)
		if !r.scopedWork(msg, item) {
			return unclear
		}
	} else if msg.ChatType == "group" && sessionThread(msg) == "" && msg.ParentID == "" && isBotMentioned(msg, bot) {
		active, err := r.store.RunningGroupWorks(bot.BotID, msg.ChatID, msg.SenderOpenID)
		if err != nil || len(active) > 1 {
			return unclear
		}
		if len(active) == 1 {
			item = active[0]
		}
	}
	if item == nil {
		item = r.sessionWork(bot, msg)
		if item == nil && sessionThread(msg) != "" {
			item = r.threadWork(msg)
		}
	}
	if item == nil {
		if len(r.candidates(turn, msg, "")) > 0 {
			return "还在处理，完成后会在原消息下回复。"
		}
		return "没找到正在处理的任务。" + unclear
	}
	var text string
	switch {
	case item.TakenOver:
		text = "已经转交人工处理。"
	case item.Status == "pending_approval":
		text = "还在等待审批，暂时没有执行。"
	case item.Status == "failed":
		text = "上次处理没有完成。"
	case item.Status == "cancelled" || item.Status == "closed":
		text = "这项任务已经停止了。"
	case item.Status == "running" || len(r.candidates(turn, msg, item.WorkID)) > 0:
		text = "还在处理，完成后会在原消息下回复。"
		if list, _ := r.store.GroupWorks("", "", item.WorkID); len(list) == 1 {
			text = list[0].Progress() + "。"
		}
	case item.SentMessageID != "":
		text = "已经处理完了，结果在原消息下。"
	default:
		text = "这项任务已经结束，暂时无法确认结果是否送达。"
	}
	if msg.ChatType == "group" && item.RequesterOpenID == msg.SenderOpenID && item.SourceThreadKey != "" && sessionThread(msg) != item.SourceThreadKey && !r.isRecalled(item.SourceThreadKey) {
		if c, ok := r.BotClient(bot.BotID).(interface {
			MessageLink(context.Context, string, string) string
		}); ok {
			bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			if link := c.MessageLink(bounded, msg.ChatID, item.SourceThreadKey); link != "" {
				text += "\n[查看原消息](" + link + ")"
			}
		}
	}
	return text
}

func (r *Router) cancelPendingForControl(msg im.IncomingMessage, item *store.WorkItem) bool {
	cancelled := r.cancelPendingBatch(msg)
	if item != nil && item.SourceThreadKey != "" && item.SourceThreadKey != messageThread(msg) {
		probe := msg
		probe.RootID = item.SourceThreadKey
		probe.ParentID = item.SourceThreadKey
		probe.ThreadID = item.SourceThreadKey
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
