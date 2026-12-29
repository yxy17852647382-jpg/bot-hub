package router

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// 按收信顺序登记。分类可以并行，普通执行必须等同一会话或话题的前一轮结束。
type activeTurn struct {
	bot, chat, thread, sender, message, work string
	cancel                                   context.CancelFunc
	done                                     chan struct{}
}

func (r *Router) beginTurn(ctx context.Context, msg im.IncomingMessage) (context.Context, *activeTurn, func()) {
	ctx, cancel := context.WithCancel(ctx)
	t := &activeTurn{bot: msg.BotID, chat: msg.ChatID, thread: conversationThread(msg), sender: msg.SenderOpenID, message: msg.MessageID, cancel: cancel, done: make(chan struct{})}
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

func (r *Router) waitTurn(ctx context.Context, t *activeTurn) bool {
	for {
		r.runMu.Lock()
		var prev *activeTurn
		for _, other := range r.turns {
			if other == t {
				break
			}
			if other.bot == t.bot && other.chat == t.chat && other.thread == t.thread {
				prev = other
			}
		}
		r.runMu.Unlock()
		if prev == nil {
			return ctx.Err() == nil
		}
		select {
		case <-ctx.Done():
			return false
		case <-prev.done:
		}
	}
}

func (r *Router) bindWork(t *activeTurn, id string) {
	r.runMu.Lock()
	t.work = id
	r.runMu.Unlock()
}

func explicitControl(text string) (action, id string) {
	fields := strings.Fields(strings.TrimRight(strings.TrimSpace(text), "。！!."))
	if len(fields) == 0 || len(fields) > 2 {
		return "", ""
	}
	if len(fields) == 2 {
		id = fields[1]
		if !strings.HasPrefix(id, "W-") {
			return "", ""
		}
	}
	switch strings.ToLower(fields[0]) {
	case "/stop":
		return "stop", id
	case "/new":
		return "new_topic", id
	}
	return "", ""
}

func (r *Router) matchedWork(bot config.BotConfig, msg im.IncomingMessage) *store.WorkItem {
	if msg.ParentID != "" {
		if item, _ := r.store.FindQuotedWork(bot.BotID, msg.ChatID, msg.ParentID); item != nil {
			return item
		}
	}
	if thread := messageThread(msg); thread != "" {
		if item, _ := r.store.FindWorkItemByThread(bot.BotID, msg.ChatID, thread); item != nil {
			return item
		}
	}
	if msg.ChatType == "p2p" && messageThread(msg) == "" {
		item, _ := r.store.FindLatestActiveP2PWorkItem(bot.BotID, msg.ChatID, time.Duration(r.cfg.Policy.P2PSessionTTLMinutes)*time.Minute)
		return item
	}
	return nil
}

// 只选择本条消息之前已存在的执行。没有引用时只允许控制自己的唯一目标。
func (r *Router) candidates(t *activeTurn, msg im.IncomingMessage, id string, owner bool) []activeTurn {
	r.runMu.Lock()
	defer r.runMu.Unlock()
	var found []activeTurn
	for _, other := range r.turns {
		if other == t {
			break
		}
		if other.bot != t.bot || other.chat != t.chat || (!owner && other.sender != t.sender) {
			continue
		}
		if id != "" {
			if other.work != id {
				continue
			}
		} else if thread := messageThread(msg); thread != "" {
			if other.thread != thread && other.message != thread && other.message != msg.ParentID {
				continue
			}
		} else if other.sender != t.sender {
			continue
		}
		found = append(found, *other)
	}
	return found
}

func (r *Router) handleControl(bot config.BotConfig, msg im.IncomingMessage, turn *activeTurn, action, id string) string {
	const unclear = "请引用需要操作的消息，或在 /stop 或 /new 后附上事项编号。"
	if msg.SenderOpenID == "" || im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
		return "仅限本人或任务发起人控制当前任务。"
	}
	owner := msg.SenderOpenID == bot.OwnerOpenID
	dm := msg.ChatType == "p2p"
	var item *store.WorkItem
	if id != "" {
		item, _ = r.store.GetWorkItem(id)
		if item == nil || item.BotID != bot.BotID || item.SourceChatID != msg.ChatID || item.Status == "closed" {
			return unclear
		}
	} else if messageThread(msg) != "" {
		item = r.matchedWork(bot, msg)
		if item != nil {
			id = item.WorkID
		}
	}
	targets := r.candidates(turn, msg, id, owner)
	wholeDM := dm && id == "" && messageThread(msg) == ""
	if dm && !wholeDM && item == nil && len(targets) == 0 {
		return unclear
	}
	if len(targets) > 1 && !(wholeDM && action == "new_topic") {
		return unclear
	}
	if len(targets) == 1 && item == nil && targets[0].work != "" {
		item, _ = r.store.GetWorkItem(targets[0].work)
	}
	if item != nil && (!owner && item.RequesterOpenID != msg.SenderOpenID || item.TakenOver) {
		return "无法控制该事项，请核对发起人和接管状态。"
	}
	if action == "stop" {
		if len(targets) == 0 && id == "" && r.cancelPendingBatch(msg) {
			return "已停止待处理的任务。"
		}
		if len(targets) == 0 {
			return "当前没有可停止的匹配任务。"
		}
		targets[0].cancel()
		return "已停止对应任务。"
	}
	if action != "new_topic" {
		return unclear
	}

	// 私聊重置会话。群聊只重置已定位的话题，不清空整个群的上下文。
	thread := turn.thread
	workID := ""
	if item != nil {
		workID = item.WorkID
		thread = item.SourceThreadKey
	}
	if !dm && thread == "" && len(targets) == 1 {
		thread = targets[0].message
	}
	if !dm && (thread == "" || (item == nil && len(targets) == 0)) {
		return unclear
	}

	if wholeDM {
		thread = ""
		workID = ""
	}
	if err := r.store.ResetTopic(bot.BotID, msg.ChatID, thread, workID, wholeDM); err != nil {
		return "关闭原话题失败，请稍后重试。"
	}
	if id == "" {
		r.cancelPendingBatch(msg)
	}
	for _, target := range targets {
		target.cancel()
	}
	scope := "chat:" + msg.ChatID + ":"
	if wholeDM {
		r.exec.CloseScopePrefix(bot.BotID, scope)
	} else {
		if workID != "" {
			r.exec.CloseScope(bot.BotID, scope+"work:"+workID)
		}
		if thread != "" {
			r.exec.CloseScope(bot.BotID, scope+"casual:"+thread)
		}
	}
	bucket := contextBucketKey(bot.BotID, msg.ChatID, thread)
	r.ctxBuf.Reset(bucket)
	r.resetMu.Lock()
	r.chatReset[bucket] = time.Now()
	r.resetMu.Unlock()
	return "已开启新话题，后续对话将使用全新上下文。"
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
