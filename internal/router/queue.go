package router

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
)

// CC core/engine.go 的忙碌队列上限，复用已登记的轮次，不另建内存任务队列。
const maxQueuedMessages = session.MaxQueued

func (r *Router) queueDepth(t *activeTurn) int {
	r.runMu.Lock()
	defer r.runMu.Unlock()
	n := 0
	for _, other := range r.turns {
		if other == t {
			break
		}
		if other.detached || other.bot != t.bot || other.chat != t.chat || !turnDependsOn(t, other) {
			continue
		}
		n++
	}
	return n
}

func (r *Router) queueSummary(bot config.BotConfig, msg im.IncomingMessage) string {
	sc := botScope(bot, msg)
	c, _ := r.store.Sessions.Active(sc)
	if c == nil {
		return "当前会话没有待处理任务。"
	}
	r.runMu.Lock()
	defer r.runMu.Unlock()
	running, queued := 0, 0
	for _, t := range r.turns {
		if t.detached || t.conv != c.ID || t.bot != bot.BotID || t.chat != msg.ChatID {
			continue
		}
		if t.queued {
			queued++
		} else {
			running++
		}
	}
	return fmt.Sprintf("当前会话处理中 %d 条，排队 %d/%d 条。/bg list 查看其他工作。", running, queued, maxQueuedMessages)
}

func isSupplement(text string) bool {
	fields := strings.Fields(text)
	return len(fields) > 0 && (fields[0] == "/ps" || fields[0] == "/btw")
}

// 裁剪自 CC core/busy_steer.go。先登记再回执，收件、判断和执行共用本轮的通知标识。
func (r *Router) waitHook(ctx context.Context, t *activeTurn, m im.IncomingMessage) session.WaitHook {
	notified := m.Recovered || m.ConversationID != ""
	return func(stage string) (func(), error) {
		r.runMu.Lock()
		n := 0
		for _, other := range r.turns {
			if other != t && other.queued && other.bot == t.bot && other.chat == t.chat && turnDependsOn(t, other) {
				n++
			}
		}
		if n >= session.MaxQueued {
			r.runMu.Unlock()
			return nil, session.ErrQueueFull
		}
		t.queued = true
		r.runMu.Unlock()
		done := func() { r.runMu.Lock(); t.queued = false; r.runMu.Unlock() }
		labels := map[string]string{"main": "主模型", "read": "只读", "write": "写入", "session": "同一会话"}
		_ = r.store.MarkQueued(m.BotID, m.MessageID, "排队中 · "+labels[stage])
		if notified || ctx.Err() != nil || r.isRecalled(m.MessageID) {
			return done, nil
		}
		text := "📬 消息已收到，处理完上一条后继续。"
		if stage != "session" {
			text = "📬 消息已收到，当前任务较多，正在排队处理。"
		}
		if n > 0 {
			text = fmt.Sprintf("📬 已收到，前面已有 %d 条消息排队。", n)
		}
		if isSupplement(m.Text) {
			text = "补充已排队，当前工作结束后继续处理。"
		}
		b, ok := r.cfg.BotByID(m.BotID)
		if !ok || !b.IsEnabled() || !r.cfg.PolicySnapshot().Enabled || im.IsBotSender(m.SenderType, m.SenderOpenID) ||
			(m.ChatType != "p2p" && !isBotMentioned(m, b)) || r.groupGate(b, m, b.GroupFor(m.ChatID).Role) != "" {
			return done, nil
		}
		notified = true
		bounded, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		_, _ = r.replyHelper(bounded, r.BotClient(b.BotID), m, text, m.ChatType != "p2p")
		return done, nil
	}
}
func (r *Router) waitQueued(ctx context.Context, t *botTurn, n int) (bool, bool) {
	if n > 0 {
		done, err := session.BeginWait(ctx, "session")
		if err != nil {
			return false, false
		}
		defer done()
	}
	return r.waitTurnWithState(ctx, t.active)
}
