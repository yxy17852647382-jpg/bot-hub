package router

import (
	"context"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/feishu"
)

type pendingBatch struct {
	messages []feishu.IncomingMessage
	timer    *time.Timer
	gen      uint64
}

// messageDebouncer merges rapid consecutive messages from the same (bot, chat, sender, thread)
// within `window` into one combined turn so chat bursts don't trigger duplicate LLM runs.
type messageDebouncer struct {
	mu           sync.Mutex
	batches      map[string]*pendingBatch
	window       time.Duration
	baseCtx      context.Context
	closed       bool
	isControlMsg func(feishu.IncomingMessage) bool
	onFlush      func(context.Context, []feishu.IncomingMessage)
}

func newMessageDebouncer(window time.Duration, isControl func(feishu.IncomingMessage) bool, onFlush func(context.Context, []feishu.IncomingMessage)) *messageDebouncer {
	if window < 0 {
		window = 0
	}
	return &messageDebouncer{
		batches:      make(map[string]*pendingBatch),
		window:       window,
		baseCtx:      context.Background(),
		isControlMsg: isControl,
		onFlush:      onFlush,
	}
}

func (d *messageDebouncer) SetBaseContext(ctx context.Context) {
	if ctx == nil {
		return
	}
	d.mu.Lock()
	d.baseCtx = ctx
	d.mu.Unlock()
}

func (d *messageDebouncer) Close() {
	d.mu.Lock()
	d.closed = true
	for k, b := range d.batches {
		if b.timer != nil {
			b.timer.Stop()
		}
		delete(d.batches, k)
	}
	d.mu.Unlock()
}

func (d *messageDebouncer) RemoveByMessageID(botID, chatID, messageID string) {
	if messageID == "" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for k, b := range d.batches {
		if !strings.HasPrefix(k, botID+"|") {
			continue
		}
		if chatID != "" && !strings.HasPrefix(k, botID+"|"+chatID+"|") {
			continue
		}
		filtered := b.messages[:0]
		changed := false
		for _, m := range b.messages {
			if m.MessageID == messageID {
				changed = true
				continue
			}
			filtered = append(filtered, m)
		}
		if changed {
			if len(filtered) == 0 {
				if b.timer != nil {
					b.timer.Stop()
				}
				delete(d.batches, k)
			} else {
				b.messages = filtered
			}
		}
	}
}

// 显式切换 @ 对象即开启下一轮。无 @ 的补充文字或附件不改变当前轮的收件人。
func mentionTargets(msg feishu.IncomingMessage) map[string]struct{} {
	targets := make(map[string]struct{}, len(msg.Mentions))
	for _, m := range msg.Mentions {
		if id := strings.TrimSpace(m.OpenID); id != "" {
			targets["id:"+id] = struct{}{}
		} else if name := strings.TrimSpace(m.Name); name != "" {
			targets["name:"+strings.ToLower(name)] = struct{}{}
		}
	}
	return targets
}

func changesRecipient(pending []feishu.IncomingMessage, next feishu.IncomingMessage) bool {
	if next.ChatType == "p2p" || len(next.Mentions) == 0 {
		return false
	}
	for i := len(pending) - 1; i >= 0; i-- {
		if len(pending[i].Mentions) > 0 {
			return !maps.Equal(mentionTargets(pending[i]), mentionTargets(next))
		}
	}
	return false
}

func batchKey(msg feishu.IncomingMessage) string {
	return msg.BotID + "|" + msg.ChatID + "|" + msg.SenderOpenID + "|" + messageThread(msg)
}

// 显式指令可撤销同一发送人、同一话题内尚未分发的一批消息。
func (d *messageDebouncer) takePending(msg feishu.IncomingMessage) []feishu.IncomingMessage {
	key := batchKey(msg)
	d.mu.Lock()
	defer d.mu.Unlock()
	b := d.batches[key]
	if b == nil || b.messages[len(b.messages)-1].CreateTimeMs > msg.CreateTimeMs {
		return nil
	}
	b.timer.Stop()
	delete(d.batches, key)
	return b.messages
}

func (d *messageDebouncer) Enqueue(msg feishu.IncomingMessage) {
	key := batchKey(msg)
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	ctx := d.baseCtx
	isCtrl := d.isControlMsg != nil && d.isControlMsg(msg)
	if d.window <= 0 || isCtrl {
		// Control messages act as a strict boundary: flush any pending normal batch first, then run control alone.
		var prevMsgs []feishu.IncomingMessage
		if prev, ok := d.batches[key]; ok {
			if prev.timer != nil {
				prev.timer.Stop()
			}
			prevMsgs = prev.messages
			delete(d.batches, key)
		}
		d.mu.Unlock()
		go func() {
			if len(prevMsgs) > 0 {
				d.onFlush(ctx, prevMsgs)
			}
			d.onFlush(ctx, []feishu.IncomingMessage{msg})
		}()
		return
	}

	b, ok := d.batches[key]
	if ok && changesRecipient(b.messages, msg) {
		b.timer.Stop()
		go d.onFlush(ctx, b.messages)
		ok = false
	}
	if !ok {
		b = &pendingBatch{}
		d.batches[key] = b
	}
	b.messages = append(b.messages, msg)
	b.gen++
	myGen := b.gen
	if b.timer != nil {
		b.timer.Stop()
	}
	// 首条纯文本优先响应。附件和已形成的连续消息使用完整合并窗口。
	wait := d.window
	if len(b.messages) == 1 && msg.MessageType == "text" && !strings.Contains(msg.ContentRaw, "downloadCode") {
		wait = min(wait, 500*time.Millisecond)
	}
	b.timer = time.AfterFunc(wait, func() {
		d.mu.Lock()
		cur, exists := d.batches[key]
		if !exists || cur != b || cur.gen != myGen || d.closed {
			d.mu.Unlock()
			return
		}
		delete(d.batches, key)
		msgs := cur.messages
		runCtx := d.baseCtx
		d.mu.Unlock()
		if len(msgs) > 0 {
			d.onFlush(runCtx, msgs)
		}
	})
	d.mu.Unlock()
}

// 历史截止在本轮最早消息之前，避免防抖、排队或乱序到达把后续消息带入上下文。
func historyBeforeMs(batch []feishu.IncomingMessage) int64 {
	before := batch[0].CreateTimeMs
	for _, m := range batch[1:] {
		before = min(before, m.CreateTimeMs)
	}
	return before
}

func mergeBatchMessages(msgs []feishu.IncomingMessage, bot config.BotConfig) feishu.IncomingMessage {
	if len(msgs) == 1 {
		return msgs[0]
	}
	base := msgs[len(msgs)-1]
	var texts []string
	mentioned := false
	for _, m := range msgs {
		// 回复、回执和工作事项共用最后一条真正 @ 本机器人的消息。
		if m.ChatType != "p2p" && (m.ToBot || len(m.Mentions) > 0) {
			if isBotMentioned(m, bot) {
				base, mentioned = m, true
			} else if !mentioned {
				base = m
			}
		}
		if t := strings.TrimSpace(m.Text); t != "" {
			texts = append(texts, t)
		}
	}
	base.Text = strings.Join(texts, "\n")
	return base
}
