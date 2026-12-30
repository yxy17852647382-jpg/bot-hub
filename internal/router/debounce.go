package router

import (
	"context"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
)

type pendingBatch struct {
	messages []im.IncomingMessage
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
	isControlMsg func(im.IncomingMessage) bool
	onFlush      func(context.Context, []im.IncomingMessage)
}

func newMessageDebouncer(window time.Duration, isControl func(im.IncomingMessage) bool, onFlush func(context.Context, []im.IncomingMessage)) *messageDebouncer {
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
func mentionTargets(msg im.IncomingMessage) map[string]struct{} {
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

func changesRecipient(pending []im.IncomingMessage, next im.IncomingMessage) bool {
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

func batchKey(msg im.IncomingMessage) string {
	return msg.BotID + "|" + msg.ChatID + "|" + msg.SenderOpenID + "|" + messageThread(msg)
}

func (d *messageDebouncer) popLocked(key string, before int64) []im.IncomingMessage {
	b := d.batches[key]
	if b == nil || b.messages[len(b.messages)-1].CreateTimeMs > before {
		return nil
	}
	b.timer.Stop()
	delete(d.batches, key)
	return b.messages
}

func (d *messageDebouncer) takePending(msg im.IncomingMessage) []im.IncomingMessage {
	key := batchKey(msg)
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.popLocked(key, msg.CreateTimeMs)
}

func (d *messageDebouncer) armLocked(key string, b *pendingBatch, wait time.Duration) {
	b.gen++
	gen := b.gen
	if b.timer != nil {
		b.timer.Stop()
	}
	d.batches[key] = b
	b.timer = time.AfterFunc(wait, func() {
		d.mu.Lock()
		if d.closed || d.batches[key] != b || b.gen != gen {
			d.mu.Unlock()
			return
		}
		delete(d.batches, key)
		items, ctx := b.messages, d.baseCtx
		d.mu.Unlock()
		d.onFlush(ctx, items)
	})
}

func (d *messageDebouncer) Enqueue(msg im.IncomingMessage) {
	key := batchKey(msg)
	ctrl := d.isControlMsg != nil && d.isControlMsg(msg)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return
	}
	ctx := d.baseCtx
	b := d.batches[key]
	if b != nil && (ctrl || changesRecipient(b.messages, msg)) {
		b.timer.Stop()
		delete(d.batches, key)
		go d.onFlush(ctx, b.messages)
		b = nil
	}
	if b == nil {
		b = &pendingBatch{}
	}
	b.messages = append(b.messages, msg)
	wait := d.window
	if ctrl {
		wait = 0
	} else if len(b.messages) == 1 && msg.MessageType == "text" && !strings.Contains(msg.ContentRaw, "downloadCode") {
		wait = min(wait, 500*time.Millisecond)
	}
	if wait <= 0 {
		if b.timer != nil {
			b.timer.Stop()
		}
		delete(d.batches, key)
		go d.onFlush(ctx, b.messages)
		return
	}
	d.armLocked(key, b, wait)
}

// 历史截止在本轮最早消息之前，避免防抖、排队或乱序到达把后续消息带入上下文。
func historyBeforeMs(batch []im.IncomingMessage) int64 {
	before := batch[0].CreateTimeMs
	for _, m := range batch[1:] {
		before = min(before, m.CreateTimeMs)
	}
	return before
}

func mergeBatchMessages(msgs []im.IncomingMessage, bot config.BotConfig) im.IncomingMessage {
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
