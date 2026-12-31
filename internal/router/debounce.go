package router

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
)

type pendingBatch struct {
	im.Burst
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

// 收件策略不允许独立接单的消息，只能补入尚未提交的同人点名批次。
func (d *messageDebouncer) enqueue(msg im.IncomingMessage, bot config.BotConfig, supplementOnly bool) bool {
	key := batchKey(msg)
	ctrl := (d.isControlMsg != nil && d.isControlMsg(msg)) || msg.SenderOpenID == "" || im.IsBotSender(msg.SenderType, msg.SenderOpenID) || (msg.ParentID != "" && sessionThread(msg) == "")
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return false
	}
	ctx := d.baseCtx
	b := d.batches[key]
	now := time.Now()
	if b != nil && (ctrl || !b.Accepts(msg, now) || b.messages[0].SenderType != msg.SenderType || (supplementOnly && len(msg.Mentions) > 0)) {
		b.timer.Stop()
		delete(d.batches, key)
		go d.onFlush(ctx, b.messages)
		b = nil
	}
	if supplementOnly && (b == nil || len(msg.Mentions) > 0 || !isBotMentioned(b.messages[0], bot)) {
		return false
	}
	if ctrl || d.window <= 0 {
		go d.onFlush(ctx, []im.IncomingMessage{msg})
		return true
	}
	if b == nil {
		b = &pendingBatch{}
	}
	b.messages = append(b.messages, msg)
	b.Add(msg, now, msg.MediaOnly(), d.window)
	d.armLocked(key, b, time.Until(b.Until))
	return true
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
	for _, m := range msgs {
		if m.ChatType == "group" && isBotMentioned(m, bot) {
			base.ToBot = true
			base.Mentions = m.Mentions
		}
		if t := strings.TrimSpace(m.Text); t != "" {
			texts = append(texts, t)
		}
	}
	base.Text = strings.Join(texts, "\n")
	return base
}
