package router

import (
	"context"
	"strings"
	"sync"
	"time"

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

func (d *messageDebouncer) Enqueue(msg feishu.IncomingMessage) {
	thread := msg.RootID
	if thread == "" {
		thread = msg.ParentID
	}
	key := msg.BotID + "|" + msg.ChatID + "|" + msg.SenderOpenID + "|" + thread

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
	b.timer = time.AfterFunc(d.window, func() {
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

func mergeBatchMessages(msgs []feishu.IncomingMessage) feishu.IncomingMessage {
	if len(msgs) == 1 {
		return msgs[0]
	}
	base := msgs[len(msgs)-1]
	var texts []string
	var mentions []feishu.Mention
	seenMention := map[string]struct{}{}
	for _, m := range msgs {
		if t := strings.TrimSpace(m.Text); t != "" {
			texts = append(texts, t)
		}
		for _, mt := range m.Mentions {
			k := mt.OpenID + "|" + mt.Name
			if _, ok := seenMention[k]; !ok {
				seenMention[k] = struct{}{}
				mentions = append(mentions, mt)
			}
		}
	}
	base.Text = strings.Join(texts, "\n")
	base.Mentions = mentions
	return base
}
