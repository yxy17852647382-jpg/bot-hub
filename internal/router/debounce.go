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
}

// messageDebouncer merges rapid consecutive messages from the same (bot, chat, sender, thread)
// within `window` into one combined turn so chat bursts don't trigger duplicate LLM runs.
// @author xiuyu.yi
type messageDebouncer struct {
	mu      sync.Mutex
	batches map[string]*pendingBatch
	window  time.Duration
	onFlush func(context.Context, []feishu.IncomingMessage)
}

func newMessageDebouncer(window time.Duration, onFlush func(context.Context, []feishu.IncomingMessage)) *messageDebouncer {
	if window < 0 {
		window = 0
	}
	return &messageDebouncer{
		batches: make(map[string]*pendingBatch),
		window:  window,
		onFlush: onFlush,
	}
}

func (d *messageDebouncer) Enqueue(msg feishu.IncomingMessage) {
	if d.window <= 0 {
		go d.onFlush(context.Background(), []feishu.IncomingMessage{msg})
		return
	}
	thread := msg.RootID
	if thread == "" {
		thread = msg.ParentID
	}
	key := msg.BotID + "|" + msg.ChatID + "|" + msg.SenderOpenID + "|" + thread

	d.mu.Lock()
	defer d.mu.Unlock()
	b, ok := d.batches[key]
	if !ok {
		b = &pendingBatch{}
		d.batches[key] = b
	}
	b.messages = append(b.messages, msg)
	if b.timer != nil {
		b.timer.Stop()
	}
	b.timer = time.AfterFunc(d.window, func() {
		d.mu.Lock()
		cur, exists := d.batches[key]
		if exists {
			delete(d.batches, key)
		}
		d.mu.Unlock()
		if exists && len(cur.messages) > 0 {
			d.onFlush(context.Background(), cur.messages)
		}
	})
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
