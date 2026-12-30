package router

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
)

const (
	defaultContextBucketCap = 20
	maxContextBuckets       = 256
)

// 只缓存机器人实际收到的群聊和话题消息，按范围滚动保留，供平台回查缺失时补充。
type groupContextBuffer struct {
	mu      sync.Mutex
	buckets map[string][]im.HistoryMessage
	touched map[string]uint64
	seq     uint64
	cap     int
}

func newGroupContextBuffer(bucketCap int) *groupContextBuffer {
	if bucketCap <= 0 {
		bucketCap = defaultContextBucketCap
	}
	return &groupContextBuffer{
		buckets: make(map[string][]im.HistoryMessage),
		touched: make(map[string]uint64),
		cap:     bucketCap,
	}
}

func contextBucketKey(botID, chatID, rootID string) string {
	if rootID != "" {
		return fmt.Sprintf("thread:%s:%s:%s", botID, chatID, rootID)
	}
	return fmt.Sprintf("chat:%s:%s", botID, chatID)
}

func (b *groupContextBuffer) Remember(bucketKey string, msg im.HistoryMessage) {
	if b == nil || bucketKey == "" || strings.TrimSpace(msg.Text) == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	list := b.buckets[bucketKey]
	if msg.MessageID != "" {
		for _, existing := range list {
			if existing.MessageID == msg.MessageID {
				return
			}
		}
	}
	b.seq++
	list = append(list, msg)
	if len(list) > b.cap {
		list = list[len(list)-b.cap:]
	}
	b.buckets[bucketKey] = list
	b.touched[bucketKey] = b.seq
	if len(b.buckets) > maxContextBuckets {
		oldestKey := ""
		var oldestSeq uint64
		for k, ts := range b.touched {
			if oldestKey == "" || ts < oldestSeq {
				oldestKey = k
				oldestSeq = ts
			}
		}
		if oldestKey != "" && oldestKey != bucketKey {
			delete(b.buckets, oldestKey)
			delete(b.touched, oldestKey)
		}
	}
}

func (b *groupContextBuffer) Snapshot(bucketKey string) []im.HistoryMessage {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.buckets[bucketKey])
}

func (b *groupContextBuffer) RemoveByMessageID(botID, chatID, messageID string) {
	if b == nil || messageID == "" {
		return
	}
	chatPrefix := fmt.Sprintf("chat:%s:%s", botID, chatID)
	threadPrefix := fmt.Sprintf("thread:%s:%s:", botID, chatID)

	b.mu.Lock()
	defer b.mu.Unlock()
	for k, list := range b.buckets {
		if chatID != "" && k != chatPrefix && !strings.HasPrefix(k, threadPrefix) {
			continue
		}
		filtered := list[:0]
		changed := false
		for _, it := range list {
			if it.MessageID == messageID {
				changed = true
				continue
			}
			filtered = append(filtered, it)
		}
		if changed {
			if len(filtered) == 0 {
				delete(b.buckets, k)
				delete(b.touched, k)
			} else {
				b.buckets[k] = filtered
			}
		}
	}
}

func (b *groupContextBuffer) Reset(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.buckets, key)
	delete(b.touched, key)
}

// 引用与主帖单独保留，不受最近消息条数限制。
func (r *Router) quotedHistory(ctx context.Context, client im.Client, msg im.IncomingMessage, dir string, after, before int64, exclude map[string]struct{}) (string, []im.Attachment) {
	if msg.QuotedText != "" {
		if r.isRecalled(msg.ParentID) {
			return "", nil
		}
		if msg.ParentID != "" {
			exclude[msg.ParentID] = struct{}{}
		}
		return r.RedactReviewText(msg.QuotedText), nil
	}
	if client == nil || (msg.ParentID == "" && msg.RootID == "") {
		return "", nil
	}
	var quoted []im.HistoryMessage
	var media []im.Attachment
	for _, id := range []string{msg.ParentID, msg.RootID} {
		if _, ok := exclude[id]; id == "" || ok || r.isRecalled(id) {
			continue
		}
		chain, atts, _ := client.GetReplyChain(ctx, id, 6, dir)
		prev := len(quoted)
		for _, h := range chain {
			if _, ok := exclude[h.MessageID]; ok || r.isRecalled(h.MessageID) || h.CreateTimeMs <= after || h.CreateTimeMs >= before || h.UpdatedMS >= before || !msg.InHistory(h) {
				continue
			}
			exclude[h.MessageID] = struct{}{}
			quoted = append(quoted, h)
		}
		if len(media) == 0 && len(chain) > 0 && len(chain) == len(quoted)-prev {
			media = atts
		}
	}
	sort.SliceStable(quoted, func(i, j int) bool { return quoted[i].CreateTimeMs < quoted[j].CreateTimeMs })
	return r.RedactReviewText(im.FormatHistory(quoted, 6000)), media
}

func (r *Router) recentContext(ctx context.Context, bot config.BotConfig, client im.Client, msg im.IncomingMessage, bucket string, after, before int64, exclude map[string]struct{}) string {
	items := r.ctxBuf.Snapshot(bucket)
	// 已送达的本机对话可在平台不支持回查或权限不足时补齐上下文。
	prior := r.store.RecentTurns(bot.BotID, msg.ChatID, conversationThread(msg), "", float64(after)/1000, float64(before)/1000, im.HistoryLimit)
	for _, t := range prior {
		items = append(items,
			im.HistoryMessage{MessageID: t.TriggerMessageID, RootID: conversationThread(msg), ThreadID: msg.ThreadID, SenderName: t.SenderName, Text: t.TriggerText, CreateTimeMs: int64(t.CreatedAt * 1000)},
			im.HistoryMessage{MessageID: t.SentMessageID, RootID: conversationThread(msg), ThreadID: msg.ThreadID, SenderName: bot.Name, SenderType: "app", Text: t.ReplyText, CreateTimeMs: int64(t.RepliedAt * 1000)})
	}
	if client != nil && before > after {
		kind, id := "chat", msg.ChatID
		if msg.ChatType == "group" && msg.ThreadID != "" {
			kind, id = "thread", msg.ThreadID
		}
		hctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		fetched, _ := client.ListRecentMessages(hctx, kind, id, im.HistoryLimit, before)
		cancel()
		for _, h := range fetched {
			// 私聊中的管理通知、密钥和审批卡不能进入历史，只从本地已完成的对话恢复机器人回答。
			if msg.ChatType == "p2p" && ((im.IsBotSender(h.SenderType, h.SenderID) && h.SenderID != msg.SenderOpenID) || webCmdRe.MatchString(strings.TrimSpace(h.Text))) {
				continue
			}
			items = append(items, h)
		}
	}
	for _, h := range items {
		if r.isRecalled(h.MessageID) {
			exclude[h.MessageID] = struct{}{}
		}
	}
	rows := msg.RecentHistory(items, after, before, exclude)
	return r.RedactReviewText(im.FormatHistory(rows, im.HistoryBudget))
}
