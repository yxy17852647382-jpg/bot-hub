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
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
)

const (
	defaultContextBucketCap = 50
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
		chain, _, _ := client.GetReplyChain(ctx, id, 6, "")
		for _, h := range chain {
			if _, ok := exclude[h.MessageID]; ok || r.isRecalled(h.MessageID) || h.CreateTimeMs <= after || h.CreateTimeMs >= before || h.UpdatedMS >= before || !msg.InHistory(h) {
				continue
			}
			exclude[h.MessageID] = struct{}{}
			quoted = append(quoted, h)
			if len(media) < 6 && (h.SenderID == msg.SenderOpenID || h.MessageID == msg.ParentID) && h.ChatID == msg.ChatID && len(feishu.ExtractMediaRefs(h.MessageType, h.ContentRaw)) > 0 {
				media = im.MergeAttachments(media, client.DownloadAttachments(ctx, h.MessageID, h.MessageType, h.ContentRaw, dir))
			}
		}
	}
	sort.SliceStable(quoted, func(i, j int) bool { return quoted[i].CreateTimeMs < quoted[j].CreateTimeMs })
	return r.RedactReviewText(im.FormatHistory(quoted, 6000)), media
}

func (r *Router) recentContext(ctx context.Context, bot config.BotConfig, client im.Client, msg im.IncomingMessage, bucket string, after, before int64, exclude map[string]struct{}, atts []im.Attachment) (string, []im.Attachment) {
	items := r.ctxBuf.Snapshot(bucket)
	// 平台只补当前身份看不到的窗口，已保存的会话历史统一从主会话取。
	rows := msg.RecentHistory(items, after, before, exclude)
	terms := session.Keywords(msg.Text)
	search := len(terms) > 0 && msg.ChatType == "group" && isBotMentioned(msg, bot)
	need := msg.ChatType == "group" && (len(rows) < im.HistoryLimit || search && len(items) < defaultContextBucketCap)
	if msg.ChatType == "p2p" && msg.ConversationID != "" && after == 0 {
		records, _ := r.store.Sessions.History(botScope(bot, msg), msg.ConversationID, 1)
		need = len(records) == 0
	}
	// 正文与历史附件共用一次平台回查。引用链已有条目由 exclude 排除。
	media := msg.ChatType == "group" && msg.Platform == im.PlatformFeishu && sessionThread(msg) != "" && len(atts) < 6 && isBotMentioned(msg, bot) && !im.IsBotSender(msg.SenderType, msg.SenderOpenID)
	notice := ""
	var fetched []im.HistoryMessage
	if (need || media) && client != nil && before > after {
		kind, id := "chat", msg.ChatID
		if msg.ChatType == "group" && msg.ThreadID != "" {
			kind, id = "thread", msg.ThreadID
		}
		hctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		limit := im.HistoryLimit
		if media || search {
			limit = defaultContextBucketCap
		}
		var err error
		fetched, err = client.ListRecentMessages(hctx, kind, id, limit, before)
		cancel()
		if media && err != nil {
			notice = "\n未能补查话题附件。仅依据已收到的材料，不得猜测缺失内容。"
		}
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
	ids := make([]string, 0, len(items))
	for _, h := range items {
		if h.MessageID != "" {
			ids = append(ids, h.MessageID)
		}
	}
	if known, err := r.store.Sessions.KnownIDs(botScope(bot, msg), ids); err == nil {
		for _, id := range known {
			exclude[id] = struct{}{}
		}
	}
	if msg.ChatType == "group" && sessionThread(msg) != "" {
		items = append(items, r.store.PublicThread(bot.BotID, msg.ChatID, sessionThread(msg), msg.SenderOpenID, after, before)...)
	}
	rows = msg.RecentHistory(items, after, before, exclude, terms...)
	if media && len(fetched) > 0 {
		c, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		for _, h := range feishu.PriorMedia(msg, fetched, after, before, exclude, bot.BotOpenID, bot.AppID) {
			if len(atts) >= 6 || c.Err() != nil {
				notice = "\n部分历史附件未取到，如与问题相关请说明。"
				break
			}
			got := client.DownloadAttachments(c, h.MessageID, h.MessageType, h.ContentRaw, r.cfg.AttachmentsDir())
			if len(got) == 0 {
				notice = "\n部分话题附件下载失败，如与问题相关请说明。"
			}
			atts = im.MergeAttachments(atts, got)
		}
		atts = atts[:min(6, len(atts))]
	}
	return r.RedactReviewText(im.FormatHistory(rows, im.HistoryBudget)) + notice, atts
}

func (r *Router) rememberGroupBatch(ctx context.Context, bot config.BotConfig, client im.Client, batch []im.IncomingMessage) {
	for _, bm := range batch {
		text := strings.TrimSpace(bm.Text)
		if text == "" {
			continue
		}
		senderName := strings.TrimSpace(bm.SenderName)
		if senderName == "" {
			if bm.SenderType == "app" {
				senderName = "机器人"
			} else if client != nil && bm.SenderOpenID != "" {
				rCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				senderName = client.ResolveUserNameInChat(rCtx, bm.ChatID, bm.SenderOpenID)
				cancel()
			} else {
				senderName = bm.SenderOpenID
			}
		}
		bucketKey := contextBucketKey(bot.BotID, bm.ChatID, conversationThread(bm))
		r.ctxBuf.Remember(bucketKey, im.HistoryMessage{
			MessageID:    bm.MessageID,
			ParentID:     bm.ParentID,
			RootID:       bm.RootID,
			ThreadID:     bm.ThreadID,
			SenderID:     bm.SenderOpenID,
			SenderName:   senderName,
			SenderType:   bm.SenderType,
			MessageType:  bm.MessageType,
			Text:         text,
			CreateTimeMs: bm.CreateTimeMs,
		})
	}
}
