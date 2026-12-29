package router

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/agent-bridge/bot-hub/internal/im"
)

const (
	defaultContextBucketCap = 20
	maxContextBuckets       = 256
	defaultHistoryMaxChars  = 6000
)

type bufferedHistoryItem struct {
	seq uint64
	msg im.HistoryMessage
}

// groupContextBuffer 按群聊/话题分桶缓存未 @ 机器人的前置消息，
// 在机器人被触发时一次性注入 Prompt 并按单调序号精确消费，避免误删并发新消息或无限增长。
type groupContextBuffer struct {
	mu      sync.Mutex
	buckets map[string][]bufferedHistoryItem
	touched map[string]uint64
	seq     uint64
	cap     int
}

func newGroupContextBuffer(bucketCap int) *groupContextBuffer {
	if bucketCap <= 0 {
		bucketCap = defaultContextBucketCap
	}
	return &groupContextBuffer{
		buckets: make(map[string][]bufferedHistoryItem),
		touched: make(map[string]uint64),
		cap:     bucketCap,
	}
}

func contextBucketKey(botID, chatID, threadID, rootID string) string {
	if strings.TrimSpace(threadID) != "" && strings.TrimSpace(rootID) != "" {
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
			if existing.msg.MessageID == msg.MessageID {
				return
			}
		}
	}
	b.seq++
	list = append(list, bufferedHistoryItem{seq: b.seq, msg: msg})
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

// 消息入缓存的顺序可能与平台发送顺序不同，只消费本次实际选中的记录。
func (b *groupContextBuffer) SnapshotBefore(bucketKey string, beforeMs int64) ([]im.HistoryMessage, map[uint64]struct{}) {
	if b == nil || bucketKey == "" || beforeMs <= 0 {
		return nil, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []im.HistoryMessage
	selected := make(map[uint64]struct{})
	for _, it := range b.buckets[bucketKey] {
		if it.msg.CreateTimeMs <= 0 || it.msg.CreateTimeMs >= beforeMs {
			continue
		}
		out = append(out, it.msg)
		selected[it.seq] = struct{}{}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].CreateTimeMs < out[j].CreateTimeMs })
	return out, selected
}

func (b *groupContextBuffer) Consume(bucketKey string, selected map[uint64]struct{}) {
	if b == nil || len(selected) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	list := b.buckets[bucketKey]
	kept := list[:0]
	for _, it := range list {
		if _, used := selected[it.seq]; !used {
			kept = append(kept, it)
		}
	}
	if len(kept) == 0 {
		delete(b.buckets, bucketKey)
		delete(b.touched, bucketKey)
		return
	}
	b.buckets[bucketKey] = kept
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
			if it.msg.MessageID == messageID {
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

func (b *groupContextBuffer) Reset(botID, chatID string) {
	if b == nil || chatID == "" {
		return
	}
	chatPrefix := fmt.Sprintf("chat:%s:%s", botID, chatID)
	threadPrefix := fmt.Sprintf("thread:%s:%s:", botID, chatID)

	b.mu.Lock()
	defer b.mu.Unlock()
	for k := range b.buckets {
		if k == chatPrefix || strings.HasPrefix(k, threadPrefix) {
			delete(b.buckets, k)
			delete(b.touched, k)
		}
	}
}

// formatHistoryContext 将历史消息列表按时间正序格式化为紧凑上下文块，
// 超出 maxChars 时优先保留最新的消息。
func formatHistoryContext(items []im.HistoryMessage, excludeIDs map[string]struct{}, maxChars int) string {
	if len(items) == 0 {
		return ""
	}
	if maxChars <= 0 {
		maxChars = defaultHistoryMaxChars
	}
	var lines []string
	for _, it := range items {
		if it.MessageID != "" {
			if _, skip := excludeIDs[it.MessageID]; skip {
				continue
			}
		}
		text := strings.TrimSpace(it.Text)
		if text == "" {
			continue
		}
		name := strings.TrimSpace(it.SenderName)
		if name == "" {
			if it.SenderType == "app" {
				name = "机器人"
			} else {
				name = it.SenderID
			}
		}
		if name == "" {
			name = "成员"
		}
		lines = append(lines, fmt.Sprintf("- %s：%s", name, text))
	}
	if len(lines) == 0 {
		return ""
	}

	// 从最新消息反向累积，保证不超过 maxChars 字符上限
	var kept []string
	totalRunes := 0
	for i := len(lines) - 1; i >= 0; i-- {
		lineRunes := len([]rune(lines[i])) + 1
		if totalRunes+lineRunes > maxChars && len(kept) > 0 {
			break
		}
		if lineRunes > maxChars {
			runes := []rune(lines[i])
			kept = append(kept, string(runes[:maxChars])+"…")
			break
		}
		kept = append(kept, lines[i])
		totalRunes += lineRunes
	}
	for i, j := 0, len(kept)-1; i < j; i, j = i+1, j-1 {
		kept[i], kept[j] = kept[j], kept[i]
	}
	return "【群聊/话题前置上下文（仅供参考）】\n" + strings.Join(kept, "\n")
}

// formatReplyChain 将引用回复链按时间正序格式化为文本。
func formatReplyChain(chain []im.HistoryMessage) string {
	if len(chain) == 0 {
		return ""
	}
	if len(chain) == 1 {
		return strings.TrimSpace(chain[0].Text)
	}
	var lines []string
	for i, it := range chain {
		text := strings.TrimSpace(it.Text)
		if text == "" {
			continue
		}
		name := strings.TrimSpace(it.SenderName)
		if name == "" {
			if it.SenderType == "app" {
				name = "机器人"
			} else {
				name = it.SenderID
			}
		}
		if name == "" {
			name = "成员"
		}
		lines = append(lines, fmt.Sprintf("%d. [%s] %s", i+1, name, text))
	}
	return strings.Join(lines, "\n")
}
