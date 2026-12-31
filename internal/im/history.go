package im

import (
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const HistoryLimit = 15
const HistoryBudget = 12000

// 同一会话里的其他成员也能提供上下文。发言权限和后续消息是否替代当前请求仍由各入口判断。
func (m IncomingMessage) InHistory(h HistoryMessage) bool {
	if h.ChatID != "" && h.ChatID != m.ChatID {
		return false
	}
	if m.ChatType == "p2p" {
		return true
	}
	if m.RootID != "" && h.RootID != "" && h.RootID != m.RootID {
		return false
	}
	if m.ThreadID != "" && h.ThreadID != "" {
		return m.ThreadID == h.ThreadID
	}
	root := m.RootID
	if root == "" {
		root = m.ThreadID
	}
	if root == "" {
		root = m.ParentID
	}
	if root == "" {
		return h.RootID == "" && h.ParentID == "" && h.ThreadID == ""
	}
	return h.MessageID == root || h.RootID == root || h.ParentID == root || (m.ParentID != "" && h.MessageID == m.ParentID)
}

// 先放本地消息，再放平台回查结果。同一消息优先采用平台正文，撤回和超出时间边界的消息不回填。
func (m IncomingMessage) RecentHistory(items []HistoryMessage, after, before int64, exclude map[string]struct{}, terms ...string) []HistoryMessage {
	index := make(map[string]int)
	var rows []HistoryMessage
	for _, h := range items {
		if _, skip := exclude[h.MessageID]; skip || (m.MessageID != "" && h.MessageID == m.MessageID) || !m.InHistory(h) {
			continue
		}
		if h.CreateTimeMs <= after || h.CreateTimeMs >= before || h.UpdatedMS >= before || h.SenderType == "system" || strings.TrimSpace(h.Text) == "" {
			continue
		}
		if h.MessageID != "" {
			if i, ok := index[h.MessageID]; ok {
				if h.SenderName == "" {
					h.SenderName = rows[i].SenderName
				}
				rows[i] = h
				continue
			}
			index[h.MessageID] = len(rows)
		}
		rows = append(rows, h)
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].CreateTimeMs < rows[j].CreateTimeMs })
	// 窗口内优先保留主帖和本轮直接引用，按时间补足其余消息。
	if drop := len(rows) - HistoryLimit; drop > 0 {
		// 给较早的相关讨论保留最多三个位置。先做权限、时间和撤回过滤，再选关键词。
		pins := map[int]bool{}
		for i := drop - 1; i >= 0 && len(pins) < 3 && len(terms) > 0; i-- {
			body := strings.ToLower(rows[i].Text)
			for _, word := range terms {
				if len([]rune(word)) >= 3 && strings.Contains(body, word) {
					pins[i] = true
					break
				}
			}
		}
		keep := rows[:0]
		for i, h := range rows {
			pinned := h.MessageID != "" && (h.MessageID == m.RootID || h.MessageID == m.ParentID)
			if !pinned && !pins[i] && drop > 0 {
				drop--
				continue
			}
			keep = append(keep, h)
		}
		rows = keep
	}
	return rows
}

// 每条消息占一行。给长消息保留首尾，避免一张长卡片挤掉同话题的其他发言。
func FormatHistory(rows []HistoryMessage, budget int) string {
	var lines []string
	senders := map[string]string{}
	for _, h := range rows {
		name := strings.TrimSpace(h.SenderName)
		if name == "" || name == h.SenderID {
			name = "成员"
			if IsBotSender(h.SenderType, h.SenderID) {
				name = "机器人"
			}
		}
		name = strings.Join(strings.Fields(name), " ")
		if h.MessageID != "" {
			senders[h.MessageID] = name
		}
		if to := senders[h.ParentID]; to != "" {
			name += " 回复 " + to
		}
		text := strings.ReplaceAll(strings.TrimSpace(h.Text), "\n", "\u2028")
		lines = append(lines, fmt.Sprintf("[%s] %s：%s", time.UnixMilli(h.CreateTimeMs).Format("01-02 15:04:05"), name, text))
	}
	return LimitHistory(strings.Join(lines, "\n"), budget)
}

// 同一份历史按分流、执行各自的预算裁剪。短消息节省的字数分给长消息。
func LimitHistory(history string, budget int) string {
	if budget <= 0 || history == "" {
		return ""
	}
	if utf8.RuneCountInString(history) <= budget {
		return history
	}
	lines := strings.Split(history, "\n")
	if len(lines) > (budget+1)/2 {
		lines = lines[len(lines)-(budget+1)/2:]
	}
	order := make([]int, len(lines))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool {
		return utf8.RuneCountInString(lines[order[i]]) < utf8.RuneCountInString(lines[order[j]])
	})
	remaining := budget - len(lines) + 1
	for i, idx := range order {
		n := remaining / (len(lines) - i)
		runes := []rune(lines[idx])
		if len(runes) > n {
			tail := n / 4
			lines[idx] = string(runes[:n-tail-1]) + "…" + string(runes[len(runes)-tail:])
		}
		remaining -= min(n, len(runes))
	}
	return strings.Join(lines, "\n")
}
