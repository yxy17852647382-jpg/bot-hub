package custody

import (
	"context"

	"github.com/agent-bridge/bot-hub/internal/dingtalk"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
)

// 取消息的身份与发言资格分开。只合并本人可见的同一会话，其他发言人不获得发起任务的权限。
func (m *Manager) personalHistory(msg im.IncomingMessage, before int64, owner, ownerName string, items []im.HistoryMessage) string {
	rows := msg.RecentHistory(items, 0, before, nil)
	for i, h := range rows {
		if owner != "" && h.SenderID == owner {
			rows[i].SenderName = ownerName + "（本人）"
		}
	}
	return m.router.RedactReviewText(im.FormatHistory(rows, im.HistoryBudget))
}

func (m *Manager) feishuContext(ctx context.Context, tok, brand string, latest feishu.UserSearchMessage, before int64, owner, ownerName string, polled, recent []feishu.UserSearchMessage) string {
	msg := im.IncomingMessage{ChatID: latest.ChatID, ChatType: latest.ChatType, MessageID: latest.MessageID, RootID: latest.RootID, ParentID: latest.ParentID, ThreadID: latest.ThreadID}
	var items []im.HistoryMessage
	found := map[string]bool{}
	add := func(h feishu.UserSearchMessage) {
		if h.ChatID != msg.ChatID || h.Text == "" {
			return
		}
		found[h.MessageID] = true
		items = append(items, im.HistoryMessage{UpdatedMS: h.UpdatedMS, ChatID: h.ChatID, MessageID: h.MessageID, RootID: h.RootID, ThreadID: h.ThreadID, ParentID: h.ParentID, SenderID: h.SenderOpenID, SenderName: h.SenderName, SenderType: h.SenderType, CreateTimeMs: h.CreateTimeMs, Text: h.Text})
	}
	for _, h := range polled {
		add(h)
	}
	for _, h := range recent {
		add(h)
	}
	for _, id := range []string{msg.RootID, msg.ParentID} {
		if id != "" && !found[id] {
			if ref := m.oauth.HistoryMessageAsUser(ctx, tok, brand, msg.ChatID, id); ref != nil {
				add(*ref)
			}
		}
	}
	return m.personalHistory(msg, before, owner, ownerName, items)
}

func (m *Manager) dingTalkContext(latest dingtalk.DWSMessage, before int64, owner, ownerName string, recent []dingtalk.DWSMessage) string {
	msg := im.IncomingMessage{ChatID: latest.ChatID, ChatType: latest.ChatType, MessageID: latest.MessageID, RootID: latest.RootID, ParentID: latest.ParentID}
	var items []im.HistoryMessage
	for _, h := range recent {
		items = append(items, im.HistoryMessage{ChatID: h.ChatID, MessageID: h.MessageID, RootID: h.RootID, ParentID: h.ParentID, SenderID: h.SenderID, SenderName: h.SenderName, SenderType: h.SenderType, CreateTimeMs: h.CreateMs, Text: h.Text})
	}
	return m.personalHistory(msg, before, owner, ownerName, items)
}
