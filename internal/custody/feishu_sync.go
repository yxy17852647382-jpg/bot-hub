package custody

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// 搜索可能延后收录，按原消息编号去重后只对未处理的消息取详情。
// 长时间离线后分段追赶，避免一次轮询连续请求过多历史页。
const feishuOverlap = 5 * time.Minute
const feishuCatchUp = 30 * time.Minute

func (m *Manager) pollFeishuChannel(ctx context.Context, token, brand string, pc store.PersonalCustodyConfig, kind string, cursor, cutoff float64) ([]feishu.UserSearchMessage, *float64, error) {
	end := int64(cutoff)
	if cursor > 0 {
		end = min(end, int64(cursor)+int64(feishuCatchUp.Seconds()))
	} else {
		cursor = cutoff
	}
	start := max(int64(pc.EnabledAt), int64(cursor)-int64(feishuOverlap.Seconds()))
	if start >= end {
		return nil, nil, nil
	}
	items, err := m.oauth.SearchPersonalMessages(ctx, token, brand, kind, start, end, m.store.IsPersonalMessageSeen)
	chats := make(map[string]bool)
	var ids []string
	for _, item := range items {
		if !chats[item.ChatID] {
			chats[item.ChatID] = true
			ids = append(ids, item.ChatID)
		}
	}
	if pc.ExcludeMuted && len(ids) > 0 {
		muted, muteErr := m.oauth.MutedChats(ctx, token, brand, ids)
		if muteErr != nil {
			err = errors.Join(err, fmt.Errorf("核对免打扰失败: %w", muteErr))
		}
		keep := items[:0]
		for _, item := range items {
			skip, known := muted[item.ChatID]
			if !known {
				continue
			}
			if skip {
				// 仅记录去重键，不保存被过滤消息的正文。关闭过滤后不重放先前跳过的消息。
				if e := m.store.FinishPersonalReceipt(pc.DefaultBotID, item.ChatID, kind, []string{item.MessageID}, "silent", im.RuleSilence("免打扰", "已过滤此会话")); e != nil {
					return nil, nil, e
				}
				continue
			}
			keep = append(keep, item)
		}
		items = keep
	}
	if kind == "group" && len(items) > 0 {
		names := m.oauth.GroupNames(ctx, token, brand, ids)
		for i := range items {
			if name := names[items[i].ChatID]; name != "" {
				items[i].ChatName = name
			}
		}
	}
	if err != nil {
		return items, nil, fmt.Errorf("%s 增量同步未完成: %w", kind, err)
	}
	next := float64(end)
	return items, &next, nil
}

// 仅信任飞书结构化提及中的账号标识，文本里的同名、引用或 @所有人都不授权执行。
func feishuGroupSilence(item feishu.UserSearchMessage, ownerID string, ignoreAll bool) string {
	if item.ChatType == "p2p" {
		return ""
	}
	atAll := false
	for _, mt := range item.Mentions {
		if ownerID != "" && mt.OpenID == ownerID {
			return ""
		}
		if mt.OpenID == "all" || mt.Key == "@_all" || mt.Name == "所有人" {
			atAll = true
		}
	}
	if ignoreAll && atAll {
		return im.RuleSilence("忽略 @所有人", "未单独点名本人")
	}
	if len(item.Mentions) > 0 && !atAll {
		return im.RuleSilence("群聊未点名本人", "消息提及了其他成员，仅记录到对话审查")
	}
	return im.RuleSilence("群聊未点名本人", "普通群消息仅记录到对话审查")
}

// 收信人的群内显示名可能与个人资料不同。只按账号标识确认身份，不改写消息正文。
func feishuRecipient(item feishu.UserSearchMessage, ownerID, fallback string) string {
	if item.ChatType != "group" || ownerID == "" {
		return ""
	}
	for _, mt := range item.Mentions {
		if mt.OpenID == ownerID && mt.Name != "" {
			return mt.Name
		}
	}
	return fallback
}
