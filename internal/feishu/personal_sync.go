package feishu

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// 飞书搜索跨页时可能截断或漏掉整页。满页就缩短时间窗，秒级窗口再翻页，边界按消息编号去重。
func (s *UserOAuthStore) searchMessageIDs(ctx context.Context, token, base, kind string, start, end int64) ([]string, error) {
	body := map[string]any{
		"query": "", "chat_type": kind + "_chat",
		"start_time": strconv.FormatInt(start, 10), "end_time": strconv.FormatInt(end, 10),
	}
	var ids []string
	page := ""
	for {
		path := base + "/open-apis/search/v2/message?user_id_type=open_id&page_size=50"
		if page != "" {
			path += "&page_token=" + url.QueryEscape(page)
		}
		res, err := s.doUserJSON(ctx, http.MethodPost, path, token, body)
		if err != nil {
			return ids, err
		}
		data, ok := res["data"].(map[string]any)
		if !ok {
			return ids, fmt.Errorf("飞书消息搜索返回无效数据")
		}
		items, ok := data["items"].([]any)
		if !ok && data["items"] != nil {
			return ids, fmt.Errorf("飞书消息列表格式错误")
		}
		for _, item := range items {
			mid, _ := item.(string)
			if mid == "" {
				return ids, fmt.Errorf("飞书消息搜索缺少消息编号")
			}
			ids = append(ids, mid)
		}
		more, _ := data["has_more"].(bool)
		if (len(ids) >= 50 || more) && end-start > 1 {
			mid := start + (end-start)/2
			left, e1 := s.searchMessageIDs(ctx, token, base, kind, start, mid)
			right, e2 := s.searchMessageIDs(ctx, token, base, kind, mid, end)
			return append(left, right...), errors.Join(e1, e2)
		}
		if len(ids) >= 100 {
			return ids, fmt.Errorf("飞书消息过于密集，无法确认该秒内所有消息均已获取")
		}
		if !more {
			return ids, nil
		}
		next, _ := data["page_token"].(string)
		if next == "" || next == page || len(items) == 0 {
			return ids, fmt.Errorf("飞书消息搜索分页中断")
		}
		page = next
	}
}

// 批量读取前跳过已处理的消息。批量结果缺项时逐条核实，不能把取详情失败当作没有新消息。
func (s *UserOAuthStore) SearchPersonalMessages(ctx context.Context, token, brand, kind string, start, end int64, seen func(string) bool) ([]UserSearchMessage, error) {
	_, base := oauthDomains(brand)
	ids, searchErr := s.searchMessageIDs(ctx, token, base, kind, start, end)
	unique := make(map[string]bool)
	pending := make([]string, 0, len(ids))
	for _, id := range ids {
		if !unique[id] && !seen(id) {
			pending = append(pending, id)
		}
		unique[id] = true
	}

	var out []UserSearchMessage
	var detailErr error
	for batch := range slices.Chunk(pending, 50) {
		params := url.Values{"user_id_type": {"open_id"}, "with_sender_name": {"true"}, "message_ids": batch}
		res, err := s.doUserJSON(ctx, http.MethodGet, base+"/open-apis/im/v1/messages/mget?"+params.Encode(), token, nil)
		if err != nil {
			return out, errors.Join(searchErr, fmt.Errorf("批量读取消息失败: %w", err))
		}
		data, _ := res["data"].(map[string]any)
		items, _ := data["items"].([]any)
		byID := make(map[string]map[string]any, len(items))
		for _, raw := range items {
			item, _ := raw.(map[string]any)
			id, _ := item["message_id"].(string)
			byID[id] = item
		}
		for _, id := range batch {
			var msg *UserSearchMessage
			var err error
			if item := byID[id]; item != nil {
				msg, err = parseUserMessage(item, id, kind)
			} else {
				msg, err = s.getMessageDetailAsUser(ctx, token, base, id, kind)
			}
			if err != nil {
				detailErr = fmt.Errorf("读取消息详情失败: %w", err)
				continue
			}
			if msg != nil {
				out = append(out, *msg)
			}
		}
	}
	return out, errors.Join(searchErr, detailErr)
}

// 免打扰属于个人账号，必须用本人的授权读取。未返回状态的会话暂不处理，保留游标重试。
func (s *UserOAuthStore) MutedChats(ctx context.Context, token, brand string, ids []string) (map[string]bool, error) {
	_, base := oauthDomains(brand)
	status := make(map[string]bool, len(ids))
	for batch := range slices.Chunk(ids, 50) {
		res, err := s.doUserJSON(ctx, http.MethodPost, base+"/open-apis/im/v1/chat_user_setting/batch_get_mute_status", token, map[string]any{"chat_ids": batch})
		if err != nil {
			return status, err
		}
		data, _ := res["data"].(map[string]any)
		items, _ := data["items"].([]any)
		for _, raw := range items {
			item, _ := raw.(map[string]any)
			id, _ := item["chat_id"].(string)
			if muted, ok := item["is_muted"].(bool); ok && id != "" {
				status[id] = muted
			}
		}
	}
	if len(status) != len(ids) {
		return status, fmt.Errorf("部分会话未返回免打扰状态")
	}
	return status, nil
}

// 群名仅用于展示，查不到时仍需保留消息。
func (s *UserOAuthStore) GroupNames(ctx context.Context, token, brand string, ids []string) map[string]string {
	_, base := oauthDomains(brand)
	names := make(map[string]string, len(ids))
	for batch := range slices.Chunk(ids, 50) {
		res, err := s.doUserJSON(ctx, http.MethodPost, base+"/open-apis/im/v1/chats/batch_query?user_id_type=open_id", token, map[string]any{"chat_ids": batch})
		if err != nil {
			break
		}
		data, _ := res["data"].(map[string]any)
		items, _ := data["items"].([]any)
		for _, raw := range items {
			item, _ := raw.(map[string]any)
			id, _ := item["chat_id"].(string)
			name, _ := item["name"].(string)
			if id != "" && strings.TrimSpace(name) != "" {
				names[id] = name
			}
		}
	}
	return names
}
