package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// 原始卡片仅供审查展示，不把交互回调、附件数据或整份 JSON 传入会话执行链路。
type ReviewCard struct {
	MessageID, ChatID, RootID, ParentID, ThreadID string
	Text                                          string
	UpdatedMS                                     int64
	Deleted                                       bool
}

func (s *UserOAuthStore) ReviewCards(ctx context.Context, token, brand string, ids []string) ([]ReviewCard, error) {
	_, base := oauthDomains(brand)
	q := url.Values{"user_id_type": {"open_id"}, "card_msg_content_type": {"raw_card_content"}, "message_ids": ids}
	res, err := s.doUserJSON(ctx, http.MethodGet, base+"/open-apis/im/v1/messages/mget?"+q.Encode(), token, nil)
	if err != nil {
		return nil, err
	}
	data, _ := res["data"].(map[string]any)
	items, _ := data["items"].([]any)
	var cards []ReviewCard
	for _, raw := range items {
		m, _ := raw.(map[string]any)
		id, _ := m["message_id"].(string)
		chat, _ := m["chat_id"].(string)
		if id == "" || chat == "" {
			continue
		}
		if deleted, _ := m["deleted"].(bool); deleted {
			cards = append(cards, ReviewCard{MessageID: id, ChatID: chat, Deleted: true})
			continue
		}
		if m["msg_type"] != "interactive" {
			continue
		}
		msg, err := parseUserMessage(m, id, "")
		if err != nil || msg == nil {
			continue
		}
		cards = append(cards, ReviewCard{MessageID: id, ChatID: chat, RootID: msg.RootID, ParentID: msg.ParentID, ThreadID: msg.ThreadID,
			Text: reviewCardText(msg.ContentRaw, msg.Mentions), UpdatedMS: parseFeishuTimestampMs(m["update_time"])})
	}
	return cards, nil
}

func (c *BotClient) ReviewCard(ctx context.Context, id string) (ReviewCard, error) {
	req := larkim.NewGetMessageReqBuilder().MessageId(id).CardMsgContentType("raw_card_content").UserIdType("open_id").Build()
	resp, err := c.api.Im.Message.Get(ctx, req)
	if err != nil {
		return ReviewCard{}, err
	}
	if !resp.Success() || resp.Data == nil || len(resp.Data.Items) == 0 || resp.Data.Items[0] == nil {
		return ReviewCard{}, fmt.Errorf("无法读取卡片")
	}
	m := resp.Data.Items[0]
	card := ReviewCard{MessageID: strPtr(m.MessageId), ChatID: strPtr(m.ChatId), RootID: strPtr(m.RootId), ParentID: strPtr(m.ParentId), ThreadID: strPtr(m.ThreadId),
		UpdatedMS: parseFeishuTimestampMs(strPtr(m.UpdateTime)), Deleted: m.Deleted != nil && *m.Deleted}
	if !card.Deleted && m.Body != nil && strPtr(m.MsgType) == "interactive" {
		var mentions []Mention
		for _, mt := range m.Mentions {
			if mt != nil {
				mentions = append(mentions, Mention{OpenID: strPtr(mt.Id), Name: strPtr(mt.Name)})
			}
		}
		card.Text = reviewCardText(strPtr(m.Body.Content), mentions)
	}
	return card, nil
}

func reviewCardText(raw string, mentions []Mention) string {
	var card map[string]any
	if json.Unmarshal([]byte(raw), &card) != nil {
		return ""
	}
	switch nested := card["json_card"].(type) {
	case string:
		var inner map[string]any
		if json.Unmarshal([]byte(nested), &inner) != nil {
			return ""
		}
		card = inner
	case map[string]any:
		card = nested
	}
	if body, ok := card["body"].(map[string]any); ok {
		// 旧版卡片的 body 没有 tag，只有其子元素带 property。
		if body["tag"] == nil {
			body["tag"] = "body"
		}
		var out []string
		for _, key := range []string{"header", "body"} {
			if text := strings.TrimSpace(reviewNode(card[key], mentions, 0)); text != "" {
				out = append(out, text)
			}
		}
		if len(out) > 0 {
			return strings.Join(out, "\n")
		}
	}
	return extractInteractiveCardText(card)
}

// 只遍历可见节点。内联片段保留空格，分栏和列表分行，不重复读取 markdownElements。
func reviewNode(v any, mentions []Mention, depth int) string {
	if depth > 40 {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	node, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	tag, _ := node["tag"].(string)
	p, ok := node["property"].(map[string]any)
	if !ok {
		p = node
	}
	read := func(v any) string { return reviewNode(v, mentions, depth+1) }
	join := func(key, sep string) string {
		nodes, _ := p[key].([]any)
		var parts []string
		for _, n := range nodes {
			if text := read(n); text != "" {
				parts = append(parts, text)
			}
		}
		return strings.Join(parts, sep)
	}
	content, _ := p["content"].(string)
	switch tag {
	case "br":
		return "\n"
	case "hr":
		return "——"
	case "at":
		for _, mt := range mentions {
			if mt.OpenID != "" && mt.OpenID == p["userID"] && mt.Name != "" {
				return "@" + mt.Name
			}
		}
		return ""
	case "img":
		if alt := read(p["alt"]); alt != "" {
			return "[图片：" + alt + "]"
		}
		return "[图片]"
	case "link":
		link := p["url"]
		if obj, ok := link.(map[string]any); ok {
			link = obj["url"]
		}
		href, _ := link.(string)
		if u, err := url.Parse(href); err == nil && u.Host != "" && u.User == nil && (u.Scheme == "https" || u.Scheme == "http") {
			if content == "" || content == href {
				return href
			}
			return "[" + content + "](" + href + ")"
		}
		return content
	case "list":
		return join("items", "\n")
	case "column_set":
		return join("columns", "\n")
	case "table":
		return extractInteractiveCardText(map[string]any{"elements": []any{map[string]any{"tag": "table", "columns": p["columns"], "rows": p["rows"]}}})
	case "button":
		return read(p["text"])
	}
	sep := ""
	if tag == "body" || tag == "column" || tag == "collapsible_panel" || tag == "div" {
		sep = "\n"
	}
	var parts []string
	for _, part := range []string{read(p["header"]), read(p["title"]), content, read(p["text"]), join("fields", "\n"), join("elements", sep)} {
		if part != "" {
			parts = append(parts, part)
		}
	}
	return strings.Join(parts, sep)
}
