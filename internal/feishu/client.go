package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agent-bridge/bot-hub/internal/im"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	larkcontact "github.com/larksuite/oapi-sdk-go/v3/service/contact/v3"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

type IncomingMessage = im.IncomingMessage
type Mention = im.Mention
type CardAction = im.CardAction
type ChatSummary = im.ChatSummary

type BotClient struct {
	BotID     string
	AppID     string
	AppSecret string
	Brand     string

	api *lark.Client
	ws  *larkws.Client

	connected atomic.Bool
	connMu    sync.RWMutex
	connState string // "disconnected" | "connecting" | "connected" | "reconnecting"
	connSince int64
	connErr   string

	nameCache     sync.Map // open_id or app_id -> display name
	chatCache     sync.Map // chat_id -> chat name
	chatMembersAt sync.Map // chat_id -> time.Time (last member list sync)
	listDenyUntil sync.Map // containerType:containerID -> time.Time (24h cooldown on permission error)
	msgChatCache  sync.Map // message_id -> chat_id (group chats)

	rosterMu   sync.RWMutex
	groupBots  map[string][]im.GroupBot
	chatRoster map[string]map[string]string // 群 ID → 成员 ID → 群内昵称
	selfOpenID string

	tatMu    sync.Mutex
	tatToken string
	tatExp   time.Time

	onMessage       func(context.Context, IncomingMessage)
	onCardAction    func(context.Context, CardAction) (string, map[string]any)
	onMessageRecall func(botID, chatID, messageID string)
}

func NewBotClient(botID, appID, appSecret, brand string) *BotClient {
	opts := []lark.ClientOptionFunc{}
	if strings.EqualFold(brand, "lark") {
		opts = append(opts, lark.WithOpenBaseUrl(lark.LarkBaseUrl))
	}
	var api *lark.Client
	if appID != "" && appSecret != "" {
		api = lark.NewClient(appID, appSecret, opts...)
	}
	return &BotClient{
		BotID:      botID,
		AppID:      appID,
		AppSecret:  appSecret,
		Brand:      brand,
		api:        api,
		chatRoster: make(map[string]map[string]string),
	}
}

func (c *BotClient) Platform() string {
	return im.PlatformFeishu
}

func (c *BotClient) IsConnected() bool {
	return c.connected.Load()
}

func (c *BotClient) ConnectionInfo() (state string, connected bool, connectedAt int64, lastErr string) {
	c.connMu.RLock()
	defer c.connMu.RUnlock()
	st := c.connState
	if st == "" {
		st = "disconnected"
	}
	return st, c.connected.Load(), c.connSince, c.connErr
}

func (c *BotClient) setConnState(state string, isConn bool, errMsg string) {
	c.connected.Store(isConn)
	c.connMu.Lock()
	c.connState = state
	if isConn {
		c.connSince = time.Now().Unix()
		c.connErr = ""
	} else if errMsg != "" {
		c.connErr = errMsg
	}
	c.connMu.Unlock()
}

func (c *BotClient) SetHandlers(
	onMsg func(context.Context, IncomingMessage),
	onCard func(context.Context, CardAction) (string, map[string]any),
) {
	c.onMessage = onMsg
	c.onCardAction = onCard
}

// SetRecallHandler 注册飞书消息撤回回调，用于同步清理前置上下文缓冲。
func (c *BotClient) SetRecallHandler(onRecall func(botID, chatID, messageID string)) {
	c.onMessageRecall = onRecall
}

func (c *BotClient) eventDispatcher() *dispatcher.EventDispatcher {
	disp := dispatcher.NewEventDispatcher("", "")
	// 平台通知只确认接收，不触发消息路由、群配置或审查记录。
	disp.OnP2MessageReactionCreatedV1(func(context.Context, *larkim.P2MessageReactionCreatedV1) error { return nil })
	disp.OnP2MessageReactionDeletedV1(func(context.Context, *larkim.P2MessageReactionDeletedV1) error { return nil })
	disp.OnP2ChatMemberBotAddedV1(func(context.Context, *larkim.P2ChatMemberBotAddedV1) error { return nil })
	disp.OnP2ChatAccessEventBotP2pChatEnteredV1(func(context.Context, *larkim.P2ChatAccessEventBotP2pChatEnteredV1) error { return nil })

	return disp.
		OnP2MessageReceiveV1(func(evCtx context.Context, ev *larkim.P2MessageReceiveV1) error {
			if ev == nil || ev.Event == nil || ev.Event.Message == nil {
				return nil
			}
			msg := parseIncoming(c.BotID, ev.Event)

			if msg.ChatType != "p2p" && msg.MessageID != "" && msg.ChatID != "" {
				c.msgChatCache.Store(msg.MessageID, msg.ChatID)
			}
			for _, mt := range msg.Mentions {
				if mt.OpenID != "" && mt.Name != "" && !strings.HasPrefix(mt.Name, "ou_") {
					c.nameCache.Store(mt.OpenID, mt.Name)
					if msg.ChatType != "p2p" && msg.ChatID != "" {
						c.recordChatMember(msg.ChatID, mt.Name, mt.OpenID)
					}
				}
			}
			if c.onMessage != nil {
				go c.onMessage(context.Background(), msg)
			}
			return nil
		}).
		OnP2MessageRecalledV1(func(evCtx context.Context, ev *larkim.P2MessageRecalledV1) error {
			if ev == nil || ev.Event == nil || c.onMessageRecall == nil {
				return nil
			}
			mid := strPtr(ev.Event.MessageId)
			cid := strPtr(ev.Event.ChatId)
			if mid != "" {
				c.onMessageRecall(c.BotID, cid, mid)
			}
			return nil
		}).
		OnP2CardActionTrigger(func(evCtx context.Context, ev *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
			if ev == nil || ev.Event == nil || c.onCardAction == nil {
				return &callback.CardActionTriggerResponse{}, nil
			}
			act := CardAction{
				BotID:       c.BotID,
				ActionValue: map[string]any{},
			}
			if ev.Event.Operator != nil {
				act.OperatorOpenID = ev.Event.Operator.OpenID
			}
			if ev.Event.Context != nil {
				act.MessageID = ev.Event.Context.OpenMessageID
			}
			if ev.Event.Action != nil && ev.Event.Action.Value != nil {
				act.ActionValue = ev.Event.Action.Value
			}
			toastText, updatedCard := c.onCardAction(evCtx, act)
			resp := &callback.CardActionTriggerResponse{}
			if toastText != "" {
				resp.Toast = &callback.Toast{
					Type:    "info",
					Content: toastText,
				}
			}
			if updatedCard != nil {
				resp.Card = &callback.Card{
					Type: "raw",
					Data: stripInternalCardMeta(updatedCard),
				}
			}
			return resp, nil
		})
}

// StartWS starts the Feishu WebSocket long-connection receiver (messages + interactive card callbacks).
func (c *BotClient) StartWS(ctx context.Context) error {
	if c.AppID == "" || c.AppSecret == "" {
		return fmt.Errorf("feishu app_id/app_secret not configured for bot %s", c.BotID)
	}
	wsOpts := []larkws.ClientOption{
		larkws.WithEventHandler(c.eventDispatcher()),
		larkws.WithLogLevel(larkcore.LogLevelWarn),
		larkws.WithOnReady(func() {
			c.setConnState("connected", true, "")
		}),
		larkws.WithOnReconnected(func() {
			c.setConnState("connected", true, "")
		}),
		larkws.WithOnReconnecting(func() {
			c.setConnState("reconnecting", false, "")
		}),
		larkws.WithOnDisconnected(func() {
			c.setConnState("disconnected", false, "")
		}),
	}
	if strings.EqualFold(c.Brand, "lark") {
		wsOpts = append(wsOpts, larkws.WithDomain(lark.LarkBaseUrl))
	}
	c.ws = larkws.NewClient(c.AppID, c.AppSecret, wsOpts...)
	c.setConnState("connecting", false, "")
	err := c.ws.Start(ctx)
	if err != nil {
		c.setConnState("disconnected", false, err.Error())
	} else {
		c.setConnState("disconnected", false, "")
	}
	return err
}

func parseIncoming(botID string, ev *larkim.P2MessageReceiveV1Data) IncomingMessage {
	m := ev.Message
	out := IncomingMessage{
		BotID:        botID,
		MessageID:    strPtr(m.MessageId),
		RootID:       strPtr(m.RootId),
		ParentID:     strPtr(m.ParentId),
		ThreadID:     strPtr(m.ThreadId),
		ChatID:       strPtr(m.ChatId),
		ChatType:     strPtr(m.ChatType),
		MessageType:  strPtr(m.MessageType),
		ContentRaw:   strPtr(m.Content),
		CreateTimeMs: parseCreateTimeMs(strPtr(m.CreateTime)),
	}
	// CC threadRootID：主群普通引用也有 root_id，只有 thread_id 才确认话题。
	if out.ChatType == "group" {
		if out.ThreadID == "" {
			out.RootID = ""
		} else if out.RootID == "" && out.ParentID == "" {
			out.RootID = out.MessageID
		}
	}
	if ev.Sender != nil {
		out.SenderType = strPtr(ev.Sender.SenderType)
		if ev.Sender.SenderId != nil {
			out.SenderOpenID = strPtr(ev.Sender.SenderId.OpenId)
		}
	}
	for _, mt := range m.Mentions {
		if mt == nil {
			continue
		}
		openID := ""
		if mt.Id != nil {
			openID = strPtr(mt.Id.OpenId)
		}
		out.Mentions = append(out.Mentions, Mention{
			Key:    strPtr(mt.Key),
			OpenID: openID,
			Name:   strPtr(mt.Name),
		})
	}
	out.Text = extractMessageText(out.MessageType, out.ContentRaw, out.Mentions)
	return out
}

func strPtr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func parseCreateTimeMs(raw string) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// 富文本的 @ 是独立节点。按节点的占位符或账号匹配，保留它在原句中的位置。
func postMention(node map[string]any, mentions []Mention) string {
	id, _ := node["user_id"].(string)
	if id == "all" || id == "@_all" {
		return "@所有人"
	}
	for _, m := range mentions {
		if id != "" && (id == m.Key || id == m.OpenID) && m.Name != "" {
			return "@" + m.Name
		}
	}
	if name, _ := node["user_name"].(string); name != "" {
		return "@" + name
	}
	return "@群成员"
}

func extractMessageText(msgType, raw string, mentions []Mention) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return raw
	}
	text := ""
	switch msgType {
	case "audio", "voice":
		// 只使用平台返回的转写正文，不把文件标识作为指令。
		text, _ = obj["recognition"].(string)
		if text == "" {
			text, _ = obj["text"].(string)
		}
	case "text":
		text, _ = obj["text"].(string)
	case "post":
		// Support both unwrapped {"title","content"} and locale-wrapped {"zh_cn":{"title","content"}} payloads.
		postBody := obj
		if _, hasContent := obj["content"]; !hasContent {
			for _, loc := range []string{"zh_cn", "en_us", "ja_jp"} {
				if m, ok := obj[loc].(map[string]any); ok {
					postBody = m
					break
				}
			}
			if postBody == nil || (postBody["content"] == nil && postBody["title"] == nil) {
				for _, v := range obj {
					if m, ok := v.(map[string]any); ok {
						if _, ok2 := m["content"]; ok2 {
							postBody = m
							break
						}
					}
				}
			}
		}
		var parts []string
		if title, ok := postBody["title"].(string); ok && title != "" {
			parts = append(parts, title)
		}
		if content, ok := postBody["content"].([]any); ok {
			for _, row := range content {
				if arr, ok := row.([]any); ok {
					var line []string
					for _, elem := range arr {
						if em, ok := elem.(map[string]any); ok {
							if em["tag"] == "at" {
								line = append(line, postMention(em, mentions))
							} else if t, ok := em["text"].(string); ok {
								line = append(line, t)
							}
						}
					}
					if len(line) > 0 {
						parts = append(parts, strings.Join(line, ""))
					}
				}
			}
		}
		text = strings.Join(parts, "\n")
	case "interactive":
		text = extractInteractiveCardText(obj)
	case "image":
		text = "[图片]"
	case "file":
		if fn, ok := obj["file_name"].(string); ok && fn != "" {
			text = "[文件: " + fn + "]"
		} else {
			text = "[文件]"
		}
	default:
		if t, ok := obj["text"].(string); ok {
			text = t
		}
	}
	if len(mentions) > 0 {
		// Sort by descending key length so @_user_10 is replaced before @_user_1
		sorted := append([]Mention(nil), mentions...)
		sort.Slice(sorted, func(i, j int) bool {
			return len(sorted[i].Key) > len(sorted[j].Key)
		})
		for _, m := range sorted {
			if m.Key != "" && m.Name != "" {
				text = strings.ReplaceAll(text, m.Key, "@"+m.Name)
			}
		}
	}
	return strings.TrimSpace(text)
}

// extractInteractiveCardText 从飞书 Card 2.0 / 旧版交互卡片 JSON 中提取可读文本。
func extractInteractiveCardText(obj map[string]any) string {
	var parts []string
	appendNonEmpty := func(s string) {
		s = strings.TrimSpace(s)
		if s != "" {
			parts = append(parts, s)
		}
	}

	// 兼容顶层 title（某些精简卡片格式）
	if title, ok := obj["title"].(string); ok {
		appendNonEmpty(title)
	}
	// 卡片头部 header.title
	if header, ok := obj["header"].(map[string]any); ok {
		if titleObj, ok := header["title"].(map[string]any); ok {
			if c, ok := titleObj["content"].(string); ok {
				appendNonEmpty(c)
			}
		} else if titleStr, ok := header["title"].(string); ok {
			appendNonEmpty(titleStr)
		}
	}

	var walkElements func(elems []any)
	walkElements = func(elems []any) {
		for _, el := range elems {
			em, ok := el.(map[string]any)
			if !ok {
				continue
			}
			tag, _ := em["tag"].(string)
			switch tag {
			case "markdown", "lark_md", "plain_text":
				if c, ok := em["content"].(string); ok {
					appendNonEmpty(c)
				}
			case "div":
				if txt, ok := em["text"].(map[string]any); ok {
					if c, ok := txt["content"].(string); ok {
						appendNonEmpty(c)
					}
				}
				if fields, ok := em["fields"].([]any); ok {
					for _, f := range fields {
						if fm, ok := f.(map[string]any); ok {
							if txt, ok := fm["text"].(map[string]any); ok {
								if c, ok := txt["content"].(string); ok {
									appendNonEmpty(c)
								}
							}
						}
					}
				}
			case "column_set":
				if cols, ok := em["columns"].([]any); ok {
					for _, col := range cols {
						if cm, ok := col.(map[string]any); ok {
							if sub, ok := cm["elements"].([]any); ok {
								walkElements(sub)
							}
						}
					}
				}
			case "note":
				if sub, ok := em["elements"].([]any); ok {
					walkElements(sub)
				}
			case "table":
				var colKeys []string
				var colNames []string
				if cols, ok := em["columns"].([]any); ok {
					for _, col := range cols {
						if cm, ok := col.(map[string]any); ok {
							k, _ := cm["name"].(string)
							dn, _ := cm["display_name"].(string)
							if dn == "" {
								dn = k
							}
							if k != "" {
								colKeys = append(colKeys, k)
								colNames = append(colNames, dn)
							}
						}
					}
				}
				if len(colNames) > 0 {
					appendNonEmpty("| " + strings.Join(colNames, " | ") + " |")
				}
				if rows, ok := em["rows"].([]any); ok {
					for _, row := range rows {
						rm, ok := row.(map[string]any)
						if !ok {
							continue
						}
						var cells []string
						for _, k := range colKeys {
							cells = append(cells, fmt.Sprint(rm[k]))
						}
						if len(cells) > 0 {
							appendNonEmpty("| " + strings.Join(cells, " | ") + " |")
						}
					}
				}
			default:
				if c, ok := em["content"].(string); ok {
					appendNonEmpty(c)
				}
				if txt, ok := em["text"].(map[string]any); ok {
					if c, ok := txt["content"].(string); ok {
						appendNonEmpty(c)
					}
				} else if txtStr, ok := em["text"].(string); ok {
					appendNonEmpty(txtStr)
				}
				if sub, ok := em["elements"].([]any); ok {
					walkElements(sub)
				}
			}
		}
	}

	// Card 2.0: body.elements
	if body, ok := obj["body"].(map[string]any); ok {
		if elems, ok := body["elements"].([]any); ok {
			walkElements(elems)
		}
	}
	// Card 1.0: elements (1D object array OR 2D row array [[{tag:"text", text:"..."}]])
	if elems, ok := obj["elements"].([]any); ok {
		walkElements(elems)
		for _, row := range elems {
			if arr, ok := row.([]any); ok {
				var line []string
				for _, it := range arr {
					if imObj, ok := it.(map[string]any); ok {
						if t, ok := imObj["text"].(string); ok && strings.TrimSpace(t) != "" {
							line = append(line, t)
						}
					}
				}
				if len(line) > 0 {
					appendNonEmpty(strings.Join(line, ""))
				}
			}
		}
	}

	return strings.TrimSpace(strings.Join(parts, "\n"))
}

func (c *BotClient) sendCreateRaw(ctx context.Context, receiveIDType, receiveID, msgType, content string) (string, int, string, error) {
	req := larkim.NewCreateMessageReqBuilder().
		ReceiveIdType(receiveIDType).
		Body(larkim.NewCreateMessageReqBodyBuilder().
			ReceiveId(receiveID).
			MsgType(msgType).
			Content(content).
			Build()).
		Build()
	resp, err := c.api.Im.Message.Create(ctx, req)
	if err != nil {
		return "", 0, "", err
	}
	if !resp.Success() {
		return "", resp.Code, resp.Msg, nil
	}
	if resp.Data != nil {
		return strPtr(resp.Data.MessageId), 0, "", nil
	}
	return "", 0, "", nil
}

func (c *BotClient) sendReplyRaw(ctx context.Context, messageID, msgType, content string, replyInThread bool) (string, int, string, error) {
	body := larkim.NewReplyMessageReqBodyBuilder().
		MsgType(msgType).
		Content(content).
		ReplyInThread(replyInThread).
		Build()
	req := larkim.NewReplyMessageReqBuilder().
		MessageId(messageID).
		Body(body).
		Build()
	resp, err := c.api.Im.Message.Reply(ctx, req)
	if err != nil {
		return "", 0, "", err
	}
	if !resp.Success() {
		return "", resp.Code, resp.Msg, nil
	}
	if resp.Data != nil {
		return strPtr(resp.Data.MessageId), 0, "", nil
	}
	return "", 0, "", nil
}

func (c *BotClient) SendText(ctx context.Context, receiveIDType, receiveID, text string) (string, error) {
	if c.api == nil {
		return "", fmt.Errorf("feishu api client not initialized")
	}
	if receiveIDType == "chat_id" && receiveID != "" {
		text = c.ResolveGroupMentions(ctx, receiveID, text)
	}
	// 1. Bare Card 2.0 / VChart JSON passthrough (cc-connect style)
	if cardJSON, ok := NormalizeCardJSON(text); ok && len(cardJSON) <= maxFeishuRichBytes {
		if mid, code, msg, err := c.sendCreateRaw(ctx, receiveIDType, receiveID, larkim.MsgTypeInteractive, cardJSON); err == nil && code == 0 {
			return mid, nil
		} else {
			log.Printf("[feishu:%s] card 2.0 passthrough send failed (code=%d msg=%s err=%v), falling back", c.BotID, code, msg, err)
		}
	}
	// 2. Markdown replies -> Feishu Card JSON 2.0 with native table & markdown elements (cc-connect style)
	if ShouldRenderMarkdown(text) {
		if cb, err := json.Marshal(BuildRichMarkdownCard(text)); err == nil && len(cb) <= maxFeishuRichBytes {
			if mid, code, msg, err := c.sendCreateRaw(ctx, receiveIDType, receiveID, larkim.MsgTypeInteractive, string(cb)); err == nil && code == 0 {
				return mid, nil
			} else {
				log.Printf("[feishu:%s] card 2.0 send failed (code=%d msg=%s err=%v), falling back to text", c.BotID, code, msg, err)
			}
		}
	}
	// 3. Plain text (casual messages, <at> mentions, or final fallback)
	contentBytes, _ := json.Marshal(map[string]string{"text": text})
	mid, code, msg, err := c.sendCreateRaw(ctx, receiveIDType, receiveID, larkim.MsgTypeText, string(contentBytes))
	if err != nil {
		return "", err
	}
	if code != 0 {
		return "", fmt.Errorf("feishu send text failed (%d): %s", code, msg)
	}
	return mid, nil
}

func (c *BotClient) ReplyText(ctx context.Context, messageID, text string, replyInThread bool) (string, error) {
	if c.api == nil {
		return "", fmt.Errorf("feishu api client not initialized")
	}
	if cidRaw, ok := c.msgChatCache.Load(messageID); ok {
		if cid, _ := cidRaw.(string); cid != "" {
			text = c.ResolveGroupMentions(ctx, cid, text)
		}
	}
	// 1. Bare Card 2.0 / VChart JSON passthrough (cc-connect style)
	if cardJSON, ok := NormalizeCardJSON(text); ok && len(cardJSON) <= maxFeishuRichBytes {
		if mid, code, msg, err := c.sendReplyRaw(ctx, messageID, larkim.MsgTypeInteractive, cardJSON, replyInThread); err != nil {
			return "", err
		} else if code == 0 {
			return mid, nil
		} else {
			log.Printf("[feishu:%s] card 2.0 passthrough reply failed (code=%d msg=%s err=%v), falling back", c.BotID, code, msg, err)
		}
	}
	// 2. Markdown replies -> Feishu Card JSON 2.0 with native table & markdown elements (cc-connect style)
	if ShouldRenderMarkdown(text) {
		if cb, err := json.Marshal(BuildRichMarkdownCard(text)); err == nil && len(cb) <= maxFeishuRichBytes {
			if mid, code, msg, err := c.sendReplyRaw(ctx, messageID, larkim.MsgTypeInteractive, string(cb), replyInThread); err != nil {
				return "", err
			} else if code == 0 {
				return mid, nil
			} else {
				log.Printf("[feishu:%s] card 2.0 reply failed (code=%d msg=%s err=%v), falling back to text", c.BotID, code, msg, err)
			}
		}
	}
	// 3. Plain text (casual messages, <at> mentions, or final fallback)
	contentBytes, _ := json.Marshal(map[string]string{"text": text})
	mid, code, msg, err := c.sendReplyRaw(ctx, messageID, larkim.MsgTypeText, string(contentBytes), replyInThread)
	if err != nil {
		return "", err
	}
	if code != 0 {
		return "", fmt.Errorf("feishu reply text failed (%d): %s", code, msg)
	}
	return mid, nil
}

func (c *BotClient) SendPlainText(ctx context.Context, receiveIDType, receiveID, text string) (string, error) {
	if c.api == nil {
		return "", fmt.Errorf("feishu api client not initialized")
	}
	contentBytes, _ := json.Marshal(map[string]string{"text": text})
	mid, code, msg, err := c.sendCreateRaw(ctx, receiveIDType, receiveID, larkim.MsgTypeText, string(contentBytes))
	if err != nil {
		return "", err
	}
	if code != 0 {
		return "", fmt.Errorf("feishu send plain text failed (%d): %s", code, msg)
	}
	return mid, nil
}

func (c *BotClient) ReplyPlainText(ctx context.Context, messageID, text string, replyInThread bool) (string, error) {
	if c.api == nil {
		return "", fmt.Errorf("feishu api client not initialized")
	}
	contentBytes, _ := json.Marshal(map[string]string{"text": text})
	mid, code, msg, err := c.sendReplyRaw(ctx, messageID, larkim.MsgTypeText, string(contentBytes), replyInThread)
	if err != nil {
		return "", err
	}
	if code != 0 {
		return "", fmt.Errorf("feishu reply plain text failed (%d): %s", code, msg)
	}
	return mid, nil
}

func stripInternalCardMeta(card map[string]any) map[string]any {
	if _, has := card["_meta"]; !has {
		return card
	}
	clean := make(map[string]any, len(card))
	for k, v := range card {
		if k == "_meta" {
			continue
		}
		clean[k] = v
	}
	return clean
}

func (c *BotClient) SendCard(ctx context.Context, receiveIDType, receiveID string, card map[string]any) (string, error) {
	if c.api == nil {
		return "", fmt.Errorf("feishu api client not initialized")
	}
	cb, _ := json.Marshal(stripInternalCardMeta(card))
	req := larkim.NewCreateMessageReqBuilder().
		ReceiveIdType(receiveIDType).
		Body(larkim.NewCreateMessageReqBodyBuilder().
			ReceiveId(receiveID).
			MsgType(larkim.MsgTypeInteractive).
			Content(string(cb)).
			Build()).
		Build()
	resp, err := c.api.Im.Message.Create(ctx, req)
	if err != nil {
		return "", err
	}
	if !resp.Success() {
		return "", fmt.Errorf("feishu send card failed (%d): %s", resp.Code, resp.Msg)
	}
	if resp.Data != nil {
		return strPtr(resp.Data.MessageId), nil
	}
	return "", nil
}

func (c *BotClient) UpdateCard(ctx context.Context, messageID string, card map[string]any) error {
	if c.api == nil || messageID == "" {
		return nil
	}
	cb, _ := json.Marshal(stripInternalCardMeta(card))
	req := larkim.NewPatchMessageReqBuilder().
		MessageId(messageID).
		Body(larkim.NewPatchMessageReqBodyBuilder().
			Content(string(cb)).
			Build()).
		Build()
	resp, err := c.api.Im.Message.Patch(ctx, req)
	if err != nil {
		return err
	}
	if !resp.Success() {
		return fmt.Errorf("feishu patch card failed (%d): %s", resp.Code, resp.Msg)
	}
	return nil
}

func (c *BotClient) AddReaction(ctx context.Context, messageID, emojiType string) (string, error) {
	if c.api == nil || messageID == "" {
		return "", nil
	}
	if emojiType == "" {
		emojiType = "Typing"
	}
	req := larkim.NewCreateMessageReactionReqBuilder().
		MessageId(messageID).
		Body(larkim.NewCreateMessageReactionReqBodyBuilder().
			ReactionType(larkim.NewEmojiBuilder().EmojiType(emojiType).Build()).
			Build()).
		Build()
	resp, err := c.api.Im.MessageReaction.Create(ctx, req)
	if err != nil {
		return "", err
	}
	if !resp.Success() {
		return "", fmt.Errorf("feishu add reaction failed (%d): %s", resp.Code, resp.Msg)
	}
	if resp.Data != nil {
		return strPtr(resp.Data.ReactionId), nil
	}
	return "", nil
}

func (c *BotClient) DeleteReaction(ctx context.Context, messageID, reactionID string) error {
	if c.api == nil || messageID == "" || reactionID == "" {
		return nil
	}
	req := larkim.NewDeleteMessageReactionReqBuilder().
		MessageId(messageID).
		ReactionId(reactionID).
		Build()
	resp, err := c.api.Im.MessageReaction.Delete(ctx, req)
	if err != nil {
		return err
	}
	if !resp.Success() {
		return fmt.Errorf("feishu delete reaction failed (%d): %s", resp.Code, resp.Msg)
	}
	return nil
}

// FetchBotOpenID calls Feishu /open-apis/bot/v3/info using this bot's own AppID/AppSecret
// to resolve its real bot open_id and prevent cross-bot identity collisions.
func (c *BotClient) FetchBotOpenID(ctx context.Context) (string, string, error) {
	if c.AppID == "" || c.AppSecret == "" {
		return "", "", fmt.Errorf("missing app credentials")
	}
	_, openBase := oauthDomains(c.Brand)
	hc := &http.Client{Timeout: 10 * time.Second}

	tokBody, _ := json.Marshal(map[string]string{
		"app_id":     c.AppID,
		"app_secret": c.AppSecret,
	})
	tokReq, err := http.NewRequestWithContext(ctx, http.MethodPost, openBase+"/open-apis/auth/v3/tenant_access_token/internal", strings.NewReader(string(tokBody)))
	if err != nil {
		return "", "", err
	}
	tokReq.Header.Set("Content-Type", "application/json; charset=utf-8")
	tokResp, err := hc.Do(tokReq)
	if err != nil {
		return "", "", err
	}
	defer tokResp.Body.Close()
	var tokOut struct {
		Code              int    `json:"code"`
		Msg               string `json:"msg"`
		TenantAccessToken string `json:"tenant_access_token"`
	}
	if err := json.NewDecoder(tokResp.Body).Decode(&tokOut); err != nil {
		return "", "", err
	}
	if tokOut.Code != 0 || tokOut.TenantAccessToken == "" {
		return "", "", fmt.Errorf("tenant token error (%d): %s", tokOut.Code, tokOut.Msg)
	}

	infoReq, err := http.NewRequestWithContext(ctx, http.MethodGet, openBase+"/open-apis/bot/v3/info", nil)
	if err != nil {
		return "", "", err
	}
	infoReq.Header.Set("Authorization", "Bearer "+tokOut.TenantAccessToken)
	infoResp, err := hc.Do(infoReq)
	if err != nil {
		return "", "", err
	}
	defer infoResp.Body.Close()
	var infoOut struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
		Bot  struct {
			OpenID  string `json:"open_id"`
			AppName string `json:"app_name"`
		} `json:"bot"`
	}
	if err := json.NewDecoder(infoResp.Body).Decode(&infoOut); err != nil {
		return "", "", err
	}
	if infoOut.Code != 0 {
		return "", "", fmt.Errorf("bot info error (%d): %s", infoOut.Code, infoOut.Msg)
	}
	return strings.TrimSpace(infoOut.Bot.OpenID), strings.TrimSpace(infoOut.Bot.AppName), nil
}

func (c *BotClient) ListChats(ctx context.Context) ([]ChatSummary, error) {
	if c.api == nil {
		return nil, fmt.Errorf("feishu api client not initialized")
	}
	var out []ChatSummary
	pageToken := ""
	for i := 0; i < 10; i++ {
		b := larkim.NewListChatReqBuilder().PageSize(100)
		if pageToken != "" {
			b.PageToken(pageToken)
		}
		resp, err := c.api.Im.Chat.List(ctx, b.Build())
		if err != nil {
			return out, err
		}
		if !resp.Success() {
			return out, fmt.Errorf("list chats failed (%d): %s", resp.Code, resp.Msg)
		}
		if resp.Data != nil {
			for _, it := range resp.Data.Items {
				if it == nil {
					continue
				}
				cs := ChatSummary{
					ChatID:      strPtr(it.ChatId),
					Name:        strPtr(it.Name),
					Description: strPtr(it.Description),
				}
				if cs.ChatID != "" && cs.Name != "" {
					c.chatCache.Store(cs.ChatID, cs.Name)
				}
				out = append(out, cs)
			}
			if resp.Data.HasMore == nil || !*resp.Data.HasMore || strPtr(resp.Data.PageToken) == "" {
				break
			}
			pageToken = strPtr(resp.Data.PageToken)
		} else {
			break
		}
	}
	return out, nil
}

func (c *BotClient) ResolveChatName(ctx context.Context, chatID string) string {
	if chatID == "" {
		return ""
	}
	if v, ok := c.chatCache.Load(chatID); ok {
		return v.(string)
	}
	if c.api == nil {
		return chatID
	}
	req := larkim.NewGetChatReqBuilder().ChatId(chatID).Build()
	if resp, err := c.api.Im.Chat.Get(ctx, req); err == nil && resp.Success() && resp.Data != nil {
		if name := strPtr(resp.Data.Name); name != "" {
			c.chatCache.Store(chatID, name)
			return name
		}
	}
	return chatID
}

func (c *BotClient) ResolveUserName(ctx context.Context, openID string) string {
	if openID == "" {
		return ""
	}
	if v, ok := c.nameCache.Load(openID); ok {
		if s, ok := v.(string); ok && s != "" && !strings.HasPrefix(s, "ou_") && !strings.HasPrefix(s, "cli_") {
			return s
		}
	}
	if c.api == nil || strings.HasPrefix(openID, "cli_") {
		return openID
	}
	req := larkcontact.NewGetUserReqBuilder().UserId(openID).UserIdType("open_id").Build()
	if resp, err := c.api.Contact.User.Get(ctx, req); err == nil && resp.Success() && resp.Data != nil && resp.Data.User != nil {
		if name := strings.TrimSpace(strPtr(resp.Data.User.Name)); name != "" {
			c.nameCache.Store(openID, name)
			return name
		}
	}
	return openID
}

func (c *BotClient) getTenantAccessToken(ctx context.Context) (string, error) {
	if c.AppID == "" || c.AppSecret == "" {
		return "", fmt.Errorf("missing app credentials")
	}
	c.tatMu.Lock()
	if c.tatToken != "" && time.Now().Before(c.tatExp.Add(-90*time.Second)) {
		tok := c.tatToken
		c.tatMu.Unlock()
		return tok, nil
	}
	c.tatMu.Unlock()

	_, openBase := oauthDomains(c.Brand)
	hc := &http.Client{Timeout: 10 * time.Second}
	tokBody, _ := json.Marshal(map[string]string{
		"app_id":     c.AppID,
		"app_secret": c.AppSecret,
	})
	tokReq, err := http.NewRequestWithContext(ctx, http.MethodPost, openBase+"/open-apis/auth/v3/tenant_access_token/internal", strings.NewReader(string(tokBody)))
	if err != nil {
		return "", err
	}
	tokReq.Header.Set("Content-Type", "application/json; charset=utf-8")
	tokResp, err := hc.Do(tokReq)
	if err != nil {
		return "", err
	}
	defer tokResp.Body.Close()
	var tokOut struct {
		Code              int    `json:"code"`
		Msg               string `json:"msg"`
		TenantAccessToken string `json:"tenant_access_token"`
		Expire            int    `json:"expire"`
	}
	if err := json.NewDecoder(tokResp.Body).Decode(&tokOut); err != nil {
		return "", err
	}
	if tokOut.Code != 0 || tokOut.TenantAccessToken == "" {
		return "", fmt.Errorf("tenant token error (%d): %s", tokOut.Code, tokOut.Msg)
	}
	expSec := tokOut.Expire
	if expSec <= 0 {
		expSec = 7200
	}
	c.tatMu.Lock()
	c.tatToken = tokOut.TenantAccessToken
	c.tatExp = time.Now().Add(time.Duration(expSec) * time.Second)
	c.tatMu.Unlock()
	return tokOut.TenantAccessToken, nil
}

func (c *BotClient) recordChatMember(chatID, name, openID string) {
	chatID = strings.TrimSpace(chatID)
	name = strings.TrimSpace(name)
	openID = strings.TrimSpace(openID)
	if chatID == "" || name == "" || openID == "" || strings.HasPrefix(name, "ou_") {
		return
	}
	c.rosterMu.Lock()
	defer c.rosterMu.Unlock()
	if c.selfOpenID != "" && openID == c.selfOpenID {
		return
	}
	if c.chatRoster == nil {
		c.chatRoster = make(map[string]map[string]string)
	}
	if c.chatRoster[chatID] == nil {
		c.chatRoster[chatID] = make(map[string]string)
	}
	c.chatRoster[chatID][openID] = name
}

func (c *BotClient) snapshotChatRoster(chatID string) map[string]string {
	c.rosterMu.RLock()
	defer c.rosterMu.RUnlock()
	return im.UniqueMentionTargets(c.chatRoster[chatID], c.selfOpenID)
}

// ResolveGroupMentions converts plain-text @Name mentions in a group reply into real Feishu
// <at user_id="ou_...">Name</at> tags for both human members and peer bots in the group.
func (c *BotClient) ResolveGroupMentions(ctx context.Context, chatID, text string) string {
	chatID = strings.TrimSpace(chatID)
	if chatID == "" || !strings.Contains(text, "@") {
		return text
	}
	if _, synced := c.chatMembersAt.Load(chatID); !synced {
		c.WarmChatMembers(ctx, chatID)
	}
	roster := c.snapshotChatRoster(chatID)
	if len(roster) == 0 {
		return text
	}
	rewritten, _ := im.RewriteMentions(text, roster, func(name, id string) string {
		return fmt.Sprintf(`<at user_id="%s">%s</at>`, id, name)
	})
	return rewritten
}

// warmChatMembersList calls Feishu GET /open-apis/im/v1/chats/:chat_id/members/list which returns
// both users[] and bots[] (including cross-tenant peer bots with their open_id and app_id).
func (c *BotClient) warmChatMembersList(ctx context.Context, chatID string) bool {
	tok, err := c.getTenantAccessToken(ctx)
	if err != nil || tok == "" {
		return false
	}
	_, openBase := oauthDomains(c.Brand)
	hc := &http.Client{Timeout: 10 * time.Second}
	pageToken := ""
	gotAny := false
	var bots []im.GroupBot
	all := map[string]string{}
	for page := 0; page < 5; page++ {
		u := fmt.Sprintf("%s/open-apis/im/v1/chats/%s/members/list?member_id_type=open_id&page_size=100", openBase, url.PathEscape(chatID))
		if pageToken != "" {
			u += "&page_token=" + url.QueryEscape(pageToken)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			break
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := hc.Do(req)
		if err != nil {
			break
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		resp.Body.Close()
		var out struct {
			Code int `json:"code"`
			Data struct {
				HasMore   bool   `json:"has_more"`
				PageToken string `json:"page_token"`
				Users     []struct {
					MemberID string `json:"member_id"`
					Name     string `json:"name"`
				} `json:"users"`
				Bots []struct {
					MemberID string `json:"member_id"`
					AppID    string `json:"app_id"`
					Name     string `json:"name"`
				} `json:"bots"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &out); err != nil || out.Code != 0 {
			break
		}
		gotAny = true
		for _, u := range out.Data.Users {
			id, name := strings.TrimSpace(u.MemberID), strings.TrimSpace(u.Name)
			if id != "" && name != "" {
				all[id] = name
				c.nameCache.Store(id, name)
			}
		}
		for _, b := range out.Data.Bots {
			id, name, app := strings.TrimSpace(b.MemberID), strings.TrimSpace(b.Name), strings.TrimSpace(b.AppID)
			if id == "" || name == "" {
				continue
			}
			if app == c.AppID {
				c.rosterMu.Lock()
				c.selfOpenID = id
				c.rosterMu.Unlock()
				continue
			}
			all[id] = name
			c.nameCache.Store(id, name)
			if app != "" {
				c.nameCache.Store(app, name)
			}
			bots = append(bots, im.GroupBot{Name: name, OpenID: id, AppID: app})
		}
		if !out.Data.HasMore {
			c.rosterMu.Lock()
			if c.chatRoster == nil {
				c.chatRoster = make(map[string]map[string]string)
			}
			if c.groupBots == nil {
				c.groupBots = make(map[string][]im.GroupBot)
			}
			c.chatRoster[chatID], c.groupBots[chatID] = all, bots
			c.rosterMu.Unlock()
			return true
		}
		if strings.TrimSpace(out.Data.PageToken) == "" {
			break
		}
		pageToken = strings.TrimSpace(out.Data.PageToken)
	}
	// 不完整的名单不会作为点名依据。下次请求可重新加载。
	c.chatMembersAt.Delete(chatID)
	return gotAny
}

// GroupBots 只返回当前群中可唯一定位的机器人。真人、同名成员和自己不进入候选。
func (c *BotClient) GroupBots(ctx context.Context, chatID string) []im.GroupBot {
	c.WarmChatMembers(ctx, chatID)
	c.rosterMu.RLock()
	defer c.rosterMu.RUnlock()
	unique := im.UniqueMentionTargets(c.chatRoster[chatID], c.selfOpenID)
	var bots []im.GroupBot
	for _, p := range c.groupBots[chatID] {
		if p.OpenID != "" && unique[p.Name] == p.OpenID && p.AppID != c.AppID && p.OpenID != c.selfOpenID {
			bots = append(bots, p)
		}
	}
	return bots
}

// WarmChatMembers pulls member display names (both users and bots) for a group chat.
// Prefers im/v1/chats/:chat_id/members/list (returns users + bots), falling back to /members.
func (c *BotClient) WarmChatMembers(ctx context.Context, chatID string) {
	chatID = strings.TrimSpace(chatID)
	if chatID == "" || c.api == nil {
		return
	}
	if last, ok := c.chatMembersAt.Load(chatID); ok {
		if t, ok := last.(time.Time); ok && time.Since(t) < 30*time.Minute {
			return
		}
	}
	c.chatMembersAt.Store(chatID, time.Now())
	// 刷新失败时不向上次名单里的协作者发出新请求。
	c.rosterMu.Lock()
	delete(c.groupBots, chatID)
	c.rosterMu.Unlock()
	if c.warmChatMembersList(ctx, chatID) {
		return
	}
	pageToken := ""
	for page := 0; page < 5; page++ {
		b := larkim.NewGetChatMembersReqBuilder().
			ChatId(chatID).
			MemberIdType("open_id").
			PageSize(100)
		if pageToken != "" {
			b.PageToken(pageToken)
		}
		resp, err := c.api.Im.ChatMembers.Get(ctx, b.Build())
		if err != nil || !resp.Success() || resp.Data == nil {
			break
		}
		for _, it := range resp.Data.Items {
			if it == nil {
				continue
			}
			mid := strings.TrimSpace(strPtr(it.MemberId))
			name := strings.TrimSpace(strPtr(it.Name))
			if mid != "" && name != "" && !strings.HasPrefix(name, "ou_") {
				c.nameCache.Store(mid, name)
				c.recordChatMember(chatID, name, mid)
			}
		}
		if resp.Data.HasMore == nil || !*resp.Data.HasMore || strPtr(resp.Data.PageToken) == "" {
			break
		}
		pageToken = strPtr(resp.Data.PageToken)
	}
}

func (c *BotClient) ResolveUserNameInChat(ctx context.Context, chatID, openID string) string {
	if openID == "" {
		return ""
	}
	if v, ok := c.nameCache.Load(openID); ok {
		if s, ok := v.(string); ok && s != "" && !strings.HasPrefix(s, "ou_") && !strings.HasPrefix(s, "cli_") {
			return s
		}
	}
	if chatID != "" {
		c.WarmChatMembers(ctx, chatID)
		if v, ok := c.nameCache.Load(openID); ok {
			if s, ok := v.(string); ok && s != "" && !strings.HasPrefix(s, "ou_") && !strings.HasPrefix(s, "cli_") {
				return s
			}
		}
	}
	return c.ResolveUserName(ctx, openID)
}
