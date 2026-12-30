package dingtalk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/gorilla/websocket"
)

const (
	apiBaseURL      = "https://api.dingtalk.com"
	oapiBaseURL     = "https://oapi.dingtalk.com"
	topicBotMessage = "/v1.0/im/bot/messages/get"
	topicCardAction = "/v1.0/card/instances/callback"
	maxAttachBytes  = im.MaxAttachmentBytes
	thinkingEmotion = "🤔 思考中"
	thinkingEmoID   = "2659900"
)

var (
	_        im.Client = (*BotClient)(nil)
	mdHintRe           = regexp.MustCompile(`(?m)(^[*#>-]\s|` + "`" + `|\*\*|\[.+\]\(.+\))`)
)

type cachedWebhook struct {
	StaffID   string
	Threaded  bool // 话题回信不能降级为普通群发。
	URL       string
	ChatID    string
	ChatType  string
	SenderID  string
	ExpiresAt time.Time
}

type BotClient struct {
	BotID          string
	ClientID       string
	ClientSecret   string
	RobotCode      string
	CardTemplateID string

	httpClient *http.Client

	tokenMu     sync.Mutex
	apiToken    string
	apiTokenExp time.Time
	oapiToken   string
	oapiTokExp  time.Time

	connected atomic.Bool
	connMu    sync.RWMutex
	connState string
	connSince int64
	connErr   string

	// 回复目标和表情撤回缓存。
	msgHooks  sync.Map // msgID -> cachedWebhook
	chatHooks sync.Map // chatID -> cachedWebhook
	chatNames sync.Map // chatID -> title
	userNames sync.Map // staffID -> nick
	cardOwner sync.Map // outTrackId -> ownerUserID

	rosterMu   sync.RWMutex
	chatRoster map[string]map[string]string // 群 ID → 成员 ID → 群内昵称

	onMessage    func(context.Context, im.IncomingMessage)
	onCardAction func(context.Context, im.CardAction) (string, map[string]any)
}

func NewBotClient(botID, clientID, clientSecret, robotCode, cardTemplateID string) *BotClient {
	rc := strings.TrimSpace(robotCode)
	if rc == "" {
		rc = strings.TrimSpace(clientID)
	}
	return &BotClient{
		BotID:          botID,
		ClientID:       strings.TrimSpace(clientID),
		ClientSecret:   strings.TrimSpace(clientSecret),
		RobotCode:      rc,
		CardTemplateID: strings.TrimSpace(cardTemplateID),
		httpClient:     &http.Client{Timeout: 25 * time.Second},
		chatRoster:     make(map[string]map[string]string),
	}
}

func (c *BotClient) Platform() string {
	return im.PlatformDingTalk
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
		if c.connSince == 0 {
			c.connSince = time.Now().Unix()
		}
		c.connErr = ""
	} else {
		c.connSince = 0
		if errMsg != "" {
			c.connErr = errMsg
		}
	}
	c.connMu.Unlock()
}

func (c *BotClient) SetHandlers(
	onMessage func(context.Context, im.IncomingMessage),
	onCardAction func(context.Context, im.CardAction) (string, map[string]any),
) {
	c.onMessage = onMessage
	c.onCardAction = onCardAction
}

func (c *BotClient) getAccessToken(ctx context.Context) (string, error) {
	c.tokenMu.Lock()
	if c.apiToken != "" && time.Now().Before(c.apiTokenExp.Add(-90*time.Second)) {
		tok := c.apiToken
		c.tokenMu.Unlock()
		return tok, nil
	}
	c.tokenMu.Unlock()

	body, _ := json.Marshal(map[string]any{
		"appKey":    c.ClientID,
		"appSecret": c.ClientSecret,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBaseURL+"/v1.0/oauth2/accessToken", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	var out struct {
		AccessToken string `json:"accessToken"`
		ExpireIn    int    `json:"expireIn"`
		Message     string `json:"message"`
		Code        string `json:"code"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || out.AccessToken == "" {
		return "", fmt.Errorf("dingtalk accessToken failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	expSec := out.ExpireIn
	if expSec <= 0 {
		expSec = 7200
	}
	c.tokenMu.Lock()
	c.apiToken = out.AccessToken
	c.apiTokenExp = time.Now().Add(time.Duration(expSec) * time.Second)
	c.tokenMu.Unlock()
	return out.AccessToken, nil
}

func (c *BotClient) getOapiAccessToken(ctx context.Context) (string, error) {
	c.tokenMu.Lock()
	if c.oapiToken != "" && time.Now().Before(c.oapiTokExp.Add(-90*time.Second)) {
		tok := c.oapiToken
		c.tokenMu.Unlock()
		return tok, nil
	}
	c.tokenMu.Unlock()

	u := fmt.Sprintf("%s/gettoken?appkey=%s&appsecret=%s", oapiBaseURL, url.QueryEscape(c.ClientID), url.QueryEscape(c.ClientSecret))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	var out struct {
		ErrCode     int    `json:"errcode"`
		ErrMsg      string `json:"errmsg"`
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || out.ErrCode != 0 || out.AccessToken == "" {
		return "", fmt.Errorf("dingtalk oapi gettoken failed: %s", strings.TrimSpace(string(raw)))
	}
	expSec := out.ExpiresIn
	if expSec <= 0 {
		expSec = 7200
	}
	c.tokenMu.Lock()
	c.oapiToken = out.AccessToken
	c.oapiTokExp = time.Now().Add(time.Duration(expSec) * time.Second)
	c.tokenMu.Unlock()
	return out.AccessToken, nil
}

// StartWS establishes and maintains a DingTalk Stream WebSocket connection with automatic reconnect.
func (c *BotClient) StartWS(ctx context.Context) error {
	if c.ClientID == "" || c.ClientSecret == "" {
		c.setConnState("disconnected", false, "missing client_id or client_secret")
		return fmt.Errorf("dingtalk client_id and client_secret required")
	}

	backoff := time.Second
	for {
		if ctx.Err() != nil {
			c.setConnState("disconnected", false, "")
			return ctx.Err()
		}
		if backoff == time.Second {
			c.setConnState("connecting", false, "")
		} else {
			c.setConnState("reconnecting", false, c.connErr)
		}

		err := c.runStreamSession(ctx)
		if ctx.Err() != nil {
			c.setConnState("disconnected", false, "")
			return ctx.Err()
		}
		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}
		c.setConnState("reconnecting", false, errMsg)
		select {
		case <-ctx.Done():
			c.setConnState("disconnected", false, "")
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > 30*time.Second {
			backoff = 30 * time.Second
		}
	}
}

type streamOpenResp struct {
	Endpoint string `json:"endpoint"`
	Ticket   string `json:"ticket"`
	Message  string `json:"message"`
}

type streamFrame struct {
	SpecVersion string            `json:"specVersion"`
	Type        string            `json:"type"` // "SYSTEM" | "CALLBACK" | "EVENT"
	Headers     map[string]string `json:"headers"`
	Data        string            `json:"data"`
}

func (c *BotClient) openStreamTicket(ctx context.Context) (*streamOpenResp, error) {
	payload := map[string]any{
		"clientId":     c.ClientID,
		"clientSecret": c.ClientSecret,
		"subscriptions": []map[string]string{
			{"type": "CALLBACK", "topic": topicBotMessage},
			{"type": "CALLBACK", "topic": topicCardAction},
		},
		"ua":      "bot-hub-go/1.0",
		"localIp": "127.0.0.1",
	}
	b, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBaseURL+"/v1.0/gateway/connections/open", bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	var out streamOpenResp
	if err := json.Unmarshal(raw, &out); err != nil || out.Endpoint == "" || out.Ticket == "" {
		return nil, fmt.Errorf("dingtalk stream open failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return &out, nil
}

func (c *BotClient) runStreamSession(ctx context.Context) error {
	ticketResp, err := c.openStreamTicket(ctx)
	if err != nil {
		return err
	}
	wsURL := ticketResp.Endpoint
	sep := "?"
	if strings.Contains(wsURL, "?") {
		sep = "&"
	}
	wsURL = wsURL + sep + "ticket=" + url.QueryEscape(ticketResp.Ticket)

	dialer := websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
		Proxy:            http.ProxyFromEnvironment,
	}
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return fmt.Errorf("dingtalk ws dial failed: %w", err)
	}
	defer conn.Close()

	c.setConnState("connected", true, "")

	var writeMu sync.Mutex
	sendJSON := func(v any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return conn.WriteJSON(v)
	}

	// Ensure context cancellation unblocks ReadMessage promptly.
	doneCh := make(chan struct{})
	defer close(doneCh)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-doneCh:
		}
	}()

	// Periodic WebSocket Ping keepalive to keep NAT/proxies alive.
	go func() {
		tk := time.NewTicker(25 * time.Second)
		defer tk.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-doneCh:
				return
			case <-tk.C:
				writeMu.Lock()
				_ = conn.SetWriteDeadline(time.Now().Add(8 * time.Second))
				err := conn.WriteMessage(websocket.PingMessage, []byte("ping"))
				writeMu.Unlock()
				if err != nil {
					_ = conn.Close()
					return
				}
			}
		}
	}()

	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(120 * time.Second))
		return nil
	})

	for {
		_ = conn.SetReadDeadline(time.Now().Add(120 * time.Second))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var frame streamFrame
		if err := json.Unmarshal(raw, &frame); err != nil {
			continue
		}
		msgID := frame.Headers["messageId"]
		topic := frame.Headers["topic"]

		switch frame.Type {
		case "SYSTEM":
			switch topic {
			case "ping":
				ack := map[string]any{
					"code": 200,
					"headers": map[string]string{
						"contentType": "application/json",
						"messageId":   msgID,
					},
					"message": "OK",
					"data":    frame.Data,
				}
				_ = sendJSON(ack)
			case "disconnect":
				return fmt.Errorf("dingtalk gateway requested reconnect")
			}

		case "CALLBACK":
			if topic == topicBotMessage {
				// Acknowledge immediately so DingTalk does not retry the delivery.
				_ = sendJSON(map[string]any{
					"code": 200,
					"headers": map[string]string{
						"contentType": "application/json",
						"messageId":   msgID,
					},
					"message": "OK",
					"data":    "{}",
				})
				c.handleIncomingBotFrame(ctx, frame.Data)
			} else if topic == topicCardAction {
				respData := c.handleIncomingCardFrame(ctx, frame.Data)
				_ = sendJSON(map[string]any{
					"code": 200,
					"headers": map[string]string{
						"contentType": "application/json",
						"messageId":   msgID,
					},
					"message": "OK",
					"data":    respData,
				})
			} else {
				_ = sendJSON(map[string]any{
					"code": 200,
					"headers": map[string]string{
						"contentType": "application/json",
						"messageId":   msgID,
					},
					"message": "OK",
					"data":    "{}",
				})
			}

		default:
			if msgID != "" {
				_ = sendJSON(map[string]any{
					"code": 200,
					"headers": map[string]string{
						"contentType": "application/json",
						"messageId":   msgID,
					},
					"message": "OK",
					"data":    `{"status":"SUCCESS"}`,
				})
			}
		}
	}
}

type dingBotPayload struct {
	IsInAtList                *bool  `json:"isInAtList"`
	ThreadID                  string `json:"openConvThreadId"`
	ConversationID            string `json:"conversationId"`
	ConversationType          string `json:"conversationType"` // "1" = p2p, "2" = group
	ConversationTitle         string `json:"conversationTitle"`
	ChatbotUserID             string `json:"chatbotUserId"`
	ChatbotCorpID             string `json:"chatbotCorpId"`
	MsgID                     string `json:"msgId"`
	MsgType                   string `json:"msgtype"`
	SenderType                any    `json:"senderType"`
	SenderID                  string `json:"senderId"`
	SenderStaffID             string `json:"senderStaffId"`
	SenderNick                string `json:"senderNick"`
	SessionWebhook            string `json:"sessionWebhook"`
	SessionWebhookExpiredTime int64  `json:"sessionWebhookExpiredTime"`
	CreateAt                  int64  `json:"createAt"`
	RobotCode                 string `json:"robotCode"`
	AtUsers                   []struct {
		DingtalkID string `json:"dingtalkId"`
		StaffID    string `json:"staffId"`
	} `json:"atUsers"`
	Text struct {
		Content    string `json:"content"`
		IsReplyMsg bool   `json:"isReplyMsg"`
		RepliedMsg *struct {
			MsgID      string         `json:"msgId"`
			MsgType    string         `json:"msgType"`
			SenderNick string         `json:"senderNick"`
			Content    map[string]any `json:"content"`
		} `json:"repliedMsg"`
	} `json:"text"`
	Content map[string]any `json:"content"`
}

func (c *BotClient) handleIncomingBotFrame(ctx context.Context, rawData string) {
	var p dingBotPayload
	if err := json.Unmarshal([]byte(rawData), &p); err != nil {
		return
	}
	if p.MsgID == "" {
		return
	}
	if p.RobotCode != "" && c.RobotCode == "" {
		c.RobotCode = p.RobotCode
	}

	chatType := "group"
	if p.ConversationType == "1" {
		chatType = "p2p"
	}
	senderID := strings.TrimSpace(p.SenderStaffID)
	if senderID == "" {
		senderID = strings.TrimSpace(p.SenderID)
	}
	if p.ConversationID != "" && p.ConversationTitle != "" {
		c.chatNames.Store(p.ConversationID, p.ConversationTitle)
	}
	if senderID != "" && p.SenderNick != "" {
		c.userNames.Store(senderID, p.SenderNick)
		c.recordChatMember(p.ConversationID, p.SenderNick, senderID)
	}

	// Cache sessionWebhook for immediate replies and image sending.
	if p.SessionWebhook != "" {
		exp := time.Now().Add(45 * time.Minute)
		if p.SessionWebhookExpiredTime > 0 {
			exp = time.UnixMilli(p.SessionWebhookExpiredTime)
		}
		hk := cachedWebhook{
			StaffID:   strings.TrimSpace(p.SenderStaffID),
			Threaded:  p.ThreadID != "" || p.Text.IsReplyMsg,
			URL:       p.SessionWebhook,
			ChatID:    p.ConversationID,
			ChatType:  chatType,
			SenderID:  senderID,
			ExpiresAt: exp,
		}
		if p.MsgID != "" {
			c.msgHooks.Store(p.MsgID, hk)
		}
		if p.ConversationID != "" {
			c.chatHooks.Store(p.ConversationID, hk)
		}
	}

	text := extractDingText(&p)
	quoted := ""
	if p.Text.IsReplyMsg && p.Text.RepliedMsg != nil {
		if t := strAny(p.Text.RepliedMsg.Content["text"]); t != "" {
			if p.Text.RepliedMsg.SenderNick != "" {
				quoted = fmt.Sprintf("[%s]: %s", p.Text.RepliedMsg.SenderNick, t)
			} else {
				quoted = t
			}
		}
	}

	// Stream 机器人群回调本身是定向投递；若平台明确提供了提及标记，以标记为准。
	toBot := chatType == "group" && ((p.IsInAtList == nil && len(p.AtUsers) == 0) || (p.IsInAtList != nil && *p.IsInAtList))
	var mentions []im.Mention
	var parentID string
	if p.Text.IsReplyMsg && p.Text.RepliedMsg != nil {
		parentID = p.Text.RepliedMsg.MsgID
	}
	for _, u := range p.AtUsers {
		id := u.StaffID
		if id == "" {
			id = u.DingtalkID
		}
		if id != "" {
			mentions = append(mentions, im.Mention{OpenID: id})
		}
	}

	senderType := "user"
	switch strings.ToLower(strAny(p.SenderType)) {
	case "app", "robot", "bot":
		senderType = "app"
	case "system":
		senderType = "system"
	}
	msg := im.IncomingMessage{
		Platform:       im.PlatformDingTalk,
		BotID:          c.BotID,
		MessageID:      p.MsgID,
		ParentID:       parentID,
		ThreadID:       p.ThreadID,
		ToBot:          toBot,
		ChatID:         p.ConversationID,
		ChatName:       strings.TrimSpace(p.ConversationTitle),
		ChatType:       chatType,
		MessageType:    p.MsgType,
		ContentRaw:     rawData,
		Text:           text,
		QuotedText:     quoted,
		SenderOpenID:   senderID,
		SenderName:     strings.TrimSpace(p.SenderNick),
		SenderType:     senderType,
		Mentions:       mentions,
		SessionWebhook: p.SessionWebhook,
		CreateTimeMs:   p.CreateAt,
	}

	if c.onMessage != nil {
		go c.onMessage(ctx, msg)
	}
}

func extractDingText(p *dingBotPayload) string {
	if t := strings.TrimSpace(p.Text.Content); t != "" {
		return t
	}
	if p.Content == nil {
		return ""
	}
	// 按 cc-connect 的钉钉音频消息协议取平台已有转写，避免将下载码误当成图片。
	if p.MsgType == "audio" || p.MsgType == "voice" {
		return strings.TrimSpace(strAny(p.Content["recognition"]))
	}
	if t := strAny(p.Content["text"]); t != "" {
		return t
	}
	if rich, ok := p.Content["richText"].([]any); ok {
		var parts []string
		hasImg := false
		for _, item := range rich {
			if m, ok := item.(map[string]any); ok {
				if t := strAny(m["text"]); t != "" {
					parts = append(parts, t)
				}
				if strAny(m["downloadCode"]) != "" {
					hasImg = true
				}
			}
		}
		if joined := strings.TrimSpace(strings.Join(parts, " ")); joined != "" {
			return joined
		}
		if hasImg {
			return "[图片]"
		}
	}
	if fn := strAny(p.Content["fileName"]); fn != "" {
		return "[文件] " + fn
	}
	if p.MsgType == "picture" || strAny(p.Content["downloadCode"]) != "" {
		return "[图片]"
	}
	return ""
}

func (c *BotClient) handleIncomingCardFrame(ctx context.Context, rawData string) string {
	var payload struct {
		OutTrackID string `json:"outTrackId"`
		UserID     string `json:"userId"`
		Content    string `json:"content"`
	}
	if err := json.Unmarshal([]byte(rawData), &payload); err != nil {
		return "{}"
	}
	var contentObj map[string]any
	_ = json.Unmarshal([]byte(payload.Content), &contentObj)
	val := map[string]any{}
	if cp, ok := contentObj["cardPrivateData"].(map[string]any); ok {
		if params, ok := cp["params"].(map[string]any); ok {
			val = params
		}
	}
	if len(val) == 0 && contentObj != nil {
		val = contentObj
	}
	if c.onCardAction != nil {
		_, updatedCard := c.onCardAction(ctx, im.CardAction{
			BotID:          c.BotID,
			OperatorOpenID: payload.UserID,
			MessageID:      payload.OutTrackID,
			ActionValue:    val,
		})
		if updatedCard != nil {
			_ = c.UpdateCard(ctx, payload.OutTrackID, updatedCard)
		}
	}
	return "{}"
}

func (c *BotClient) postSessionWebhook(ctx context.Context, webhookURL string, body map[string]any) error {
	tok, _ := c.getAccessToken(ctx)
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhookURL, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok != "" {
		req.Header.Set("x-acs-dingtalk-access-token", tok)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("dingtalk sessionWebhook failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

func buildMarkdownTitle(text string) string {
	line := strings.TrimSpace(strings.Split(text, "\n")[0])
	line = strings.TrimLeft(line, "#*>- ")
	r := []rune(line)
	if len(r) > 24 {
		line = string(r[:24]) + "…"
	}
	if line == "" {
		return "消息通知"
	}
	return line
}

func (c *BotClient) recordChatMember(chatID, nick, staffID string) {
	chatID, nick, staffID = strings.TrimSpace(chatID), strings.TrimSpace(nick), strings.TrimSpace(staffID)
	if chatID == "" || nick == "" || staffID == "" {
		return
	}
	c.rosterMu.Lock()
	defer c.rosterMu.Unlock()
	if c.chatRoster == nil {
		c.chatRoster = make(map[string]map[string]string)
	}
	if c.chatRoster[chatID] == nil {
		c.chatRoster[chatID] = make(map[string]string)
	}
	c.chatRoster[chatID][staffID] = nick
}

func (c *BotClient) resolveGroupMentions(chatID, text string) (string, []string) {
	if !strings.Contains(text, "@") {
		return text, nil
	}
	c.rosterMu.RLock()
	roster := im.UniqueMentionTargets(c.chatRoster[strings.TrimSpace(chatID)], "")
	c.rosterMu.RUnlock()
	if len(roster) == 0 {
		return text, nil
	}
	return im.RewriteMentions(text, roster, func(_ string, id string) string {
		return "@" + id
	})
}

func buildSessionWebhookBody(text string, isGroup bool, fallbackSenderID string, explicitAtIDs []string) map[string]any {
	atIDs := make([]string, 0, len(explicitAtIDs)+1)
	seen := make(map[string]bool)
	for _, id := range explicitAtIDs {
		id = strings.TrimSpace(id)
		if id != "" && !seen[id] {
			seen[id] = true
			atIDs = append(atIDs, id)
		}
	}
	// If the reply didn't explicitly @mention anyone in a group, keep @mentioning the requester.
	autoAtSender := false
	if isGroup && len(atIDs) == 0 && strings.TrimSpace(fallbackSenderID) != "" {
		atIDs = append(atIDs, strings.TrimSpace(fallbackSenderID))
		autoAtSender = true
	}

	// DingTalk only highlights @userId in blue inside msgtype="text"; markdown triggers
	// notification via atUserIds but renders plain black text. So when explicit @mentions
	// are present without rich markdown formatting, prefer "text" for native blue @ highlight.
	hasMarkdown := mdHintRe.MatchString(text)
	useMarkdown := hasMarkdown || (strings.Contains(text, "\n") && len(explicitAtIDs) == 0)

	var body map[string]any
	if useMarkdown {
		mdText := text
		if autoAtSender {
			mdText = fmt.Sprintf("@%s\n\n%s", fallbackSenderID, text)
		}
		body = map[string]any{
			"msgtype": "markdown",
			"markdown": map[string]any{
				"title": buildMarkdownTitle(text),
				"text":  mdText,
			},
		}
	} else {
		body = map[string]any{
			"msgtype": "text",
			"text":    map[string]any{"content": text},
		}
	}
	if isGroup && len(atIDs) > 0 {
		body["at"] = map[string]any{
			"atUserIds": atIDs,
			"isAtAll":   false,
		}
	}
	return body
}

func (c *BotClient) ReplyText(ctx context.Context, messageID, text string, _ bool) (string, error) {
	if strings.TrimSpace(text) == "" {
		return "", nil
	}
	if raw, ok := c.msgHooks.Load(messageID); ok {
		hk := raw.(cachedWebhook)
		if hk.URL != "" && time.Now().Before(hk.ExpiresAt) {
			sendText := text
			var explicitAtIDs []string
			if hk.ChatType == "group" {
				sendText, explicitAtIDs = c.resolveGroupMentions(hk.ChatID, text)
			}
			body := buildSessionWebhookBody(sendText, hk.ChatType == "group", hk.SenderID, explicitAtIDs)
			if err := c.postSessionWebhook(ctx, hk.URL, body); err != nil {
				return "", err
			}
			return "dt_reply_" + fmt.Sprintf("%d", time.Now().UnixNano()), nil
		}
		// Fallback to OpenAPI when webhook expired
		if hk.Threaded && hk.ChatType == "group" {
			return "", fmt.Errorf("原话题回信地址已失效")
		}
		if hk.ChatType == "group" && hk.ChatID != "" {
			return c.SendText(ctx, "chat_id", hk.ChatID, text)
		}
		if hk.SenderID != "" {
			return c.SendText(ctx, "open_id", hk.SenderID, text)
		}
	}
	return "", fmt.Errorf("dingtalk session context not found for message %s", messageID)
}

func (c *BotClient) ReplyPlainText(ctx context.Context, messageID, text string, _ bool) (string, error) {
	if strings.TrimSpace(text) == "" {
		return "", nil
	}
	if raw, ok := c.msgHooks.Load(messageID); ok {
		hk := raw.(cachedWebhook)
		if hk.URL != "" && time.Now().Before(hk.ExpiresAt) {
			body := map[string]any{
				"msgtype": "text",
				"text":    map[string]any{"content": text},
			}
			if err := c.postSessionWebhook(ctx, hk.URL, body); err != nil {
				return "", err
			}
			return "dt_reply_" + fmt.Sprintf("%d", time.Now().UnixNano()), nil
		}
		if hk.Threaded && hk.ChatType == "group" {
			return "", fmt.Errorf("原话题回信地址已失效")
		}
		if hk.ChatType == "group" && hk.ChatID != "" {
			return c.SendPlainText(ctx, "chat_id", hk.ChatID, text)
		}
		if hk.SenderID != "" {
			return c.SendPlainText(ctx, "open_id", hk.SenderID, text)
		}
	}
	return "", fmt.Errorf("dingtalk session context not found for message %s", messageID)
}

func (c *BotClient) SendPlainText(ctx context.Context, receiveIDType, receiveID, text string) (string, error) {
	return c.sendOpenAPIText(ctx, receiveIDType, receiveID, text, true)
}

func (c *BotClient) SendText(ctx context.Context, receiveIDType, receiveID, text string) (string, error) {
	if strings.TrimSpace(receiveID) == "" || strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("dingtalk target and text required")
	}
	// DingTalk's /v1.0/robot/groupMessages/send OpenAPI has no `at.atUserIds` field;
	// when sending a group message with explicit @mentions, prefer the cached sessionWebhook.
	if receiveIDType == "chat_id" {
		if rewritten, atIDs := c.resolveGroupMentions(receiveID, text); len(atIDs) > 0 {
			if raw, ok := c.chatHooks.Load(receiveID); ok {
				hk := raw.(cachedWebhook)
				if hk.URL != "" && time.Now().Before(hk.ExpiresAt) {
					body := buildSessionWebhookBody(rewritten, true, "", atIDs)
					if err := c.postSessionWebhook(ctx, hk.URL, body); err == nil {
						return "dt_wh_" + fmt.Sprintf("%d", time.Now().UnixNano()), nil
					}
				}
			}
		}
	}
	return c.sendOpenAPIText(ctx, receiveIDType, receiveID, text, false)
}

func (c *BotClient) sendOpenAPIText(ctx context.Context, receiveIDType, receiveID, text string, forcePlain bool) (string, error) {
	if strings.TrimSpace(receiveID) == "" || strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("dingtalk target and text required")
	}
	msgKey := "sampleText"
	paramObj := map[string]any{"content": text}
	if !forcePlain && (mdHintRe.MatchString(text) || strings.Contains(text, "\n")) {
		msgKey = "sampleMarkdown"
		paramObj = map[string]any{
			"title": buildMarkdownTitle(text),
			"text":  text,
		}
	}
	return c.sendOpenAPIMessage(ctx, receiveIDType, receiveID, msgKey, paramObj)
}

func (c *BotClient) sendOpenAPIMessage(ctx context.Context, receiveIDType, receiveID, msgKey string, paramObj map[string]any) (string, error) {
	tok, err := c.getAccessToken(ctx)
	if err != nil {
		return "", err
	}

	paramJSON, _ := json.Marshal(paramObj)

	var endpoint string
	var payload map[string]any
	if receiveIDType == "chat_id" {
		endpoint = apiBaseURL + "/v1.0/robot/groupMessages/send"
		payload = map[string]any{
			"robotCode":          c.RobotCode,
			"openConversationId": receiveID,
			"msgKey":             msgKey,
			"msgParam":           string(paramJSON),
		}
	} else {
		endpoint = apiBaseURL + "/v1.0/robot/oToMessages/batchSend"
		payload = map[string]any{
			"robotCode": c.RobotCode,
			"userIds":   []string{receiveID},
			"msgKey":    msgKey,
			"msgParam":  string(paramJSON),
		}
	}

	b, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", tok)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("dingtalk send failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out struct {
		ProcessQueryKey           string   `json:"processQueryKey"`
		InvalidStaffIdList        []string `json:"invalidStaffIdList"`
		FlowControlledStaffIdList []string `json:"flowControlledStaffIdList"`
	}
	err = json.Unmarshal(raw, &out)
	if msgKey == "sampleFile" && (err != nil || out.ProcessQueryKey == "" || len(out.InvalidStaffIdList)+len(out.FlowControlledStaffIdList) > 0) {
		return "", fmt.Errorf("钉钉文件发送未确认")
	}
	if out.ProcessQueryKey == "" {
		out.ProcessQueryKey = fmt.Sprintf("dt_%d", time.Now().UnixNano())
	}
	return out.ProcessQueryKey, nil
}

// SendCard sends an approval card to the owner on DingTalk:
// - If CardTemplateID is configured, sends a real Stream interactive card via /v1.0/card/instances/createAndDeliver.
// - Otherwise (zero-config default), sends a clean Markdown approval prompt that supports direct chat reply ("批准 <id>" / "拒绝 <id>") or Web Console buttons.
func (c *BotClient) SendCard(ctx context.Context, receiveIDType, receiveID string, card map[string]any) (string, error) {
	meta, _ := card["_meta"].(map[string]any)
	actionID := strAny(meta["action_id"])
	actionType := strAny(meta["action_type"])
	requester := strAny(meta["requester_name"])
	chatName := strAny(meta["chat_name"])
	summary := strAny(meta["summary"])
	detail := strAny(meta["detail"])
	status := strAny(meta["status"])

	if c.CardTemplateID != "" && actionID != "" && receiveID != "" && actionType != "personal_reply_external" {
		if trackID, err := c.sendInteractiveCard(ctx, receiveIDType, receiveID, meta); err == nil {
			c.cardOwner.Store(trackID, receiveID)
			return trackID, nil
		}
		// Gracefully fall back to zero-config Markdown approval prompt if template delivery fails.
	}

	md := formatApprovalMarkdown(actionID, actionType, requester, chatName, summary, detail, status)
	mid, err := c.SendText(ctx, receiveIDType, receiveID, md)
	if err == nil && receiveID != "" {
		c.cardOwner.Store(mid, receiveID)
	}
	return mid, err
}

func approvalLabel(kind string) string {
	switch kind {
	case "personal_reply":
		return "个人回复审批"
	case "personal_reply_external":
		return "个人回复草稿 · 仅支持复制"
	default:
		return "写入审批"
	}
}

func buildDingCardParamMap(meta map[string]any, lastMsg string) map[string]string {
	actionType := strAny(meta["action_type"])
	typeLabel := approvalLabel(actionType)
	status := strAny(meta["status"])
	if status == "" {
		status = "pending"
	}
	return map[string]string{
		"lastMessage":       lastMsg,
		"action_id":         strAny(meta["action_id"]),
		"action_type":       actionType,
		"action_type_label": typeLabel,
		"requester_name":    strAny(meta["requester_name"]),
		"chat_name":         strAny(meta["chat_name"]),
		"summary":           strAny(meta["summary"]),
		"detail":            strAny(meta["detail"]),
		"status":            status,
	}
}

func (c *BotClient) sendInteractiveCard(ctx context.Context, receiveIDType, receiveID string, meta map[string]any) (string, error) {
	tok, err := c.getAccessToken(ctx)
	if err != nil {
		return "", err
	}
	actionID := strAny(meta["action_id"])
	summary := strAny(meta["summary"])
	outTrackID := fmt.Sprintf("bothub_%s_%d", actionID, time.Now().Unix())
	lastMsg := "待审批：" + summary
	if strings.TrimSpace(summary) == "" {
		lastMsg = "你有一条新的审批单"
	}

	payload := map[string]any{
		"cardTemplateId": c.CardTemplateID,
		"outTrackId":     outTrackID,
		"callbackType":   "STREAM",
		"cardData": map[string]any{
			"cardParamMap": buildDingCardParamMap(meta, lastMsg),
		},
	}
	if receiveIDType == "chat_id" {
		payload["openSpaceId"] = fmt.Sprintf("dtv1.card//im_group.%s", receiveID)
		payload["imGroupOpenSpaceModel"] = map[string]any{
			"supportForward":  true,
			"lastMessageI18n": map[string]string{"ZH_CN": lastMsg},
		}
		payload["imGroupOpenDeliverModel"] = map[string]any{
			"robotCode": c.RobotCode,
		}
	} else {
		payload["userId"] = receiveID
		payload["userIdType"] = 1
		payload["openSpaceId"] = fmt.Sprintf("dtv1.card//im_robot.%s", receiveID)
		payload["imRobotOpenSpaceModel"] = map[string]any{
			"supportForward":  true,
			"lastMessageI18n": map[string]string{"ZH_CN": lastMsg},
		}
		payload["imRobotOpenDeliverModel"] = map[string]any{
			"spaceType": "IM_ROBOT",
			"robotCode": c.RobotCode,
		}
	}

	b, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBaseURL+"/v1.0/card/instances/createAndDeliver", bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", tok)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
		return "", fmt.Errorf("dingtalk card create failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return outTrackID, nil
}

func (c *BotClient) UpdateCard(ctx context.Context, messageID string, card map[string]any) error {
	meta, _ := card["_meta"].(map[string]any)
	if meta == nil {
		return nil
	}
	if c.CardTemplateID != "" && strings.HasPrefix(messageID, "bothub_") {
		tok, err := c.getAccessToken(ctx)
		if err == nil {
			lastMsg := "审批状态已更新"
			if sum := strAny(meta["summary"]); sum != "" {
				lastMsg = sum
			}
			payload := map[string]any{
				"outTrackId": messageID,
				"cardData": map[string]any{
					"cardParamMap": buildDingCardParamMap(meta, lastMsg),
				},
			}
			b, _ := json.Marshal(payload)
			req, _ := http.NewRequestWithContext(ctx, http.MethodPut, apiBaseURL+"/v1.0/card/instances", bytes.NewReader(b))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("x-acs-dingtalk-access-token", tok)
			if resp, rErr := c.httpClient.Do(req); rErr == nil {
				_ = resp.Body.Close()
				if resp.StatusCode < 300 {
					return nil
				}
			}
		}
	}
	// Send a lightweight status receipt to owner DM when updated from Web Console.
	if ownerRaw, ok := c.cardOwner.Load(messageID); ok {
		ownerID, _ := ownerRaw.(string)
		status := strAny(meta["status"])
		if ownerID != "" && status != "" && status != "pending" {
			stLabel := map[string]string{
				"approved": "已同意",
				"silent":   "静默",
				"rejected": "已拒绝",
				"todo":     "已收入跟进",
			}[status]
			if stLabel == "" {
				stLabel = status
			}
			_, _ = c.SendText(ctx, "open_id", ownerID, fmt.Sprintf("审批单 `%s` 状态已更新：**%s**", strAny(meta["action_id"]), stLabel))
		}
	}
	return nil
}

func formatApprovalMarkdown(actionID, actionType, requester, chatName, summary, detail, status string) string {
	typeLabel := approvalLabel(actionType)
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("### [%s] 待确认\n\n", typeLabel))
	sb.WriteString(fmt.Sprintf("- **审批单**：`%s`\n", actionID))
	sb.WriteString(fmt.Sprintf("- **来源**：%s · %s\n", requester, chatName))
	sb.WriteString(fmt.Sprintf("- **摘要**：%s\n", summary))
	if detail != "" {
		sb.WriteString("\n---\n" + detail + "\n")
	}
	if status == "" || status == "pending" {
		switch actionType {
		case "personal_reply_external":
			sb.WriteString("\n> 请到审批中心复制草稿，回原会话手动回复。")
		case "personal_reply":
			fmt.Fprintf(&sb, "\n> 回复 `同意 %s` 代发，也可将同意改为静默或收入跟进。", actionID)
		default:
			fmt.Fprintf(&sb, "\n> 回复 `同意 %s` 或 `拒绝 %s`。", actionID, actionID)
		}
	}
	return sb.String()
}

// AddReaction attaches a native DingTalk "🤔 思考中" emotion reaction onto the incoming message.
func (c *BotClient) AddReaction(ctx context.Context, messageID, _ string) (string, error) {
	if messageID == "" {
		return "", nil
	}
	raw, ok := c.msgHooks.Load(messageID)
	if !ok {
		return "", nil
	}
	hk := raw.(cachedWebhook)
	if hk.ChatID == "" {
		return "", nil
	}
	tok, err := c.getAccessToken(ctx)
	if err != nil {
		return "", err
	}
	payload := map[string]any{
		"robotCode":          c.RobotCode,
		"openMsgId":          messageID,
		"openConversationId": hk.ChatID,
		"emotionType":        2,
		"emotionName":        thinkingEmotion,
		"textEmotion": map[string]any{
			"emotionId":    thinkingEmoID,
			"emotionName":  thinkingEmotion,
			"text":         thinkingEmotion,
			"backgroundId": "im_bg_1",
		},
	}
	b, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBaseURL+"/v1.0/robot/emotion/reply", bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", tok)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("dingtalk emotion reply HTTP %d", resp.StatusCode)
	}
	return hk.ChatID, nil
}

// DeleteReaction recalls the native DingTalk "🤔 思考中" emotion reaction when processing completes.
func (c *BotClient) DeleteReaction(ctx context.Context, messageID, reactionID string) error {
	if messageID == "" || reactionID == "" {
		return nil
	}
	tok, err := c.getAccessToken(ctx)
	if err != nil {
		return err
	}
	payload := map[string]any{
		"robotCode":          c.RobotCode,
		"openMsgId":          messageID,
		"openConversationId": reactionID,
		"emotionType":        2,
		"emotionName":        thinkingEmotion,
		"textEmotion": map[string]any{
			"emotionId":    thinkingEmoID,
			"emotionName":  thinkingEmotion,
			"text":         thinkingEmotion,
			"backgroundId": "im_bg_1",
		},
	}
	b, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBaseURL+"/v1.0/robot/emotion/recall", bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", tok)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

// DownloadAttachments downloads any image or file referenced via downloadCode in a DingTalk callback.
func (c *BotClient) DownloadAttachments(ctx context.Context, messageID, msgType, contentRaw, destRoot string) []im.Attachment {
	var p dingBotPayload
	if err := json.Unmarshal([]byte(contentRaw), &p); err != nil {
		return nil
	}
	type ref struct {
		kind string
		code string
		name string
	}
	var refs []ref
	addRef := func(kind, code, name string) {
		code = strings.TrimSpace(code)
		if code == "" {
			return
		}
		refs = append(refs, ref{kind: kind, code: code, name: name})
	}
	if p.Content != nil {
		if dc := strAny(p.Content["downloadCode"]); dc != "" {
			kind := "image"
			name := strAny(p.Content["fileName"])
			if p.MsgType == "file" || name != "" {
				kind = "file"
			}
			addRef(kind, dc, name)
		}
		if rich, ok := p.Content["richText"].([]any); ok {
			for _, item := range rich {
				if m, ok := item.(map[string]any); ok {
					if dc := strAny(m["downloadCode"]); dc != "" {
						addRef("image", dc, "")
					}
				}
			}
		}
	}
	if p.Text.IsReplyMsg && p.Text.RepliedMsg != nil && p.Text.RepliedMsg.Content != nil {
		if dc := strAny(p.Text.RepliedMsg.Content["downloadCode"]); dc != "" {
			name := strAny(p.Text.RepliedMsg.Content["fileName"])
			kind := im.InferAttachmentType(name, "image")
			if name != "" && p.Text.RepliedMsg.MsgType == "file" {
				kind = "file"
			}
			addRef(kind, dc, name)
		}
		if rich, ok := p.Text.RepliedMsg.Content["richText"].([]any); ok {
			for _, item := range rich {
				if m, ok := item.(map[string]any); ok {
					if dc := strAny(m["downloadCode"]); dc != "" {
						addRef("image", dc, "")
					}
				}
			}
		}
	}
	if len(refs) == 0 {
		return nil
	}
	tok, err := c.getAccessToken(ctx)
	if err != nil {
		return nil
	}
	dir := filepath.Join(destRoot, im.SanitizeFilename(messageID))

	var out []im.Attachment
	for idx, r := range refs {
		name := r.name
		if name == "" {
			if r.kind == "image" {
				name = fmt.Sprintf("image_%d.png", idx+1)
			} else {
				name = fmt.Sprintf("file_%d.bin", idx+1)
			}
		}
		existingPath := filepath.Join(dir, im.SanitizeFilename(name))
		if st, statErr := os.Stat(existingPath); statErr == nil && !st.IsDir() && st.Size() > 0 && st.Size() <= im.MaxAttachmentBytes {
			out = append(out, im.Attachment{
				Type:      im.InferAttachmentType(name, r.kind),
				Key:       r.code,
				Name:      name,
				LocalPath: existingPath,
			})
			continue
		}
		dlURL, err := c.exchangeDownloadURL(ctx, tok, r.code)
		if err != nil || dlURL == "" {
			continue
		}
		dst, err := c.downloadToDir(ctx, dlURL, dir, name)
		if err != nil {
			continue
		}
		out = append(out, im.Attachment{
			Type:      im.InferAttachmentType(name, r.kind),
			Key:       r.code,
			Name:      name,
			LocalPath: dst,
		})
	}
	return out
}

func (c *BotClient) exchangeDownloadURL(ctx context.Context, tok, downloadCode string) (string, error) {
	b, _ := json.Marshal(map[string]any{
		"robotCode":    c.RobotCode,
		"downloadCode": downloadCode,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBaseURL+"/v1.0/robot/messageFiles/download", bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", tok)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	var out struct {
		DownloadURL string `json:"downloadUrl"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || out.DownloadURL == "" {
		return "", fmt.Errorf("dingtalk downloadUrl missing: %s", strings.TrimSpace(string(raw)))
	}
	return out.DownloadURL, nil
}

func (c *BotClient) downloadToDir(ctx context.Context, dlURL, destDir, filename string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
	if err != nil {
		return "", err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return im.SaveAttachmentStream(destDir, filename, resp.Body)
}

func (c *BotClient) GetMessageDetail(_ context.Context, _ string) (string, string, string, error) {
	// DingTalk delivers quoted repliedMsg inline on the Stream callback; no extra fetch needed.
	return "", "", "", nil
}

func (c *BotClient) GetReplyChain(_ context.Context, _ string, _ int, _ string) ([]im.HistoryMessage, []im.Attachment, error) {
	return nil, nil, nil
}

func (c *BotClient) ListRecentMessages(_ context.Context, _, _ string, _ int, _ int64) ([]im.HistoryMessage, error) {
	return nil, nil
}

// UploadAndSendImage uploads a local image (e.g. meme) to DingTalk media API and sends it.
func (c *BotClient) UploadAndSendImage(ctx context.Context, imagePath, replyMessageID, chatID string, _ bool) (string, error) {
	oapiTok, err := c.getOapiAccessToken(ctx)
	if err != nil {
		return "", err
	}
	mediaID, err := c.uploadMediaImage(ctx, oapiTok, imagePath)
	if err != nil {
		return "", err
	}

	// Prefer active sessionWebhook (supports inline markdown image via media_id)
	var hk cachedWebhook
	hasHook := false
	if replyMessageID != "" {
		if raw, ok := c.msgHooks.Load(replyMessageID); ok {
			hk = raw.(cachedWebhook)
			hasHook = hk.URL != "" && time.Now().Before(hk.ExpiresAt)
			if !hasHook && hk.Threaded {
				return "", fmt.Errorf("原话题图片回信地址已失效")
			}
		}
	}
	if !hasHook && chatID != "" {
		if raw, ok := c.chatHooks.Load(chatID); ok {
			hk = raw.(cachedWebhook)
			hasHook = hk.URL != "" && time.Now().Before(hk.ExpiresAt)
		}
	}
	if hasHook {
		body := map[string]any{
			"msgtype": "markdown",
			"markdown": map[string]any{
				"title": "图片",
				"text":  fmt.Sprintf("![](%s)", mediaID),
			},
		}
		if err := c.postSessionWebhook(ctx, hk.URL, body); err != nil {
			return "", err
		}
		return mediaID, nil
	}

	// Fallback: send sampleImageMsg via OpenAPI
	if chatID == "" {
		return "", fmt.Errorf("dingtalk image send failed: no active webhook or chatID")
	}
	tok, err := c.getAccessToken(ctx)
	if err != nil {
		return "", err
	}
	paramJSON, _ := json.Marshal(map[string]any{"photoURL": mediaID})
	payload := map[string]any{
		"robotCode":          c.RobotCode,
		"openConversationId": chatID,
		"msgKey":             "sampleImageMsg",
		"msgParam":           string(paramJSON),
	}
	b, _ := json.Marshal(payload)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, apiBaseURL+"/v1.0/robot/groupMessages/send", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", tok)
	resp, rErr := c.httpClient.Do(req)
	if rErr != nil {
		return "", fmt.Errorf("dingtalk group image send failed: %w", rErr)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("dingtalk group image send HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return mediaID, nil
}

// SendFile 用原消息的群 ID 或员工 ID 发送文件。普通消息接口不能复现话题，禁止降级成群发。
func (c *BotClient) SendFile(ctx context.Context, src im.IncomingMessage, file im.FileAttachment) (string, error) {
	raw, _ := c.msgHooks.Load(src.MessageID)
	hk, ok := raw.(cachedWebhook)
	if !ok || src.BotID != c.BotID || src.ChatID == "" || hk.ChatID != src.ChatID || hk.ChatType != src.ChatType ||
		hk.SenderID != src.SenderOpenID || time.Now().After(hk.ExpiresAt) || hk.Threaded || src.ThreadID != "" || src.ParentID != "" {
		return "", fmt.Errorf("无法在钉钉原会话安全回传文件")
	}
	kind, target := "chat_id", src.ChatID
	if src.ChatType == "p2p" {
		if hk.StaffID == "" || hk.StaffID != src.SenderOpenID {
			return "", fmt.Errorf("无法确认钉钉私聊收件人")
		}
		kind, target = "open_id", hk.StaffID
	}
	tok, err := c.getOapiAccessToken(ctx)
	if err != nil {
		return "", err
	}
	mediaID, err := c.uploadMedia(ctx, tok, "file", file.Name, bytes.NewReader(file.Data))
	if err != nil {
		return "", fmt.Errorf("钉钉文件上传未确认")
	}
	return c.sendOpenAPIMessage(ctx, kind, target, "sampleFile", map[string]any{
		"mediaId": mediaID, "fileName": file.Name, "fileType": strings.TrimPrefix(strings.ToLower(filepath.Ext(file.Name)), "."),
	})
}

func (c *BotClient) uploadMediaImage(ctx context.Context, oapiToken, imagePath string) (string, error) {
	f, err := os.Open(imagePath)
	if err != nil {
		return "", err
	}
	defer f.Close()

	return c.uploadMedia(ctx, oapiToken, "image", filepath.Base(imagePath), f)
}

func (c *BotClient) uploadMedia(ctx context.Context, oapiToken, kind, name string, data io.Reader) (string, error) {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	part, err := mw.CreateFormFile("media", name)
	if err != nil {
		return "", err
	}
	if n, err := io.Copy(part, io.LimitReader(data, maxAttachBytes+1)); err != nil {
		return "", err
	} else if n == 0 || n > maxAttachBytes {
		return "", fmt.Errorf("钉钉上传文件大小无效")
	}
	_ = mw.Close()

	u := fmt.Sprintf("%s/media/upload?access_token=%s&type=%s", oapiBaseURL, url.QueryEscape(oapiToken), kind)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, &buf)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	var out struct {
		ErrCode int    `json:"errcode"`
		ErrMsg  string `json:"errmsg"`
		MediaID string `json:"media_id"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || resp.StatusCode >= 300 || out.ErrCode != 0 || out.MediaID == "" {
		return "", fmt.Errorf("dingtalk media upload failed: %s", strings.TrimSpace(string(raw)))
	}
	return out.MediaID, nil
}

// ListChats returns chats discovered from incoming group @-mentions (DingTalk has no robot list-all-groups API).
func (c *BotClient) ListChats(_ context.Context) ([]im.ChatSummary, error) {
	var out []im.ChatSummary
	c.chatNames.Range(func(k, v any) bool {
		cid, _ := k.(string)
		name, _ := v.(string)
		if cid != "" {
			out = append(out, im.ChatSummary{
				ChatID:   cid,
				Name:     name,
				ChatMode: "group",
			})
		}
		return true
	})
	return out, nil
}

func (c *BotClient) ResolveChatName(_ context.Context, chatID string) string {
	if v, ok := c.chatNames.Load(chatID); ok {
		if s, ok := v.(string); ok && s != "" {
			return s
		}
	}
	return chatID
}

func (c *BotClient) ResolveUserName(_ context.Context, openID string) string {
	if v, ok := c.userNames.Load(openID); ok {
		if s, ok := v.(string); ok && s != "" {
			return s
		}
	}
	return openID
}

func (c *BotClient) ResolveUserNameInChat(ctx context.Context, _ string, openID string) string {
	return c.ResolveUserName(ctx, openID)
}
