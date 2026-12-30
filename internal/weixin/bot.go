package weixin

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/im"
)

const (
	platformWeixin    = "weixin"
	defaultLongPollMS = 35000
	maxMsgCtxCache    = 512
)

var errUnsupported = errors.New("weixin: 当前能力不支持")

type msgTarget struct{ peer, token string }

// BotClient 微信 iLink 私聊长轮询客户端，裁剪移植自 cc-connect platform/weixin/weixin.go (1d319c8, MIT)。
type BotClient struct {
	botID, accountID, token string
	api                     *apiClient
	mu                      sync.RWMutex
	onMessage               func(context.Context, im.IncomingMessage)
	state, lastErr, syncBuf string
	connected               bool
	connectedAt             int64
	pauseUntil              time.Time
	peerTokens              map[string]string
	msgTargets              map[string]msgTarget
	typing                  map[string]int
	msgOrder                []string
}

func NewBotClient(botID, accountID, token string) *BotClient {
	tok := strings.TrimSpace(token)
	return &BotClient{
		botID: strings.TrimSpace(botID), accountID: strings.TrimSpace(accountID), token: tok,
		api: newAPIClient("", tok, "", nil), state: "disconnected",
		typing: make(map[string]int), peerTokens: make(map[string]string), msgTargets: make(map[string]msgTarget),
	}
}

func (c *BotClient) Platform() string  { return platformWeixin }
func (c *BotClient) IsConnected() bool { c.mu.RLock(); defer c.mu.RUnlock(); return c.connected }
func (c *BotClient) ConnectionInfo() (string, bool, int64, string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.state, c.connected, c.connectedAt, c.lastErr
}
func (c *BotClient) SetHandlers(onMsg func(context.Context, im.IncomingMessage), _ func(context.Context, im.CardAction) (string, map[string]any)) {
	c.mu.Lock()
	c.onMessage = onMsg
	c.mu.Unlock()
}

// StartWS 单协程运行 iLink 长轮询并遵守 ctx 取消（源自 cc-connect platform/weixin/weixin.go pollLoop, MIT）。
func (c *BotClient) StartWS(ctx context.Context) error {
	if c.token == "" {
		err := errors.New("weixin: 缺少凭证")
		c.setConn("error", false, err.Error())
		return err
	}
	c.setConn("connecting", false, "")
	defer c.setConn("disconnected", false, "")

	backoff, timeoutMs := time.Second, defaultLongPollMS
	for ctx.Err() == nil {
		c.mu.RLock()
		wait, buf := time.Until(c.pauseUntil), c.syncBuf
		c.mu.RUnlock()
		if wait > 0 {
			if !sleepCtx(ctx, min(wait, 5*time.Second)) {
				return nil
			}
			continue
		}
		resp, err := c.api.getUpdates(ctx, buf, timeoutMs)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			c.setConn("reconnecting", false, err.Error())
			slog.Warn("weixin: getUpdates 失败", "bot_id", c.botID, "error", err, "backoff", backoff)
			if !sleepCtx(ctx, backoff) {
				return nil
			}
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second
		if resp.Errcode == sessionExpiredErrcode {
			c.mu.Lock()
			c.pauseUntil, c.connected, c.state, c.lastErr, c.msgOrder = time.Now().Add(time.Hour), false, "error", "weixin: 会话已过期 (errcode=-14)", nil
			clear(c.peerTokens)
			clear(c.msgTargets)
			c.mu.Unlock()
			continue
		}
		if resp.Ret != 0 || resp.Errcode != 0 {
			c.setConn("error", false, fmt.Sprintf("weixin: getUpdates ret=%d errcode=%d", resp.Ret, resp.Errcode))
			slog.Warn("weixin: getUpdates 异常", "bot_id", c.botID, "ret", resp.Ret, "errcode", resp.Errcode)
			if !sleepCtx(ctx, 3*time.Second) {
				return nil
			}
			continue
		}
		if resp.LongpollingTimeoutMs > 0 {
			timeoutMs = resp.LongpollingTimeoutMs
		}
		c.mu.Lock()
		if resp.GetUpdatesBuf != "" {
			c.syncBuf = resp.GetUpdatesBuf
		}
		if !c.connected {
			c.connectedAt = time.Now().UnixMilli()
		}
		c.connected, c.state, c.lastErr = true, "connected", ""
		onMsg := c.onMessage
		c.mu.Unlock()
		for i := range resp.Msgs {
			c.handleInbound(ctx, &resp.Msgs[i], onMsg)
		}
	}
	return nil
}

// handleInbound 转换私聊入站消息并严格按 peer 与原消息记忆 context_token（源自 cc-connect platform/weixin/weixin.go, MIT）。
func (c *BotClient) handleInbound(ctx context.Context, m *weixinMessage, onMsg func(context.Context, im.IncomingMessage)) {
	from := strings.TrimSpace(m.FromUserID)
	if (m.MessageType != 0 && m.MessageType != messageTypeUser) || from == "" || (c.accountID != "" && from == c.accountID) {
		return
	}
	msgID := fmt.Sprintf("wx.%s.%d", from, m.MessageID)
	if m.MessageID == 0 {
		msgID = fmt.Sprintf("wx.%s.%d.%d.%s", from, m.Seq, m.CreateTimeMs, m.ClientID)
	}
	if strings.TrimSpace(m.ContextToken) == "" {
		return
	}
	if tok := strings.TrimSpace(m.ContextToken); tok != "" {
		c.mu.Lock()
		c.peerTokens[from] = tok
		if _, ok := c.msgTargets[msgID]; !ok {
			if len(c.msgOrder) >= maxMsgCtxCache {
				delete(c.msgTargets, c.msgOrder[0])
				c.msgOrder = c.msgOrder[1:]
			}
			c.msgOrder = append(c.msgOrder, msgID)
		}
		c.msgTargets[msgID] = msgTarget{peer: from, token: tok}
		c.mu.Unlock()
	}
	text := strings.TrimSpace(bodyFromItemList(m.ItemList))
	if text == "" || onMsg == nil {
		return
	}
	ts := m.CreateTimeMs
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}
	onMsg(ctx, im.IncomingMessage{
		ToBot: true, Platform: platformWeixin, BotID: c.botID, MessageID: msgID,
		ChatID: from, ChatType: "p2p", MessageType: "text", Text: text,
		SenderOpenID: from, SenderType: "user", CreateTimeMs: ts,
	})
}

// 沿用 cc-connect 的 iLink 输入状态协议。使用原消息的接收人和凭据，绝不将过程拆成多条微信。
func (c *BotClient) KeepTyping(ctx context.Context, id string) {
	c.mu.RLock()
	target := c.msgTargets[id]
	c.mu.RUnlock()
	if target.peer == "" || target.token == "" || ctx.Err() != nil {
		return
	}
	ticket, err := c.api.typingTicket(ctx, target)
	if err != nil || ticket == "" || ctx.Err() != nil {
		return
	}
	c.mu.Lock()
	c.typing[target.peer]++
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.typing[target.peer]--
		last := c.typing[target.peer] == 0
		if last {
			delete(c.typing, target.peer)
		}
		c.mu.Unlock()
		if last {
			stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = c.api.sendTyping(stop, target.peer, ticket, 2)
		}
	}()
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		if c.api.sendTyping(ctx, target.peer, ticket, 1) != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (c *BotClient) SendText(ctx context.Context, _, receiveID, text string) (string, error) {
	peer := strings.TrimSpace(receiveID)
	c.mu.RLock()
	tok := c.peerTokens[peer]
	c.mu.RUnlock()
	if peer == "" || tok == "" {
		return "", errors.New("weixin: 未知接收人或 context_token 已失效")
	}
	return c.sendWithToken(ctx, peer, tok, text)
}

func (c *BotClient) ReplyText(ctx context.Context, messageID, text string, _ bool) (string, error) {
	c.mu.RLock()
	t, ok := c.msgTargets[strings.TrimSpace(messageID)]
	c.mu.RUnlock()
	if !ok || t.peer == "" || t.token == "" {
		return "", errors.New("weixin: 原消息未知或 context_token 已失效")
	}
	return c.sendWithToken(ctx, t.peer, t.token, text)
}

func (c *BotClient) SendPlainText(ctx context.Context, t, id, s string) (string, error) {
	return c.SendText(ctx, t, id, s)
}
func (c *BotClient) ReplyPlainText(ctx context.Context, m, s string, b bool) (string, error) {
	return c.ReplyText(ctx, m, s, b)
}

// sendWithToken 发送私聊文本（源自 cc-connect platform/weixin/weixin.go sendChunk, MIT）。
func (c *BotClient) sendWithToken(ctx context.Context, peer, tok, text string) (string, error) {
	body := strings.TrimSpace(text)
	if body == "" {
		return "", errors.New("weixin: 发送内容为空")
	}
	clientID := "bh-" + randHex(6)
	if err := c.api.sendText(ctx, peer, body, tok, clientID); err != nil {
		if strings.Contains(err.Error(), "-14") {
			c.mu.Lock()
			delete(c.peerTokens, peer)
			for mid, t := range c.msgTargets {
				if t.peer == peer {
					delete(c.msgTargets, mid)
				}
			}
			c.mu.Unlock()
		}
		return "", err
	}
	return clientID, nil
}

func (c *BotClient) SendCard(context.Context, string, string, map[string]any) (string, error) {
	return "", errUnsupported
}
func (c *BotClient) UpdateCard(context.Context, string, map[string]any) error { return errUnsupported }
func (c *BotClient) AddReaction(context.Context, string, string) (string, error) {
	return "", errUnsupported
}
func (c *BotClient) DeleteReaction(context.Context, string, string) error { return errUnsupported }
func (c *BotClient) DownloadAttachments(context.Context, string, string, string, string) []im.Attachment {
	return nil
}
func (c *BotClient) GetMessageDetail(context.Context, string) (string, string, string, error) {
	return "", "", "", errUnsupported
}
func (c *BotClient) GetReplyChain(context.Context, string, int, string) ([]im.HistoryMessage, []im.Attachment, error) {
	return nil, nil, errUnsupported
}
func (c *BotClient) ListRecentMessages(context.Context, string, string, int, int64) ([]im.HistoryMessage, error) {
	return nil, errUnsupported
}
func (c *BotClient) UploadAndSendImage(context.Context, string, string, string, bool) (string, error) {
	return "", errUnsupported
}
func (c *BotClient) ListChats(context.Context) ([]im.ChatSummary, error)          { return nil, errUnsupported }
func (c *BotClient) ResolveChatName(context.Context, string) string               { return "" }
func (c *BotClient) ResolveUserName(context.Context, string) string               { return "" }
func (c *BotClient) ResolveUserNameInChat(context.Context, string, string) string { return "" }

func (c *BotClient) setConn(state string, connected bool, lastErr string) {
	c.mu.Lock()
	if connected && !c.connected {
		c.connectedAt = time.Now().UnixMilli()
	}
	c.state, c.connected, c.lastErr = state, connected, lastErr
	c.mu.Unlock()
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func randHex(n int) string { b := make([]byte, n); _, _ = rand.Read(b); return hex.EncodeToString(b) }
