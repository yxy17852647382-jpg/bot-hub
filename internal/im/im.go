package im

import (
	"context"
	"strings"
	"sync"
	"time"
)

const (
	PlatformWeixin   = "weixin"
	PlatformFeishu   = "feishu"
	PlatformDingTalk = "dingtalk"
)

// NormalizePlatform normalizes empty or unknown values to "feishu" for backward compatibility.
func NormalizePlatform(p string) string {
	switch p {
	case "weixin":
		return PlatformWeixin
	case "dingtalk", "dt":
		return PlatformDingTalk
	default:
		return PlatformFeishu
	}
}

// 群成员的身份由平台提供，模型只选择公开名称。
type GroupBot struct{ Name, OpenID, AppID string }
type Assignment struct {
	GroupBot
	Question         string
	AlreadyMentioned bool
}
type GroupBotSource interface {
	GroupBots(context.Context, string) []GroupBot
}

type IncomingMessage struct {
	ReceivedAt  time.Time    `json:"-"`
	Assignments []Assignment `json:"-"` // 仅由宿主依据群内真实成员填充，不从历史队列重放

	WorkTarget     string `json:"-"` // 主模型限定的本轮分工，保留原始请求核对授权。
	MainChatOrigin bool   `json:"-"`
	MemoryDecision string `json:"-"`
	DeliverFiles   bool   `json:"-"`
	InspectFirst   bool   `json:"-"`
	VerifyAfter    bool   `json:"-"`
	// 由本机接入层填写，永远不从平台正文或模型输出反推。
	ConversationID string `json:"-"`
	ParentWork     string `json:"-"`
	Recovered      bool   `json:"-"`
	ToBot          bool   // 平台明确投递给当前机器人，与正文中的昵称区分
	Platform       string // "feishu" | "dingtalk"
	BotID          string
	MessageID      string
	RootID         string
	ParentID       string
	ThreadID       string
	ChatID         string
	ChatName       string // optional inline chat title (e.g. DingTalk conversationTitle)
	ChatType       string // "p2p" | "group"
	MessageType    string // "text" | "post" | "image" | "picture" | "richText" | "file" ...
	ContentRaw     string
	Text           string
	QuotedText     string // optional inline quoted text (e.g. DingTalk repliedMsg)
	SenderOpenID   string
	SenderName     string // optional inline display name (e.g. DingTalk senderNick)
	SenderType     string // "user" | "app"
	Mentions       []Mention
	SessionWebhook string // optional platform reply webhook (e.g. DingTalk sessionWebhook)
	CreateTimeMs   int64
}

func MentionsID(mentions []Mention, ids ...string) bool {
	for _, mt := range mentions {
		for _, id := range ids {
			if id != "" && mt.OpenID == id {
				return true
			}
		}
	}
	return false
}

func IsBotSender(senderType, senderID string) bool {
	switch strings.ToLower(senderType) {
	case "app", "bot", "robot":
		return true
	}
	return strings.HasPrefix(senderID, "cli_")
}

func RuleSilence(policy, reason string) string {
	return "规则判断 · " + policy + " · " + reason
}

type Mention struct {
	Key    string
	OpenID string
	Name   string
}

type Attachment struct {
	Type      string `json:"type"` // "image" | "file"
	Key       string `json:"key"`
	Name      string `json:"name"`
	LocalPath string `json:"local_path"`
}

type CardAction struct {
	BotID          string
	OperatorOpenID string
	MessageID      string
	ActionValue    map[string]any
}

type ChatSummary struct {
	ChatID      string `json:"chat_id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	ChatMode    string `json:"chat_mode"`
}

// HistoryMessage 表示一条可用于上下文注入的历史或引用消息。
type HistoryMessage struct {
	ContentRaw   string    `json:"-"`
	Mentions     []Mention `json:"-"`
	UpdatedMS    int64
	ChatID       string
	MessageID    string
	ParentID     string
	RootID       string
	ThreadID     string
	SenderID     string
	SenderName   string
	SenderType   string // "user" | "app"
	MessageType  string
	Text         string
	CreateTimeMs int64
}

// RecallAware 表示支持消息撤回回调的 IM 客户端。
type RecallAware interface {
	SetRecallHandler(onRecall func(botID, chatID, messageID string))
}

// GroupMentionResolver 将群聊回复正文中的纯文本 @名称 转为平台原生真 @ 格式。
type GroupMentionResolver interface {
	ResolveGroupMentions(ctx context.Context, chatID, text string) string
}

// FileSender 仅接收本轮文件内容。发送位置由原消息确定，执行模型不能指定收件人或本机路径。
type FileSender interface {
	SendFile(context.Context, IncomingMessage, FileAttachment) (string, error)
}

type FileAttachment struct {
	Name string
	Data []byte
}

// Client is the unified IM transport implemented by both Feishu and DingTalk bot clients.
type Client interface {
	Platform() string
	IsConnected() bool
	ConnectionInfo() (state string, connected bool, connectedAt int64, lastErr string)
	SetHandlers(
		onMessage func(context.Context, IncomingMessage),
		onCardAction func(context.Context, CardAction) (string, map[string]any),
	)
	StartWS(ctx context.Context) error
	SendText(ctx context.Context, receiveIDType, receiveID, text string) (string, error)
	ReplyText(ctx context.Context, messageID, text string, replyInThread bool) (string, error)
	SendPlainText(ctx context.Context, receiveIDType, receiveID, text string) (string, error)
	ReplyPlainText(ctx context.Context, messageID, text string, replyInThread bool) (string, error)
	SendCard(ctx context.Context, receiveIDType, receiveID string, card map[string]any) (string, error)
	UpdateCard(ctx context.Context, messageID string, card map[string]any) error
	AddReaction(ctx context.Context, messageID, emojiType string) (string, error)
	DeleteReaction(ctx context.Context, messageID, reactionID string) error
	DownloadAttachments(ctx context.Context, messageID, msgType, contentRaw, destRoot string) []Attachment
	GetMessageDetail(ctx context.Context, messageID string) (text string, msgType string, contentRaw string, err error)
	GetReplyChain(ctx context.Context, parentID string, maxDepth int, destRoot string) ([]HistoryMessage, []Attachment, error)
	ListRecentMessages(ctx context.Context, containerType, containerID string, limit int, beforeMs int64) ([]HistoryMessage, error)
	UploadAndSendImage(ctx context.Context, imagePath, replyMessageID, chatID string, inThread bool) (string, error)
	ListChats(ctx context.Context) ([]ChatSummary, error)
	ResolveChatName(ctx context.Context, chatID string) string
	ResolveUserName(ctx context.Context, openID string) string
	ResolveUserNameInChat(ctx context.Context, chatID, openID string) string
}

// TypingReactionAck adds a lightweight emoji reaction on the triggering message
// while the agent is processing, and cleanly removes it on Release().
type TypingReactionAck struct {
	stopTyping context.CancelFunc
	client     Client
	messageID  string
	mu         sync.Mutex
	reactionID string
	released   bool
}

func StartTypingAck(client Client, messageID, emojiType string) *TypingReactionAck {
	ack := &TypingReactionAck{client: client, messageID: messageID}
	if client == nil || messageID == "" {
		return ack
	}
	if native, ok := client.(interface{ KeepTyping(context.Context, string) }); ok {
		ctx, cancel := context.WithCancel(context.Background())
		ack.stopTyping = cancel
		go native.KeepTyping(ctx, messageID)
		return ack
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		rid, err := client.AddReaction(ctx, messageID, emojiType)
		if err != nil || rid == "" {
			return
		}
		ack.mu.Lock()
		alreadyReleased := ack.released
		if !alreadyReleased {
			ack.reactionID = rid
		}
		ack.mu.Unlock()
		if alreadyReleased {
			dCtx, dCancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer dCancel()
			_ = client.DeleteReaction(dCtx, messageID, rid)
		}
	}()
	return ack
}

func (a *TypingReactionAck) Release() {
	if a == nil || a.client == nil || a.messageID == "" {
		return
	}
	a.mu.Lock()
	if a.released {
		a.mu.Unlock()
		return
	}
	a.released = true
	if a.stopTyping != nil {
		a.stopTyping()
	}
	rid := a.reactionID
	a.reactionID = ""
	a.mu.Unlock()
	if rid == "" {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		_ = a.client.DeleteReaction(ctx, a.messageID, rid)
	}()
}

// 原始卡片仅供审查展示，不把交互回调、附件数据或整份 JSON 传入会话执行链路。
type ReviewCard struct {
	MessageID, ChatID, RootID, ParentID, ThreadID string
	Text                                          string
	UpdatedMS                                     int64
	Deleted                                       bool
}
