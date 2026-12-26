package im

import (
	"context"
	"sync"
	"time"
)

const (
	PlatformFeishu   = "feishu"
	PlatformDingTalk = "dingtalk"
)

// NormalizePlatform normalizes empty or unknown values to "feishu" for backward compatibility.
func NormalizePlatform(p string) string {
	switch p {
	case "dingtalk", "dt":
		return PlatformDingTalk
	default:
		return PlatformFeishu
	}
}

type IncomingMessage struct {
	Platform       string // "feishu" | "dingtalk"
	BotID          string
	MessageID      string
	RootID         string
	ParentID       string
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
	SendCard(ctx context.Context, receiveIDType, receiveID string, card map[string]any) (string, error)
	UpdateCard(ctx context.Context, messageID string, card map[string]any) error
	AddReaction(ctx context.Context, messageID, emojiType string) (string, error)
	DeleteReaction(ctx context.Context, messageID, reactionID string) error
	DownloadAttachments(ctx context.Context, messageID, msgType, contentRaw, destRoot string) []Attachment
	GetMessageDetail(ctx context.Context, messageID string) (text string, msgType string, contentRaw string, err error)
	UploadAndSendImage(ctx context.Context, imagePath, replyMessageID, chatID string, inThread bool) (string, error)
	ListChats(ctx context.Context) ([]ChatSummary, error)
	ResolveChatName(ctx context.Context, chatID string) string
	ResolveUserName(ctx context.Context, openID string) string
}

// TypingReactionAck adds a lightweight emoji reaction on the triggering message
// while the agent is processing, and cleanly removes it on Release().
type TypingReactionAck struct {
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
