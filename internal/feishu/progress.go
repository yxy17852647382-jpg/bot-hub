package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// SupportsProgressCard 声明飞书 BotClient 在 API 客户端就绪时支持原帖回复进度卡片与同卡片更新。
func (c *BotClient) SupportsProgressCard() bool {
	return c != nil && c.api != nil
}

// ReplyCard 100% 原帖回复交互式卡片并返回新卡片 messageID。
// 当底层 HTTP/网络报错导致服务端是否已落库未知时返回 ambiguous=true，供上层停止盲重试。
func (c *BotClient) ReplyCard(ctx context.Context, messageID string, card map[string]any, replyInThread bool) (string, bool, error) {
	if c == nil || c.api == nil {
		return "", false, fmt.Errorf("feishu api client not initialized")
	}
	if messageID == "" {
		return "", false, fmt.Errorf("empty reply message id")
	}
	cb, err := json.Marshal(stripInternalCardMeta(card))
	if err != nil {
		return "", false, err
	}
	mid, code, msg, err := c.sendReplyRaw(ctx, messageID, larkim.MsgTypeInteractive, string(cb), replyInThread)
	if err != nil {
		// 传输层错误（如超时/断连）无法确认飞书服务端是否已发出卡片，标记 ambiguous
		return "", true, err
	}
	if code != 0 {
		// 飞书业务错误码明确拒绝创建，未发出任何消息，ambiguous=false
		return "", false, fmt.Errorf("feishu reply card failed (%d): %s", code, msg)
	}
	return mid, false, nil
}

// ReplyProgressCard 原帖回复轻量阶段进度卡片（实现 im.ProgressCardClient 可选接口）。
func (c *BotClient) ReplyProgressCard(ctx context.Context, messageID, stageText string, replyInThread bool) (string, bool, error) {
	return c.ReplyCard(ctx, messageID, buildProgressStageCard(stageText), replyInThread)
}

// UpdateProgressCard 使用 UpdateCard 就地刷新同一张进度卡片的阶段文案。
func (c *BotClient) UpdateProgressCard(ctx context.Context, cardMessageID, stageText string) error {
	if c == nil || c.api == nil || cardMessageID == "" {
		return nil
	}
	return c.UpdateCard(ctx, cardMessageID, buildProgressStageCard(stageText))
}

// FinishProgressCard 在同一张原帖回复卡片上用最终回复内容覆盖进度态。
// 优先支持原生 Card 2.0 直通，否则复用现有 BuildRichMarkdownCard 渲染终态正文（含群 @ 解析与长度保护）。
func (c *BotClient) FinishProgressCard(ctx context.Context, replyToMessageID, cardMessageID, finalText string) error {
	if c == nil || c.api == nil || cardMessageID == "" {
		return fmt.Errorf("feishu progress card not initialized")
	}
	if replyToMessageID != "" {
		if cidRaw, ok := c.msgChatCache.Load(replyToMessageID); ok {
			if cid, _ := cidRaw.(string); cid != "" {
				finalText = c.ResolveGroupMentions(ctx, cid, finalText)
			}
		}
	}
	if cardJSON, ok := NormalizeCardJSON(finalText); ok && len(cardJSON) <= maxFeishuRichBytes {
		var rawCard map[string]any
		if err := json.Unmarshal([]byte(cardJSON), &rawCard); err == nil {
			return c.UpdateCard(ctx, cardMessageID, rawCard)
		}
	}
	card := BuildRichMarkdownCard(truncateCardFinalText(finalText))
	return c.UpdateCard(ctx, cardMessageID, card)
}

func buildProgressStageCard(stageText string) map[string]any {
	return map[string]any{
		"schema": "2.0",
		"config": map[string]any{
			"wide_screen_mode": true,
			"update_multi":     true,
		},
		"body": map[string]any{
			"elements": []map[string]any{
				{
					"tag":     "markdown",
					"content": stageText,
				},
			},
		},
	}
}

func truncateCardFinalText(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return "（已完成）"
	}
	const maxBytes = maxFeishuRichBytes - 2048
	if len(text) <= maxBytes {
		return text
	}
	runes := []rune(text)
	for len(runes) > 0 && len(string(runes)) > maxBytes {
		runes = runes[:len(runes)*9/10]
	}
	return string(runes) + "\n\n…（内容过长已截断）"
}
