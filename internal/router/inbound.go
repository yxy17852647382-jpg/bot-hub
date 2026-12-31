package router

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/agent"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// 只有可独立恢复的文字入队。含凭据的回调原文、短期 webhook 和附件下载码不落库。
func (r *Router) receipt(msg im.IncomingMessage, bot config.BotConfig, text string) *session.Pending {
	p := &session.Pending{BotID: bot.BotID, ChatID: msg.ChatID, MessageID: msg.MessageID, CreatedAt: messageTime(msg)}
	ctl, _ := explicitControl(botMessageText(msg, bot))
	if im.NormalizePlatform(bot.Platform) == im.PlatformWeixin || msg.MessageType != "text" || msg.SenderOpenID == "" || ctl != "" || strings.TrimSpace(text) == "" ||
		webCmdRe.MatchString(botMessageText(msg, bot)) || strings.HasPrefix(strings.TrimSpace(text), "/") ||
		text != strings.TrimSpace(msg.Text) || approvalReply(bot, msg) != nil || msg.SenderType == "system" {
		return p
	}
	msg.ContentRaw = ""
	msg.SessionWebhook = ""
	msg.QuotedText = r.RedactReviewText(msg.QuotedText)
	b, err := json.Marshal(msg)
	if err == nil {
		p.Payload = string(b)
	}
	return p
}

func (r *Router) finishInbound(bot, mid string) {
	if mid == "" {
		return
	}
	if err := r.store.Sessions.Finish(bot, mid); err != nil {
		log.Printf("清理收件记录失败: %v", err)
	}
}

// 启动只恢复明确未开始执行的消息。旧进程的调用与送达状态不明时留待核实。
func (r *Router) RecoverInbound() error {
	groups, err := r.store.GroupWorks("", "", "")
	if err != nil {
		return err
	}
	for i := range groups {
		g := &groups[i]
		if g.DispatchID == "" {
			r.store.CancelGroupWork(g.Record.WorkID, "派单状态不明，重启后未重发")
			continue
		}
		r.scheduleGroup(g)
	}
	queued, err := r.store.Sessions.Recover()
	if err != nil {
		return err
	}
	go func() {
		for _, p := range queued {
			var msg im.IncomingMessage
			b, ok := r.cfg.BotByID(p.BotID)
			if !ok || !b.IsEnabled() || r.BotClient(p.BotID) == nil || !r.cfg.PolicySnapshot().Enabled ||
				json.Unmarshal([]byte(p.Payload), &msg) != nil || msg.BotID != p.BotID || msg.ChatID != p.ChatID ||
				msg.MessageID != p.MessageID || im.NormalizePlatform(msg.Platform) != im.NormalizePlatform(b.Platform) ||
				im.NormalizePlatform(b.Platform) == im.PlatformWeixin || (im.NormalizePlatform(b.Platform) == im.PlatformDingTalk && msg.ChatType == "group") {
				r.finishReview(store.MessageRecord{BotID: p.BotID, Source: "bot", TriggerMessageID: p.MessageID, Status: "cancelled", Note: "重启后缺少有效的原会话或投递目标"})
				continue
			}
			msg.ConversationID, msg.ParentWork, msg.Recovered = p.ConversationID, p.WorkID, true
			// 恢复请求不能与新一批授权合并，也不能自动重新发起修改。
			r.processMessageBatch(r.baseCtx, []im.IncomingMessage{msg})
		}
	}()
	return nil
}

func (r *Router) stage(msg im.IncomingMessage, work, state string) bool {
	err := r.store.Sessions.Stage(msg.BotID, msg.MessageID, msg.ConversationID, work, state)
	if err != nil {
		log.Printf("更新会话阶段 %s 失败：%v", state, err)
	}
	return err == nil
}

func (r *Router) enqueueBot(ctx context.Context, msg im.IncomingMessage, bot config.BotConfig, review store.MessageRecord) {
	if msg.CreateTimeMs <= 0 {
		msg.CreateTimeMs = time.Now().UnixMilli()
	}
	review.Status = "silent"
	hasMedia := msg.MessageType == "image" || msg.MessageType == "picture" || msg.MessageType == "file" || msg.MessageType == "media" ||
		((msg.MessageType == "post" || msg.MessageType == "richText") && len(feishu.ExtractMediaRefs(msg.MessageType, msg.ContentRaw)) > 0) ||
		strings.Contains(msg.ContentRaw, "downloadCode")
	switch {
	case r.isRecalled(msg.MessageID):
		review.Status, review.Note = "cancelled", "消息已撤回"
	case (msg.MessageType == "voice" || msg.MessageType == "audio") && strings.TrimSpace(msg.Text) == "":
		review.Note = im.RuleSilence("语音消息", "平台未提供可用转写，未执行操作")
	case strings.TrimSpace(msg.Text) == "" && !hasMedia:
		review.Note = im.RuleSilence("消息内容检查", "消息没有可处理的正文或附件")
	case msg.SenderType == "system":
		review.Note = im.RuleSilence("系统通知", "当前消息无需回复")
	case !bot.IsEnabled():
		review.Note = im.RuleSilence("机器人开关", "当前机器人已停用")
	case webCmdRe.MatchString(botMessageText(msg, bot)):
		if msg.ChatType == "p2p" && review.IsOwner {
			go r.replyOwnerWebInfo(r.baseCtx, bot, r.BotClient(bot.BotID), msg, review)
			return
		}
		review.Note = im.RuleSilence("控制台访问权限", "控制台指令仅限主人私聊使用")
	case !r.cfg.PolicySnapshot().Enabled:
		review.Note = im.RuleSilence("全局开关", "已暂停接收处理")
	default:
		if msg.ChatType == "group" {
			if r.collectGroup(ctx, bot, msg, &review) {
				r.finishReview(review)
				return
			}
			rule := bot.GroupFor(msg.ChatID)
			if note := r.groupGate(bot, msg, rule.Role); note != "" {
				if rule.Role != "ignore" && r.debouncer.enqueue(msg, bot, true) {
					return
				}
				client := r.BotClient(bot.BotID)
				review.SenderName, review.ChatName = r.resolveDisplayNames(ctx, bot, client, msg, rule, false, review.IsOwner)
				review.Note = note
				r.finishReview(review)
				if rule.Role != "ignore" {
					msg.SenderName = review.SenderName
					r.rememberGroupBatch(ctx, bot, client, []im.IncomingMessage{msg})
				}
				return
			}
		}
		if action, _ := explicitControl(botMessageText(msg, bot)); action != "" && (msg.ChatType == "p2p" || isBotMentioned(msg, bot)) {
			go r.processMessageBatch(r.baseCtx, []im.IncomingMessage{msg})
			return
		}
		r.debouncer.enqueue(msg, bot, false)
		return
	}
	r.finishReview(review)
}

// 先按真实收件人分开，再合并连续消息。开启个人托管不改变未点名消息的群策略。
func (r *Router) groupGate(bot config.BotConfig, msg im.IncomingMessage, role string) string {
	if msg.ChatType != "group" {
		return ""
	}
	if role == "ignore" {
		return im.RuleSilence("屏蔽", "当前群已关闭响应")
	}
	if isBotMentioned(msg, bot) {
		return ""
	}
	if len(msg.Mentions) > 0 {
		return im.RuleSilence("群聊收件人", "消息点名了其他成员，未点名当前机器人")
	}
	if agent.GroupScope(role) == "mention" {
		return im.RuleSilence("仅 @机器人", "消息未点名当前机器人")
	}
	return ""
}

// 不保存回调原文、会话凭据和控制台密钥。
func (r *Router) RedactReviewText(text string) string {
	return executor.RedactSecrets(text, r.cfg)
}

func (r *Router) Receive(msg im.IncomingMessage, bot config.BotConfig, source string) (store.MessageRecord, bool, error) {
	text := strings.TrimSpace(msg.Text)
	if text == "" {
		switch msg.MessageType {
		case "picture", "image":
			text = "[图片]"
		case "file":
			text = "[文件]"
		default:
			text = "[非文本消息]"
		}
	}
	name := msg.SenderName
	if name == "" && im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
		name = "其他机器人"
	}
	m := store.MessageRecord{Source: source, BotID: bot.BotID, ChatID: msg.ChatID, ChatType: msg.ChatType, ChatName: msg.ChatName,
		SenderName: name, IsOwner: !im.IsBotSender(msg.SenderType, msg.SenderOpenID) && bot.OwnerOpenID != "" && msg.SenderOpenID == bot.OwnerOpenID,
		TriggerMessageID: msg.MessageID, TriggerText: r.RedactReviewText(text), CreatedAt: messageTime(msg)}
	if source == "bot" {
		m.Inbound = r.receipt(msg, bot, m.TriggerText)
	}
	fresh, err := r.store.ReceiveMessage(m)
	dt := im.NormalizePlatform(msg.Platform) == im.PlatformDingTalk
	if err == nil && fresh && (!dt || source == "personal") {
		link := store.ReviewLink{BotID: bot.BotID, ChatID: msg.ChatID, MessageID: msg.MessageID, Source: source,
			RootID: msg.RootID, ParentID: msg.ParentID, ThreadID: msg.ThreadID, Card: msg.MessageType == "interactive"}
		if dt {
			link.ChatID = "dt:" + msg.ChatID
			link.Card = strings.EqualFold(msg.MessageType, "interactiveCard")
		}
		if linkErr := r.store.TrackReview(link); linkErr != nil {
			log.Printf("记录审查话题失败：%v", linkErr)
		}
	}
	return m, fresh, err
}

func (r *Router) finishReview(m store.MessageRecord) {
	if m.Source == "bot" {
		defer r.finishInbound(m.BotID, m.TriggerMessageID)
	}
	if err := r.store.SaveIntentEvent(m); err != nil {
		log.Printf("记录消息处理结果失败：%v", err)
	}
}

func (r *Router) HandleMessage(ctx context.Context, msg im.IncomingMessage) {
	bot, ok := r.cfg.BotByID(msg.BotID)
	if !ok || msg.MessageID == "" || (msg.SenderOpenID != "" && (msg.SenderOpenID == bot.BotOpenID || msg.SenderOpenID == bot.AppID)) {
		return
	}
	if msg.CreateTimeMs <= 0 {
		msg.CreateTimeMs = time.Now().UnixMilli()
	}
	msg.ReceivedAt = time.Now()
	review, fresh, err := r.Receive(msg, bot, "bot")
	if err != nil {
		log.Printf("接收机器人消息失败：%v", err)
		return
	}
	if !fresh {
		return
	}
	if msg.Platform == im.PlatformFeishu && msg.ChatType == "group" && len(msg.Mentions) > 0 {
		if p, ok := r.personalApprover.(interface{ WakeGroup([]im.Mention) }); ok {
			p.WakeGroup(msg.Mentions)
		}
	}
	r.enqueueBot(ctx, msg, bot, review)
}

func (r *Router) resolveDisplayNames(ctx context.Context, bot config.BotConfig, client im.Client, msg im.IncomingMessage, groupRule config.GroupRule, isP2P, isOwner bool) (string, string) {
	senderName := strings.TrimSpace(msg.SenderName)
	if isOwner && (senderName == "" || isRawPlatformID(senderName)) {
		ownerName := strings.TrimSpace(bot.OwnerName)
		if ownerName != "" && !strings.EqualFold(ownerName, "Owner") && !isRawPlatformID(ownerName) {
			senderName = ownerName
		}
	}
	if (senderName == "" || isRawPlatformID(senderName)) && client != nil && msg.SenderOpenID != "" {
		chatHint := ""
		if !isP2P {
			chatHint = msg.ChatID
		}
		rCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resolved := strings.TrimSpace(client.ResolveUserNameInChat(rCtx, chatHint, msg.SenderOpenID))
		cancel()
		if resolved != "" && !isRawPlatformID(resolved) {
			senderName = resolved
		}
	}
	if senderName == "" || isRawPlatformID(senderName) {
		if im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
			senderName = "其他机器人"
		} else if senderName == "" {
			senderName = msg.SenderOpenID
		}
	}

	chatName := strings.TrimSpace(msg.ChatName)
	if isP2P {
		chatName = strings.TrimSpace(bot.Name)
		if chatName == "" {
			chatName = bot.BotID
		}
		if chatName == "" {
			chatName = "私聊"
		}
	} else {
		if (chatName == "" || isRawPlatformID(chatName)) && strings.TrimSpace(groupRule.Name) != "" && !isRawPlatformID(groupRule.Name) {
			chatName = strings.TrimSpace(groupRule.Name)
		}
		if (chatName == "" || isRawPlatformID(chatName)) && client != nil {
			rCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			chatName = client.ResolveChatName(rCtx, msg.ChatID)
			cancel()
		}
		if chatName == "" {
			chatName = msg.ChatID
		}
	}
	return senderName, chatName
}

func isRawPlatformID(s string) bool {
	s = strings.TrimSpace(s)
	return strings.HasPrefix(s, "ou_") || strings.HasPrefix(s, "oc_") || strings.HasPrefix(s, "on_") || strings.HasPrefix(s, "cli_")
}

func isBotMentioned(msg im.IncomingMessage, bot config.BotConfig) bool {
	return msg.ToBot || im.MentionsID(msg.Mentions, bot.BotOpenID, bot.AppID, bot.RobotCode)
}

func botMessageText(msg im.IncomingMessage, bot config.BotConfig) string {
	text := strings.TrimSpace(msg.Text)
	if msg.ChatType == "group" && isBotMentioned(msg, bot) && bot.Name != "" {
		text = strings.TrimSpace(strings.TrimPrefix(text, "@"+bot.Name))
	}
	return text
}

// 首次收到钉钉群消息时补全群配置，后续沿用控制台的群策略。
func (r *Router) registerDingTalkGroup(ctx context.Context, bot config.BotConfig, client im.Client, msg im.IncomingMessage) config.BotConfig {
	if msg.Platform != im.PlatformDingTalk || msg.ChatType != "group" || msg.ChatID == "" {
		return bot
	}
	for _, g := range bot.Groups {
		if g.ChatID == msg.ChatID {
			return bot
		}
	}
	name := strings.TrimSpace(msg.ChatName)
	if name == "" && client != nil {
		name = client.ResolveChatName(ctx, msg.ChatID)
	}
	bot.Groups = append(bot.Groups, config.GroupRule{ChatID: msg.ChatID, Name: name, Role: bot.GroupFor(msg.ChatID).Role})
	if saved, err := r.cfg.SaveBot(bot, nil); err == nil {
		return saved
	}
	return bot
}
