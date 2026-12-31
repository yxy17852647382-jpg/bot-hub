package router

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/agent-bridge/bot-hub/internal/store"
)

func (r *Router) controlReply(ctx context.Context, client im.Client, msg im.IncomingMessage, review *store.MessageRecord, text string, thread bool) {
	_, err := r.replyHelper(ctx, client, msg, text, thread)
	review.Status, review.Note, review.ReplyText, review.RepliedAt = "done", "已处理控制指令", text, deliveryTime(err)
	if err != nil {
		review.Status, review.Note = "failed", "控制指令回执未送达"
	}
}

func (r *Router) replyHelper(ctx context.Context, client im.Client, msg im.IncomingMessage, text string, inThread bool) (string, error) {
	if client == nil || strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("没有可用的消息客户端或回复内容")
	}
	if msg.ChatType != "p2p" && msg.ChatID != "" {
		if resolver, ok := client.(im.GroupMentionResolver); ok {
			text = resolver.ResolveGroupMentions(ctx, msg.ChatID, text)
		}
	}
	if msg.MessageID != "" {
		// 发送失败时平台可能已收到，不能盲目补发或扩大接收范围。
		return client.ReplyText(ctx, msg.MessageID, text, inThread)
	}
	if msg.ChatType == "p2p" && client.Platform() == im.PlatformDingTalk {
		target := strings.TrimSpace(msg.SenderOpenID)
		if target == "" {
			target = strings.TrimSpace(msg.ChatID)
		}
		return client.SendText(ctx, "open_id", target, text)
	}
	return client.SendText(ctx, "chat_id", msg.ChatID, text)
}

func (r *Router) replyTodo(ctx context.Context, turn *botTurn) {
	bot, msg, client, review, dec := turn.bot, turn.msg, turn.client, turn.review, turn.decision
	cleanText, quotedText, chatName, isP2P := turn.text, turn.input.QuotedText, turn.input.ChatName, turn.input.IsP2P
	noteBody := cleanText
	if quotedText != "" {
		noteBody = "【引用消息】" + quotedText + "\n\n" + cleanText
	}
	t, err := r.store.CreateTodo(store.Todo{
		BotID:            bot.BotID,
		Title:            dec.TodoTitle,
		Priority:         dec.Priority,
		SourceChatID:     msg.ChatID,
		SourceChatName:   chatName,
		SourceChatType:   msg.ChatType,
		TriggerMessageID: msg.MessageID,
		QuotedMessageID:  msg.ParentID,
		Note:             noteBody,
	})
	reply := fmt.Sprintf("已记入待办 `%s`：%s", t.TodoID, t.Title)
	review.Status, review.Note = "todo", "按请求收入跟进"
	if err != nil {
		reply = "记录待办失败：" + err.Error()
		review.Status, review.Note = "failed", "记录待办失败"
	}
	_, sendErr := r.replyHelper(ctx, client, msg, reply, !isP2P)
	if sendErr == nil {
		review.ReplyText, review.RepliedAt = reply, deliveryTime(nil)
	} else {
		review.Status = "failed"
		review.Note += "，回执未送达"
	}
}

func (r *Router) replyConsult(ctx context.Context, t *botTurn, msg im.IncomingMessage) {
	workID := msg.ParentWork
	bot, client, review, input, dec := t.bot, t.client, t.review, t.input, t.decision
	cleanText, isP2P := t.text, input.IsP2P
	inThread := !isP2P && messageThread(msg) != ""
	if !r.stage(msg, "", "running") {
		return
	}
	t0 := time.Now()
	memes := r.cfg.MemesSnapshot()
	botMemesOn := memes.Enabled
	if bot.MemesEnabled != nil {
		botMemesOn = *bot.MemesEnabled
	}
	allowMeme := dec.Social() && botMemesOn && client != nil && !input.SenderIsBot
	answerInput := input
	answerInput.Text = cleanText
	// 有工作时只允许使用已交付记录，避免把内部进度放进普通答复。
	if input.HasActiveWork || t.switched {
		answerInput.WorkContext = ""
		if visible, e := r.store.Sessions.Context(input.Main.Scope, input.Main.ID, "", cleanText, 2200); e == nil {
			answerInput.WorkContext = visible
		}
	}
	answerInput.ActiveWorkStatus = ""
	answer, err := r.main.Respond(ctx, bot, answerInput, dec)
	fresh, active := r.cfg.BotByID(bot.BotID)
	changed := !active || !fresh.IsEnabled() || fresh.AppID != bot.AppID || fresh.RoleKey() != bot.RoleKey() ||
		!r.cfg.PolicySnapshot().Enabled || (!isP2P && fresh.GroupFor(msg.ChatID).Role != input.GroupRole)
	if ctx.Err() != nil || r.isRecalled(msg.MessageID) || changed {
		review.Status, review.Note = "cancelled", "执行期间任务已取消、消息已撤回或配置已变化"
		return
	}
	reply := answer.Reply
	memeQuery := answer.MemeQuery
	status := "done"
	execExtra := ""
	if err != nil {
		status = "failed"
		reply = "本轮未能生成答复，请稍后再试。"
		if err == session.ErrQueueFull || strings.Contains(err.Error(), "超时") {
			reply = err.Error()
		}
		execExtra = fmt.Sprintf("异常：%v", err)
	}
	endSend := session.Track(ctx, "send")
	sentID, sendErr := r.replyHelper(ctx, client, msg, reply, inThread)
	endSend()
	if sendErr != nil && status == "done" {
		status = "failed"
		execExtra = fmt.Sprintf("消息回发失败：%v", sendErr)
	}
	// 只有获准的真人社交互动可以附图。
	if status == "done" && allowMeme && memeQuery != "" {
		memeCfg := config.Config{
			Memes: memes,
			Proxy: r.cfg.ProxySnapshot(),
		}
		if strings.TrimSpace(bot.MemeStrategy) != "" {
			memeCfg.Memes.Strategy = bot.MemeStrategy
		}
		if bot.MemeWeights != nil {
			if bot.MemeWeights.Local > 0 {
				memeCfg.Memes.LocalWeight = bot.MemeWeights.Local
			}
			if bot.MemeWeights.Memecub > 0 {
				memeCfg.Memes.OnlineWeight = bot.MemeWeights.Memecub
			}
		}
		memeDir := filepath.Join(r.cfg.Service.BotHubRoot, "memes")
		if meme := feishu.PickMemeSmart(ctx, &memeCfg, memeDir, filepath.Join(r.cfg.RuntimeDir(), "meme-cache"), memeQuery); meme != nil {
			if _, upErr := client.UploadAndSendImage(ctx, meme.Path, msg.MessageID, msg.ChatID, false); upErr == nil {
				tag := fmt.Sprintf("已附发表情包（%s）", memeQuery)
				if execExtra != "" {
					execExtra += " · " + tag
				} else {
					execExtra = tag
				}
			}
		}
	}
	if status == "done" {
		if t.switched && workID != "" && dec.SelectedWork == workID {
			_ = r.store.Sessions.Bind(input.Main.Scope, input.Main.ID, workID, true)
		}
		r.rememberTurn(bot, msg, "", cleanText, reply, sendErr == nil)
	}
	answerLabel := formatModelLabel(bot.ReadAgent, bot.ReadModel, bot.ReadEffort, bot.ReadFast)
	if err := r.saveTurn(store.MessageRecord{
		BotID:            bot.BotID,
		ChatID:           msg.ChatID,
		ChatName:         input.ChatName,
		ChatType:         msg.ChatType,
		SenderOpenID:     msg.SenderOpenID,
		SenderName:       input.SenderName,
		IsOwner:          input.IsOwner,
		TriggerMessageID: msg.MessageID,
		TriggerText:      r.RedactReviewText(cleanText),
		Route:            dec.Intent(),
		WorkID:           workID,
		ThreadKey:        conversationThread(msg),
		CreatedAt:        messageTime(msg),
		RepliedAt:        deliveryTime(sendErr),
		SentMessageID:    sentID,
		Status:           status,
		Backend:          "local",
		ReplyText:        reply,
		Note:             formatExecutionNote(dec.Intent(), answerLabel, "主模型 "+formatModelLabel(bot.RouterAgent, bot.RouterModel, bot.RouterEffort, bot.RouterFast)+"（"+input.Main.State+"） · "+dec.Reason, execExtra),
		ModelLabel:       answerLabel,
		DurationMs:       time.Since(t0).Milliseconds(),
	}, input.Attachments); err != nil {
		review.Status, review.Note = "failed", "回复记录未能保存，未重发"
	}
}

func (r *Router) turnMedia(attachments []im.Attachment) []store.TurnMedia {
	var media []store.TurnMedia
	for _, att := range attachments {
		rel, err := filepath.Rel(r.cfg.AttachmentsDir(), att.LocalPath)
		if err != nil || !filepath.IsLocal(rel) {
			continue
		}
		media = append(media, store.TurnMedia{Name: filepath.Base(att.Name), Image: att.Type == "image", Path: rel})
	}
	return media
}

func (r *Router) saveTurn(record store.MessageRecord, attachments []im.Attachment) error {
	record.Media = r.turnMedia(attachments)
	return r.store.SaveMessage(record)
}

func messageTime(msg im.IncomingMessage) float64 {
	if msg.CreateTimeMs > 0 {
		return float64(msg.CreateTimeMs) / 1000
	}
	return float64(time.Now().UnixNano()) / 1e9
}

func deliveryTime(err error) float64 {
	if err != nil {
		return 0
	}
	return float64(time.Now().UnixNano()) / 1e9
}

func formatExecutionNote(route, modelLabel, reason, extra string) string {
	laneName := map[string]string{
		"read":   "读取排查",
		"write":  "写入修改",
		"casual": "日常闲聊",
	}[route]
	if laneName == "" {
		laneName = "对话"
	}

	r := strings.TrimSpace(reason)
	if r != "" && isMachineCode(r) {
		r = ""
	}

	parts := []string{laneName}
	if m := strings.TrimSpace(modelLabel); m != "" {
		parts = append(parts, m)
	}
	if r != "" {
		parts = append(parts, r)
	}
	if ex := strings.TrimSpace(extra); ex != "" {
		parts = append(parts, ex)
	}
	return strings.Join(parts, " · ")
}

func formatModelLabel(engine, model, effort string, fast bool) string {
	eng := strings.ToLower(strings.TrimSpace(engine))
	vendor := engine
	switch eng {
	case config.EngineCodex:
		vendor = "Codex"
	case config.EngineClaude:
		vendor = "Claude"
	case config.EngineAntigravity:
		vendor = "Antigravity"
	}
	parts := make([]string, 0, 4)
	if vendor != "" {
		parts = append(parts, vendor)
	}
	if m := strings.TrimSpace(model); m != "" {
		parts = append(parts, m)
	}
	if ef := strings.TrimSpace(effort); ef != "" {
		parts = append(parts, ef)
	}
	// 只有 Codex 驱动会把快速模式传给模型服务。
	if eng == config.EngineCodex && fast {
		parts = append(parts, "Fast")
	}
	return strings.Join(parts, " / ")
}

func isMachineCode(s string) bool {
	for _, ch := range s {
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-') {
			return false
		}
	}
	return true
}
